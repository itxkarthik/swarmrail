package piece

import (
	"context"
	"crypto/sha1"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"net/netip"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/webseed"
)

const (
	// initialQueue is how many block requests a peer starts with. The target
	// grows toward two seconds of its download rate, up to maxQueue.
	initialQueue = 16
	maxQueue     = 250
	// tickEvery is how often rates are sampled and snubs checked.
	tickEvery = time.Second
	// defaultRequestTimeout is how long a peer may hold requests without
	// sending any block before it counts as snubbing us.
	defaultRequestTimeout = 60 * time.Second
	// defaultChokeEvery is BEP 3's choke round; every optimisticEvery-th
	// round also rotates the optimistic unchoke (every 30 s).
	defaultChokeEvery = 10 * time.Second
	optimisticEvery   = 3
	// maxWebseedRetry caps the webseed backoff.
	maxWebseedRetry = time.Minute
	// maxStoring is how many finished pieces may wait to be hashed and
	// written before peers get no new requests, so a disk slower than the
	// network cannot fill memory with piece buffers.
	maxStoring = 8
)

// loopPeer is the loop's view of one connection.
type loopPeer struct {
	pc          *peer.PeerConnection
	key         peerKey
	addr        netip.Addr
	choked      bool      // peer_choking, as the loop has seen it
	queue       int       // request target
	lastBlock   time.Time // last accepted block, or when requests began
	got         uint64    // bytes accepted since the last tick
	rate        float64   // smoothed download bytes/s
	upRate      float64   // smoothed upload bytes/s
	sent        uint64    // pc.UploadedBytes() at the last tick
	connectedAt time.Time
	snubbed     bool
	allowed     []int // BEP 6 Allowed Fast pieces, from pc.AllowedFast
	rejects     int   // Rejects while unchoked since it last served a block or unchoked us
	limit       int   // requests it holds at most, learned from its Rejects; 0 = unknown
}

// maxRejectStreak is how many requests in a row a peer that unchokes us may
// reject without serving one before we drop it: it is no use to us, and
// every Reject grows the set of blocks the picker must skip for it. Rejects
// while it chokes us are BEP 6 bookkeeping and do not count. It is above
// maxQueue so one full queue rejected by a short-queued peer never trips it.
var maxRejectStreak = 2 * maxQueue

// lowerLimit returns a peer's request limit after a Reject with outstanding
// requests left, and whether the Reject meant a full queue. Only a pipeline
// at least half full (of the known limit, else of our queue) says so; a lone
// refused block, such as a piece it cannot read, leaves the limit as it was.
func lowerLimit(limit, queue, outstanding int) (int, bool) {
	window := queue
	if limit > 0 {
		window = limit
	}
	if outstanding == 0 || 2*outstanding < window {
		return limit, false
	}
	return outstanding, true
}

type pieceDone struct {
	index  int
	ok     bool       // hash matched
	err    error      // write failed; ends the download
	blocks [][20]byte // per-block hashes, when the smart ban needs them
}

// suspect is a block of a failed piece that several peers supplied. Who
// sent bad data is known only once the piece verifies: then each suspect
// block is compared with the good one.
type suspect struct {
	block int
	ip    netip.Addr
	hash  [20]byte
}

type wsClaim struct {
	key   peerKey
	reply chan int // buffered; the loop never blocks on it
}

type wsResult struct {
	key   peerKey
	index int
	data  []byte // nil when the fetch failed or did not verify
}

// loop is one download. run is the only goroutine that touches the picker,
// the per-peer download state and the partly downloaded pieces, so none of
// it needs a lock. Peers, webseeds and storage report to it on channels.
type loop struct {
	m    *Manager
	disk Storage
	pk   *picker
	ch   *choker

	events    chan peer.Event
	admit     chan *peer.PeerConnection
	stored    chan pieceDone
	claims    chan wsClaim
	wsResults chan wsResult
	stop      chan struct{} // closed when run returns
	storing   sync.WaitGroup
	saving    atomic.Bool // a save is under way
	saves     sync.WaitGroup
	hashSlots chan struct{} // one per CPU: bounds concurrent hash+write (#33)

	peers     map[*peer.PeerConnection]*loopPeer
	byKey     map[peerKey]*loopPeer
	senders   map[int][]netip.Addr // per started piece: the IP that supplied each block
	suspects  map[int][][]suspect  // per failed shared piece, one entry per failure, until it verifies
	failures  failureLedger
	nextKey   peerKey
	partial   map[int][]byte // piece buffers with some blocks received
	pending   []wsClaim      // webseeds waiting for an unclaimed piece
	verified  int
	inStore   int // finished pieces not yet back from storage
	lastSave  int
	completed bool // onComplete has run
	rounds    int  // choke rounds so far
	// throttled is set when the download limit held back requests;
	// limitWake then refills once a block's worth of tokens is back.
	throttled bool
	limitWake *time.Timer
}

func newLoop(m *Manager, store Storage) *loop {
	return &loop{
		m:         m,
		disk:      store,
		pk:        newPicker(int64(m.pieceLength), int64(m.totalLength), m.Completed(), rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))),
		ch:        newChoker(rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))),
		events:    make(chan peer.Event, 64),
		admit:     make(chan *peer.PeerConnection),
		stored:    make(chan pieceDone),
		hashSlots: make(chan struct{}, runtime.GOMAXPROCS(0)),
		claims:    make(chan wsClaim),
		wsResults: make(chan wsResult),
		stop:      make(chan struct{}),
		peers:     map[*peer.PeerConnection]*loopPeer{},
		byKey:     map[peerKey]*loopPeer{},
		senders:   map[int][]netip.Addr{},
		suspects:  map[int][][]suspect{},
		nextKey:   1,
		partial:   map[int][]byte{},
		limitWake: stoppedTimer(),
	}
}

func stoppedTimer() *time.Timer {
	t := time.NewTimer(time.Hour)
	t.Stop()
	return t
}

// armLimitWake sets the timer that refills once a block's worth of the
// download limit is back, when a fill was held back by it.
func (l *loop) armLimitWake() {
	if !l.throttled {
		return
	}
	l.throttled = false
	// Allowance already there means the fill had nothing to ask for:
	// waking now would only repeat it.
	if d := l.m.down.Delay(blockSize); d > 0 {
		l.limitWake.Reset(d)
	}
}

// run downloads every missing piece, then seeds until ctx ends or a write
// fails. onComplete is called once, when every piece is stored (at once if
// none is missing); if it is nil, run returns then instead of seeding.
func (l *loop) run(parent context.Context, initial []*peer.PeerConnection, onComplete func()) error {
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		close(l.stop) // releases readers and storage goroutines
		workers.Wait()
		l.storing.Wait()
		l.saves.Wait()
	}()

	l.verified = CountCompleted(l.m.Completed())
	l.lastSave = l.verified
	// Peers first, so pieces they can serve are claimed before webseeds ask.
	for _, p := range initial {
		l.attach(p)
	}
	wsCtx, stopWebseeds := context.WithCancel(ctx)
	defer stopWebseeds()
	for i, source := range l.m.webseeds {
		key := peerKey(-1 - i)
		workers.Go(func() { l.webseedWorker(wsCtx, source, key) })
	}
	complete := func() bool { // true: return now
		l.completed = true
		stopWebseeds() // nothing left to fetch
		if onComplete == nil {
			return true // and Run saves
		}
		l.save()
		for _, lp := range l.peers {
			l.dropIfSeed(lp)
		}
		onComplete()
		return false
	}

	defer l.limitWake.Stop()
	every := min(tickEvery, l.m.requestTimeout/2)
	tick := time.NewTicker(every)
	defer tick.Stop()
	chokeTick := time.NewTicker(l.m.chokeEvery)
	defer chokeTick.Stop()
	saveTick := time.NewTicker(l.m.saveEvery)
	defer saveTick.Stop()
	for {
		if !l.completed && l.seeding() && complete() {
			return nil
		}
		l.armLimitWake()
		select {
		case <-l.limitWake.C:
			l.refill()
		case ev := <-l.events:
			l.handle(ev)
		case p := <-l.admit:
			l.attach(p)
		case d := <-l.stored:
			if err := l.finish(d); err != nil {
				return err
			}
		case c := <-l.claims:
			l.pending = append(l.pending, c)
			l.serveClaims()
		case r := <-l.wsResults:
			l.webseedResult(r)
		case now := <-tick.C:
			l.tick(now, every)
		case now := <-chokeTick.C:
			l.chokeRound(now)
		case <-saveTick.C:
			l.save()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// seeding reports that every piece is stored.
func (l *loop) seeding() bool { return l.verified == l.m.totalPieces }

// dropIfSeed closes lp if both sides are seeds: there is nothing to trade.
func (l *loop) dropIfSeed(lp *loopPeer) {
	if l.completed && l.pk.isSeed(lp.key) {
		lp.pc.Close()
	}
}

// attach starts driving p. Its bitfield and choke state are read after
// attaching, so a message that races the attach is applied twice at worst,
// which is harmless.
func (l *loop) attach(p *peer.PeerConnection) {
	if _, ok := l.peers[p]; ok {
		return
	}
	if l.m.isBanned(p.AddrPort().Addr()) { // banned after AddPeers let it in
		p.Close()
		return
	}
	l.m.initPeerUpload(p)
	if !p.AttachEvents(l.events, l.stop) {
		return // already closed
	}
	now := time.Now()
	lp := &loopPeer{
		pc:          p,
		key:         l.nextKey,
		addr:        p.AddrPort().Addr(),
		choked:      p.PeerChoking(),
		queue:       initialQueue,
		connectedAt: now,
		lastBlock:   now,
		allowed:     p.AllowedFast(), // may have arrived before we attached
	}
	l.nextKey++
	l.peers[p] = lp
	l.byKey[lp.key] = lp
	for i, has := range p.Bitfield() {
		if has {
			l.pk.PeerHas(lp.key, i)
		}
	}
	lp.pc.SetInterested(l.pk.Wants(lp.key))
	l.dropIfSeed(lp)
	l.fillSlot(lp) // Interested may have arrived before we attached
	l.fill(lp)
}

func (l *loop) handle(ev peer.Event) {
	lp := l.peers[ev.Peer]
	if lp == nil {
		return
	}
	if ev.Msg == nil {
		l.pk.PeerGone(lp.key)
		delete(l.peers, lp.pc)
		delete(l.byKey, lp.key)
		l.refill()
		return
	}
	switch ev.Msg.ID {
	case peer.MsgChoke:
		lp.choked = true
		// BEP 6 keeps requests valid until served or rejected; a Reject or
		// the snub timeout restarts a paroled piece, as for any request.
		if !lp.pc.Fast() {
			// BEP 3: a choke discards every outstanding request.
			l.pk.PeerChoked(lp.key)
		}
		l.refill()
	case peer.MsgReject:
		blk := Block{
			Piece:  int(binary.BigEndian.Uint32(ev.Msg.Payload[0:4])),
			Begin:  int(binary.BigEndian.Uint32(ev.Msg.Payload[4:8])),
			Length: int(binary.BigEndian.Uint32(ev.Msg.Payload[8:12])),
		}
		if _, ok := l.pk.outstanding[lp.key][blk]; ok {
			full := false
			if !lp.choked {
				lp.rejects++
				lp.limit, full = lowerLimit(lp.limit, lp.queue, l.pk.outstandingCount(lp.key)-1)
			}
			if full {
				l.pk.Release(lp.key, []Block{blk}) // no room, not a refusal: ask again later
			} else {
				l.pk.Rejected(lp.key, blk)
			}
			if lp.rejects >= maxRejectStreak {
				lp.pc.Close() // the loop sees it go like any disconnect
				return
			}
			l.refill()
		}
	case peer.MsgAllowedFast:
		lp.allowed = lp.pc.AllowedFast()
		l.fill(lp)
	case peer.MsgUnchoke:
		lp.choked = false
		lp.rejects, lp.limit = 0, 0
		l.pk.ClearRejected(lp.key)
		l.fill(lp)
	case peer.MsgInterested:
		l.fillSlot(lp)
	case peer.MsgHave:
		l.pk.PeerHas(lp.key, int(binary.BigEndian.Uint32(ev.Msg.Payload)))
		lp.pc.SetInterested(l.pk.Wants(lp.key))
		l.dropIfSeed(lp)
		l.fill(lp)
	case peer.MsgBitfield:
		for i, has := range peer.ParseBitfield(ev.Msg.Payload, l.m.totalPieces) {
			if has {
				l.pk.PeerHas(lp.key, i)
			}
		}
		lp.pc.SetInterested(l.pk.Wants(lp.key))
		l.dropIfSeed(lp)
		l.fill(lp)
	case peer.MsgPiece:
		blk := Block{
			Piece:  int(binary.BigEndian.Uint32(ev.Msg.Payload[0:4])),
			Begin:  int(binary.BigEndian.Uint32(ev.Msg.Payload[4:8])),
			Length: len(ev.Msg.Payload) - 8,
		}
		if l.accept(lp.key, blk, ev.Msg.Payload[8:]) {
			lp.got += uint64(blk.Length)
			lp.lastBlock = time.Now()
			lp.snubbed = false
			lp.rejects = 0
			if lp.limit > 0 {
				lp.limit++ // probe for room; the next Reject lowers it again
			}
		}
		l.fill(lp)
	}
}

// accept stores a block from key if key was asked for it. Anything else (a
// late reply after a choke or cancel, a duplicate, junk) is ignored. It
// cancels the block's duplicate requests and hands a finished piece to
// storage.
func (l *loop) accept(key peerKey, blk Block, data []byte) bool {
	ok, others, done := l.pk.Received(key, blk)
	if !ok {
		return false
	}
	buf := l.partial[blk.Piece]
	if buf == nil {
		buf = l.m.bufs.get(int(l.m.sizeOfPiece(blk.Piece)))
		l.partial[blk.Piece] = buf
	}
	copy(buf[blk.Begin:], data)
	if l.senders[blk.Piece] == nil {
		l.senders[blk.Piece] = make([]netip.Addr, l.pk.numBlocks(blk.Piece))
	}
	var ip netip.Addr // stays invalid for a webseed, which is never struck
	if lp := l.byKey[key]; lp != nil {
		ip = lp.addr
	}
	l.senders[blk.Piece][blk.Begin/blockSize] = ip
	l.m.transferred.Add(uint64(blk.Length))
	for _, k := range others {
		if o := l.byKey[k]; o != nil {
			o.pc.Send(cancelMessage(blk))
			l.fill(o)
		}
	}
	if done {
		delete(l.partial, blk.Piece)
		l.store(blk.Piece, buf)
	}
	return true
}

func cancelMessage(b Block) *peer.Message {
	msg := peer.BuildRequest(b.Piece, b.Begin, b.Length)
	msg.ID = peer.MsgCancel
	return msg
}

// fill tops up lp's requests to its queue target.
func (l *loop) fill(lp *loopPeer) {
	if (lp.choked && len(lp.allowed) == 0) || l.inStore >= maxStoring {
		return
	}
	want := lp.queue
	if lp.limit > 0 {
		want = min(want, lp.limit)
	}
	outstanding := l.pk.outstandingCount(lp.key)
	want -= outstanding
	if can := l.m.down.Available() / blockSize; can < want {
		want, l.throttled = can, true
	}
	var blocks []Block
	if lp.choked {
		blocks = l.pk.NextIn(lp.key, want, lp.allowed)
	} else {
		blocks = l.pk.Next(lp.key, want)
	}
	for _, b := range blocks {
		l.m.down.Take(b.Length) // charged on request: data never arrives faster than asked for
		lp.pc.Send(peer.BuildRequest(b.Piece, b.Begin, b.Length))
	}
	if outstanding == 0 && len(blocks) > 0 {
		lp.lastBlock = time.Now() // the snub clock starts with the first request
	}
}

// refill offers released blocks to responsive peers, then waiting
// webseeds, then snubbed peers, so a peer that stalled cannot take back the
// blocks it was just snubbed on while another source waits.
func (l *loop) refill() {
	for _, lp := range l.peers {
		if !lp.snubbed {
			l.fill(lp)
		}
	}
	l.serveClaims()
	for _, lp := range l.peers {
		if lp.snubbed {
			l.fill(lp)
		}
	}
}

// save saves progress since the last save, off the loop: flushing can take
// seconds on a slow disk. While one save runs, the next waits for the timer.
func (l *loop) save() {
	if l.verified == l.lastSave || !l.saving.CompareAndSwap(false, true) {
		return
	}
	l.lastSave = l.verified
	l.saves.Go(func() {
		defer l.saving.Store(false)
		l.m.saveResume(l.disk)
	})
}

// store hashes and writes a finished piece off the loop, on at most
// GOMAXPROCS goroutines at once; maxStoring bounds how many wait. Block
// hashes are added when the piece fails, or verifies with suspects to judge.
func (l *loop) store(i int, buf []byte) {
	judging := len(l.suspects[i]) > 0
	l.inStore++
	l.storing.Go(func() {
		select {
		case l.hashSlots <- struct{}{}:
		case <-l.stop:
			l.m.bufs.put(buf)
			return
		}
		d := pieceDone{index: i, ok: l.m.verifyPiece(uint32(i), buf)}
		if !d.ok || judging {
			for begin := 0; begin < len(buf); begin += blockSize {
				d.blocks = append(d.blocks, sha1.Sum(buf[begin:min(begin+blockSize, len(buf))]))
			}
		}
		if d.ok {
			if _, err := l.disk.WriteAt(buf, int64(i)*int64(l.m.pieceLength)); err != nil {
				d.err = fmt.Errorf("writing piece %d: %w", i, err)
			}
		}
		l.m.bufs.put(buf) // WriteAt copies the data and keeps nothing
		<-l.hashSlots
		select {
		case l.stored <- d:
		case <-l.stop:
			if d.ok && d.err == nil { // it is on disk: the last save must say so
				l.m.markCompleted(uint32(i))
			}
		}
	})
}

func (l *loop) finish(d pieceDone) error {
	l.inStore--
	if d.err != nil {
		return d.err
	}
	if l.inStore == maxStoring-1 {
		defer l.refill() // fill paused while storage was full
	}
	senders := l.senders[d.index]
	delete(l.senders, d.index)
	if !d.ok {
		// A sole sender sent the bad data. With several, record who sent
		// what and judge once the piece verifies (smart ban), so an honest
		// peer sharing a piece with an attacker is not blamed. Parole makes
		// the retry single-source, so an attacker cannot keep it failing
		// shared and unjudged.
		if ips := slices.Compact(slices.SortedFunc(slices.Values(senders), netip.Addr.Compare)); len(ips) == 1 {
			l.strike(ips)
		} else {
			round := make([]suspect, 0, len(senders))
			for b, ip := range senders {
				round = append(round, suspect{block: b, ip: ip, hash: d.blocks[b]})
			}
			l.suspects[d.index] = append(l.suspects[d.index], round)
			l.pk.Parole(d.index)
		}
		l.pk.PieceFailed(d.index)
		l.refill()
		return nil
	}
	for _, round := range l.suspects[d.index] { // each failure counts once
		var guilty []netip.Addr
		for _, s := range round {
			if s.hash != d.blocks[s.block] {
				guilty = append(guilty, s.ip)
			}
		}
		slices.SortFunc(guilty, netip.Addr.Compare)
		l.strike(slices.Compact(guilty))
	}
	delete(l.suspects, d.index)
	l.pk.PieceVerified(d.index)
	l.m.markCompleted(uint32(d.index))
	l.m.sessionDownloaded.Add(l.m.sizeOfPiece(d.index))
	l.verified++
	for _, lp := range l.peers {
		lp.pc.SendHave(uint32(d.index))
		lp.pc.SetInterested(l.pk.Wants(lp.key))
	}
	return nil
}

// strike records one failure for each of ips, which must be distinct, and
// bans those that reach banAfterFailures. Invalid (webseed) addresses are
// skipped.
func (l *loop) strike(ips []netip.Addr) {
	for _, ip := range l.failures.Failed(ips) {
		l.m.log.Warn("banning peer", "ip", ip, "bad_pieces", banAfterFailures)
		l.m.ban(ip)
		for _, lp := range l.peers {
			if lp.addr == ip {
				lp.pc.Close() // its close event cleans up
			}
		}
	}
}

// tick samples download rates, resizes request queues and releases the
// requests of peers that have sent nothing for requestTimeout.
func (l *loop) tick(now time.Time, every time.Duration) {
	freed := false
	for _, lp := range l.peers {
		lp.rate = (lp.rate + float64(lp.got)/every.Seconds()) / 2
		lp.got = 0
		up := lp.pc.UploadedBytes()
		lp.upRate = (lp.upRate + float64(up-lp.sent)/every.Seconds()) / 2
		lp.sent = up
		lp.queue = min(max(int(lp.rate*2/blockSize), initialQueue), maxQueue)
		if l.pk.outstandingCount(lp.key) > 0 && now.Sub(lp.lastBlock) > l.m.requestTimeout {
			blocks := l.pk.outstandingBlocks(lp.key)
			l.pk.Release(lp.key, blocks)
			for _, b := range blocks {
				lp.pc.Send(cancelMessage(b))
			}
			lp.snubbed = true
			lp.lastBlock = now
			freed = true
		}
	}
	if freed {
		l.refill()
		return
	}
	if l.seeding() {
		return // nothing left to ask anyone for
	}
	for _, lp := range l.peers {
		if l.pk.outstandingCount(lp.key) == 0 {
			l.fill(lp) // idle: rejections may have expired
		}
	}
}

// fillSlot unchokes an interested peer at once when an upload slot is
// free, so it need not wait for the next round; rounds still decide who
// keeps a slot.
func (l *loop) fillSlot(lp *loopPeer) {
	if !lp.pc.PeerInterested() || !lp.pc.AmChoking() {
		return
	}
	n := 0
	for _, o := range l.peers {
		if !o.pc.AmChoking() {
			n++
		}
	}
	if n < regularUnchokes+1 {
		lp.pc.SetChoking(false)
	}
}

// chokeRound unchokes the fastest interested peers plus one optimistic
// peer, and chokes the rest. Peers are ranked by how fast they send to us
// while downloading, and by how fast we send to them while seeding.
func (l *loop) chokeRound(now time.Time) {
	cands := make([]chokeCandidate, 0, len(l.peers))
	for _, lp := range l.peers {
		rate := lp.rate
		if l.seeding() {
			rate = lp.upRate
		}
		cands = append(cands, chokeCandidate{
			Key:         lp.key,
			Interested:  lp.pc.PeerInterested(),
			Rate:        rate,
			Snubbed:     lp.snubbed,
			ConnectedAt: lp.connectedAt,
		})
	}
	// Map order is random; sort so equal rates keep their slots.
	slices.SortFunc(cands, func(a, b chokeCandidate) int { return int(a.Key - b.Key) })
	unchoke := l.ch.Unchoked(now, cands, l.rounds%optimisticEvery == 0)
	l.rounds++
	for _, lp := range l.peers {
		lp.pc.SetChoking(!unchoke[lp.key]) // sends only on change
	}
}

// serveClaims gives waiting webseeds the first piece of the longest run of
// untouched missing pieces, which keeps HTTP reads sequential, and claims
// for them the blocks nobody else is fetching.
func (l *loop) serveClaims() {
	for len(l.pending) > 0 && l.inStore < maxStoring { // storage full: claims wait
		i := l.webseedPiece()
		if i < 0 {
			return
		}
		c := l.pending[0]
		l.pending = l.pending[1:]
		for _, b := range l.pk.unclaimed(i) {
			l.pk.requestFor(c.key, b)
		}
		c.reply <- i
	}
}

func (l *loop) webseedPiece() int {
	free := func(i int) bool { return !l.pk.verifiedSet[i] && l.pk.pieces[i] == nil }
	bestStart, bestLen := -1, 0
	for i := 0; i < l.m.totalPieces; {
		for i < l.m.totalPieces && !free(i) {
			i++
		}
		start := i
		for i < l.m.totalPieces && free(i) {
			i++
		}
		if i-start > bestLen {
			bestStart, bestLen = start, i-start
		}
	}
	if bestStart >= 0 {
		return bestStart
	}
	// Otherwise a started piece with blocks nobody is fetching, such as one
	// a peer left half done.
	for _, i := range l.pk.active {
		if len(l.pk.unclaimed(i)) > 0 {
			return i
		}
	}
	return -1
}

func (l *loop) webseedResult(r wsResult) {
	blocks := l.pk.blocks(r.index)
	if r.data == nil {
		l.pk.Release(r.key, blocks)
		l.refill()
		return
	}
	for _, b := range blocks {
		l.accept(r.key, b, r.data[b.Begin:b.Begin+b.Length])
	}
}

// webseedWorker fetches pieces the loop assigns until the download ends or
// the source is disabled. Fetch errors and corrupt pieces back off and
// retry: a webseed may be the only source, so giving up would hang the
// download.
func (l *loop) webseedWorker(ctx context.Context, source webseed.Source, key peerKey) {
	backoff := l.m.webseedRetry
	wait := func() bool {
		timer := time.NewTimer(backoff)
		defer timer.Stop()
		backoff = min(2*backoff, maxWebseedRetry)
		select {
		case <-timer.C:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for {
		if ctx.Err() != nil || source.Snapshot().State == webseed.StateDisabled {
			return
		}
		if !source.Available() { // in a server-requested backoff
			if !wait() {
				return
			}
			continue
		}
		// The loop answers when a piece is free, which may be after a peer
		// drops one, so a webseed never quits while pieces are held elsewhere.
		reply := make(chan int, 1)
		var idx int
		select {
		case l.claims <- wsClaim{key: key, reply: reply}:
		case <-ctx.Done():
			return
		}
		select {
		case idx = <-reply:
		case <-ctx.Done():
			return
		}
		data, err := source.FetchPiece(ctx, uint32(idx), int64(l.m.sizeOfPiece(idx)))
		good := err == nil && l.m.verifyPiece(uint32(idx), data)
		res := wsResult{key: key, index: idx}
		if good {
			res.data = data
			backoff = l.m.webseedRetry
		}
		select {
		case l.wsResults <- res:
		case <-ctx.Done():
			return
		}
		// shortcut: a webseed piece arrives at full speed and the next
		// fetch waits to pay for it, so the limit holds on average, not
		// within one piece; throttle the HTTP body read if that matters.
		if l.m.down.Wait(ctx, len(data)) != nil {
			return
		}
		if !good && (err == nil && source.HashFailed() || !wait()) {
			return
		}
	}
}
