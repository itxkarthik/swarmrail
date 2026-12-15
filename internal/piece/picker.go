package piece

import (
	"cmp"
	"math/rand/v2"
	"slices"
	"time"
)

// peerKey identifies a download source to the picker. The owner hands them
// out; the picker never looks inside.
type peerKey int

// Block is one request-sized part of a piece.
type Block struct{ Piece, Begin, Length int }

// randomFirstPieces is how many pieces are picked at random before
// rarest-first starts: a new peer needs something to trade quickly, and the
// rarest piece is often slow to get.
const randomFirstPieces = 4

// pieceState tracks the blocks of a piece that has been started.
type pieceState struct {
	requesters [][]peerKey // per block: who it is requested from
	received   []bool
	nReceived  int
	owner      peerKey // first requester; the only source while paroled
}

// picker decides which blocks to request from which peer. It is not safe for
// concurrent use: one owner goroutine calls it.
//
// Order: a random piece while fewer than randomFirstPieces are verified,
// then blocks of pieces already started, then the rarest piece the peer has.
// Outside endgame a block is requested from one peer at a time. Endgame
// starts when every missing block is requested; then a peer may be given
// blocks already requested from others, and Received names those others so
// the caller can cancel.
type picker struct {
	pieceLength, totalLength int64
	numPieces                int
	verifiedSet              []bool
	verified                 int
	avail                    []int
	has                      map[peerKey][]bool
	hasCount                 map[peerKey]int // pieces in has[key]
	wanted                   map[peerKey]int // pieces a peer has that we lack
	outstanding              map[peerKey]map[Block]struct{}
	// rejected holds when each peer refused a block (BEP 6 Reject). Next
	// and NextIn skip the block for that peer for rejectBackoff, so it is
	// never asked again in a loop yet still gets other work.
	rejected    map[peerKey]map[Block]time.Time
	pieces      map[int]*pieceState
	active      []int        // started pieces in start order
	unrequested int          // missing blocks with no requester
	paroled     map[int]bool // pieces whose next attempt must have one source
	rng         *rand.Rand
}

func newPicker(pieceLength, totalLength int64, completed []bool, rng *rand.Rand) *picker {
	pk := &picker{
		pieceLength: pieceLength,
		totalLength: totalLength,
		numPieces:   len(completed),
		verifiedSet: slices.Clone(completed),
		avail:       make([]int, len(completed)),
		has:         map[peerKey][]bool{},
		hasCount:    map[peerKey]int{},
		paroled:     map[int]bool{},
		wanted:      map[peerKey]int{},
		outstanding: map[peerKey]map[Block]struct{}{},
		rejected:    map[peerKey]map[Block]time.Time{},
		pieces:      map[int]*pieceState{},
		rng:         rng,
	}
	for i, done := range completed {
		if done {
			pk.verified++
		} else {
			pk.unrequested += pk.numBlocks(i)
		}
	}
	return pk
}

func (pk *picker) pieceSize(i int) int {
	return int(min(pk.pieceLength, pk.totalLength-int64(i)*pk.pieceLength))
}

func (pk *picker) numBlocks(i int) int { return (pk.pieceSize(i) + blockSize - 1) / blockSize }

func (pk *picker) block(i, b int) Block {
	begin := b * blockSize
	return Block{i, begin, min(blockSize, pk.pieceSize(i)-begin)}
}

// blocks returns every block of piece i in order.
func (pk *picker) blocks(i int) []Block {
	out := make([]Block, pk.numBlocks(i))
	for b := range out {
		out[b] = pk.block(i, b)
	}
	return out
}

// PeerHas records that key has piece i, from a Have or a Bitfield bit.
func (pk *picker) PeerHas(key peerKey, i int) {
	if i < 0 || i >= pk.numPieces {
		return
	}
	has := pk.has[key]
	if has == nil {
		has = make([]bool, pk.numPieces)
		pk.has[key] = has
	}
	if !has[i] {
		has[i] = true
		pk.hasCount[key]++
		pk.avail[i]++
		if !pk.verifiedSet[i] {
			pk.wanted[key]++
		}
	}
}

// PeerGone forgets key, and returns and releases its outstanding requests.
func (pk *picker) PeerGone(key peerKey) []Block {
	for i, h := range pk.has[key] {
		if h {
			pk.avail[i]--
		}
	}
	delete(pk.has, key)
	delete(pk.hasCount, key)
	delete(pk.wanted, key)
	out := make([]Block, 0, len(pk.outstanding[key]))
	for b := range pk.outstanding[key] {
		out = append(out, b)
	}
	slices.SortFunc(out, func(x, y Block) int { return cmp.Or(x.Piece-y.Piece, x.Begin-y.Begin) })
	pk.PeerChoked(key) // releases out and restarts the paroled pieces key owns
	delete(pk.outstanding, key)
	delete(pk.rejected, key)
	return out
}

// Wants reports whether key has a piece we have not verified, which is when
// BEP 3 says we should be interested in it.
func (pk *picker) Wants(key peerKey) bool { return pk.wanted[key] > 0 }

// isSeed reports that key has every piece.
func (pk *picker) isSeed(key peerKey) bool { return pk.hasCount[key] == pk.numPieces }

func (pk *picker) outstandingCount(key peerKey) int { return len(pk.outstanding[key]) }

// outstandingBlocks returns the blocks requested from key and not received.
func (pk *picker) outstandingBlocks(key peerKey) []Block {
	out := make([]Block, 0, len(pk.outstanding[key]))
	for b := range pk.outstanding[key] {
		out = append(out, b)
	}
	return out
}

// Endgame reports whether every missing block is requested.
func (pk *picker) Endgame() bool { return pk.unrequested == 0 && pk.verified < pk.numPieces }

// Next returns up to n blocks for key and records them as requested from it.
func (pk *picker) Next(key peerKey, n int) []Block {
	has := pk.has[key]
	if has == nil || n <= 0 {
		return nil
	}
	var out []Block
	take := func(i int, endgame bool) {
		ps := pk.pieces[i]
		if pk.paroled[i] && (ps != nil && ps.owner != key || ps == nil && pk.rejectedIn(key, i)) {
			return
		}
		for b := 0; b < pk.numBlocks(i) && len(out) < n; b++ {
			if ps != nil && ps.received[b] {
				continue
			}
			if ps != nil && len(ps.requesters[b]) > 0 && (!endgame || slices.Contains(ps.requesters[b], key)) {
				continue
			}
			blk := pk.block(i, b)
			if pk.isRejected(key, blk) {
				continue
			}
			pk.requestFor(key, blk)
			ps = pk.pieces[i]
			out = append(out, blk)
		}
	}
	for _, i := range slices.Clone(pk.active) {
		if has[i] && len(out) < n {
			take(i, false)
		}
	}
	var skip map[int]bool // unstarted pieces with a block key rejected
	for blk, at := range pk.rejected[key] {
		if time.Since(at) >= rejectBackoff {
			delete(pk.rejected[key], blk) // expired
			continue
		}
		if pk.pieces[blk.Piece] == nil {
			if skip == nil {
				skip = map[int]bool{}
			}
			skip[blk.Piece] = true
		}
	}
	for len(out) < n {
		i := pk.pickNew(has, skip)
		if i < 0 {
			break
		}
		before := len(out)
		take(i, false)
		if len(out) == before {
			break // cannot happen for an eligible piece; never spin
		}
	}
	if len(out) < n && pk.Endgame() {
		for _, i := range slices.Clone(pk.active) {
			if has[i] && len(out) < n {
				take(i, true)
			}
		}
	}
	return out
}

// pickNew returns a piece key has that is neither verified, started nor in
// skip, or -1: random while fewer than randomFirstPieces are verified, else rarest
// with random tie-breaks.
func (pk *picker) pickNew(has []bool, skip map[int]bool) int {
	eligible := func(i int) bool {
		return has[i] && !pk.verifiedSet[i] && pk.pieces[i] == nil && (skip == nil || !skip[i])
	}
	start := pk.rng.IntN(pk.numPieces)
	if pk.verified < randomFirstPieces {
		for k := range pk.numPieces {
			if i := (start + k) % pk.numPieces; eligible(i) {
				return i
			}
		}
		return -1
	}
	best := -1
	for k := range pk.numPieces {
		i := (start + k) % pk.numPieces
		if eligible(i) && (best < 0 || pk.avail[i] < pk.avail[best]) {
			best = i
			if pk.avail[i] == 1 {
				break // nothing is rarer than one holder
			}
		}
	}
	return best
}

// requestFor records blk as requested from key, starting its piece if needed.
func (pk *picker) requestFor(key peerKey, blk Block) {
	ps := pk.pieces[blk.Piece]
	if ps == nil {
		nb := pk.numBlocks(blk.Piece)
		ps = &pieceState{requesters: make([][]peerKey, nb), received: make([]bool, nb), owner: key}
		pk.pieces[blk.Piece] = ps
		pk.active = append(pk.active, blk.Piece)
	}
	b := blk.Begin / blockSize
	if slices.Contains(ps.requesters[b], key) {
		return
	}
	if len(ps.requesters[b]) == 0 && !ps.received[b] {
		pk.unrequested--
	}
	ps.requesters[b] = append(ps.requesters[b], key)
	if pk.outstanding[key] == nil {
		pk.outstanding[key] = map[Block]struct{}{}
	}
	pk.outstanding[key][blk] = struct{}{}
}

// Received records blk as arriving from key. A block key was not asked for,
// or one already received, is not accepted. others are the peers blk was
// also requested from, which the caller should send Cancel. pieceDone is
// true when this was the piece's last missing block.
func (pk *picker) Received(key peerKey, blk Block) (accepted bool, others []peerKey, pieceDone bool) {
	if _, ok := pk.outstanding[key][blk]; !ok {
		return false, nil, false
	}
	ps := pk.pieces[blk.Piece]
	b := blk.Begin / blockSize
	for _, k := range ps.requesters[b] {
		delete(pk.outstanding[k], blk)
		if k != key {
			others = append(others, k)
		}
	}
	ps.requesters[b] = nil
	ps.received[b] = true
	ps.nReceived++
	return true, others, ps.nReceived == len(ps.received)
}

// Rejected handles a BEP 6 Reject of blk from key: it releases blk only if
// it is outstanding to key, and reports whether it was. key is not offered
// blk again for rejectBackoff or until ClearRejected. A rejected block of
// a paroled piece key owns restarts the piece, as Release does.
func (pk *picker) Rejected(key peerKey, blk Block) bool {
	if _, ok := pk.outstanding[key][blk]; !ok {
		return false
	}
	if pk.rejected[key] == nil {
		pk.rejected[key] = map[Block]time.Time{}
	}
	pk.rejected[key][blk] = time.Now()
	pk.Release(key, []Block{blk})
	return true
}

// rejectedIn reports whether key rejected a block of piece i. Such a peer
// may not become the sole source of a paroled piece: it would never be
// asked for that block, and nobody else could fetch it.
func (pk *picker) rejectedIn(key peerKey, i int) bool {
	for blk := range pk.rejected[key] {
		if blk.Piece == i && pk.isRejected(key, blk) {
			return true
		}
	}
	return false
}

// rejectBackoff is how long a peer is not asked again for a block it
// rejected: long enough to never loop, short enough that a sole source
// whose queue was full is asked again (the loop's tick refills idle peers).
var rejectBackoff = 5 * time.Second

// isRejected reports that key rejected blk within rejectBackoff.
func (pk *picker) isRejected(key peerKey, blk Block) bool {
	at, ok := pk.rejected[key][blk]
	return ok && time.Since(at) < rejectBackoff
}

// ClearRejected lets key be asked for the blocks it rejected again, once it
// unchokes us; otherwise they expire after rejectBackoff.
func (pk *picker) ClearRejected(key peerKey) { delete(pk.rejected, key) }

// NextIn is Next limited to pieces, the ones key allows us to request while
// it chokes us (BEP 6 Allowed Fast). Blocks already requested are never
// requested again.
func (pk *picker) NextIn(key peerKey, n int, pieces []int) []Block {
	has := pk.has[key]
	var out []Block
	for _, i := range pieces {
		if len(out) >= n || has == nil || !has[i] || pk.verifiedSet[i] {
			continue
		}
		ps := pk.pieces[i]
		if pk.paroled[i] && (ps != nil && ps.owner != key || ps == nil && pk.rejectedIn(key, i)) {
			continue
		}
		for b := 0; b < pk.numBlocks(i) && len(out) < n; b++ {
			if ps != nil && (ps.received[b] || len(ps.requesters[b]) > 0) {
				continue
			}
			blk := pk.block(i, b)
			if pk.isRejected(key, blk) {
				continue
			}
			pk.requestFor(key, blk)
			ps = pk.pieces[i]
			out = append(out, blk)
		}
	}
	return out
}

// Release returns blocks requested from key to the pool, on a choke, a snub
// or a disconnect.
func (pk *picker) Release(key peerKey, blocks []Block) {
	for _, blk := range blocks {
		if _, ok := pk.outstanding[key][blk]; !ok {
			continue
		}
		ps := pk.pieces[blk.Piece]
		if pk.paroled[blk.Piece] && ps.owner == key {
			// shortcut: drops the blocks the owner already sent; fine while
			// parole is rare (only after a shared hash failure).
			pk.PieceFailed(blk.Piece) // start over with a new sole source
			continue
		}
		delete(pk.outstanding[key], blk)
		b := blk.Begin / blockSize
		ps.requesters[b] = slices.DeleteFunc(ps.requesters[b], func(k peerKey) bool { return k == key })
		if len(ps.requesters[b]) == 0 && !ps.received[b] {
			pk.unrequested++
		}
		if ps.nReceived == 0 && !slices.ContainsFunc(ps.requesters, func(r []peerKey) bool { return len(r) > 0 }) {
			pk.forget(blk.Piece) // nothing started after all
		}
	}
}

func (pk *picker) forget(i int) {
	delete(pk.pieces, i)
	pk.active = slices.DeleteFunc(pk.active, func(x int) bool { return x == i })
}

// unclaimed returns the blocks of piece i that are neither received nor
// requested from anyone: all of them for a piece nobody started.
func (pk *picker) unclaimed(i int) []Block {
	ps := pk.pieces[i]
	if ps == nil {
		return pk.blocks(i)
	}
	if pk.paroled[i] {
		return nil // its owner fetches all of it
	}
	var out []Block
	for b := range ps.received {
		if !ps.received[b] && len(ps.requesters[b]) == 0 {
			out = append(out, pk.block(i, b))
		}
	}
	return out
}

// PieceVerified marks piece i complete.
func (pk *picker) PieceVerified(i int) {
	if pk.verifiedSet[i] {
		return
	}
	pk.verifiedSet[i] = true
	pk.verified++
	delete(pk.paroled, i)
	for k, has := range pk.has {
		if has[i] {
			pk.wanted[k]--
		}
	}
	pk.forget(i)
}

// Parole makes the next attempt at piece i come from one source, so a
// failure names a single sender. It lasts until the piece verifies.
func (pk *picker) Parole(i int) { pk.paroled[i] = true }

// PieceFailed makes piece i fully missing again after a hash failure.
func (pk *picker) PieceFailed(i int) {
	if ps := pk.pieces[i]; ps != nil {
		for b, reqs := range ps.requesters {
			for _, k := range reqs {
				delete(pk.outstanding[k], pk.block(i, b))
			}
			if ps.received[b] || len(reqs) > 0 {
				pk.unrequested++
			}
		}
	}
	pk.forget(i)
}

// PeerChoked releases key's requests, as BEP 3 says a choke discards them,
// and restarts the paroled pieces key owns: no other source may fetch them,
// so they would freeze while key keeps us choked.
func (pk *picker) PeerChoked(key peerKey) {
	pk.Release(key, pk.outstandingBlocks(key))
	pk.RestartParoled(key)
}

// RestartParoled restarts the paroled pieces key owns, for a BEP 3 choke.
func (pk *picker) RestartParoled(key peerKey) {
	for i := range pk.paroled {
		// A piece with every block in is being stored; its result decides.
		if ps := pk.pieces[i]; ps != nil && ps.owner == key && ps.nReceived < len(ps.received) {
			pk.PieceFailed(i)
		}
	}
}
