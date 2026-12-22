package piece

import (
	"bytes"
	"context"
	"crypto/sha1"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
	"log/slog"
	"net/netip"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/webseed"
)

const blockSize = 16 * 1024 // 16KB

type SourceKind string

const (
	SourcePeer    SourceKind = "peer"
	SourceWebSeed SourceKind = "webseed"
)

type SourceSnapshot struct {
	Kind      SourceKind
	Endpoint  string
	State     string
	Direction string
	Transport string // "tcp" or "utp" for peers
}

// Manager orchestrates piece downloading across multiple peers.
type Manager struct {
	totalPieces  int
	pieceLength  uint64
	totalLength  uint64
	pieceHashes  [][20]byte
	peers        []*peer.PeerConnection
	localID      peer.PeerID         // ours; zero if unknown
	uploadedGone uint64              // bytes uploaded to peers since pruned; guarded by mu
	uploadedBase uint64              // uploaded in earlier runs of the program; guarded by mu
	banned       map[netip.Addr]bool // peers that kept sending bad pieces; guarded by mu
	banHook      func(netip.Addr)    // told about each new ban; guarded by mu
	webseeds     []webseed.Source
	completed    []bool
	bufs         *bufList // recycled piece buffers
	outputName   string   // torrent name for output files

	requestTimeout time.Duration // snub timeout for outstanding block requests
	webseedRetry   time.Duration // first webseed backoff; doubles to maxWebseedRetry
	chokeEvery     time.Duration // how often the choker re-picks whom to upload to
	saveEvery      time.Duration // how often Run saves resume state, if it changed

	mu          sync.Mutex
	transferred atomic.Uint64 // accepted peer/webseed payload bytes, including retries
	// sessionDownloaded counts verified bytes stored this session (BEP 3 "downloaded").
	sessionDownloaded atomic.Uint64

	// Resume support
	savePath string               // path to .gtstate file (empty = no periodic saves)
	stamps   []FileStamp          // the payload files' stamps as last saved; nil if unknown
	stamped  []bool               // the pieces completed at that save
	tf       *torrent.TorrentFile // for the payload's stamps
	infoHash torrent.InfoHash     // for matching saved state

	// Upload support
	store       Storage                     // set during Run for serving uploaded pieces
	admit       chan<- *peer.PeerConnection // the running loop's; nil when idle
	loopDone    <-chan struct{}
	downloading bool
	refusing    bool           // set by ClosePeers until AdmitPeers
	watchers    sync.WaitGroup // one per registered peer, until it is unregistered

	// Status output
	log *slog.Logger // bans and resume-save failures; discarded by default

	// down caps block requests and webseed fetches, up the blocks served;
	// nil is unlimited. Set before Run.
	down, up *ratelimit.Limiter
}

// NewManager creates a Manager ready to start downloading.
func NewManager(tf *torrent.TorrentFile, peers []*peer.PeerConnection) *Manager {
	m := &Manager{
		tf:             tf,
		totalPieces:    len(tf.PieceHashes),
		pieceLength:    uint64(tf.PieceLength),
		totalLength:    uint64(tf.Length),
		pieceHashes:    tf.PieceHashes,
		peers:          peers,
		webseeds:       webseed.NewSources(tf),
		outputName:     tf.Name,
		infoHash:       tf.InfoHash,
		saveEvery:      defaultSaveEvery,
		completed:      make([]bool, len(tf.PieceHashes)),
		bufs:           newBufList(int(tf.PieceLength), 16),
		requestTimeout: defaultRequestTimeout,
		webseedRetry:   time.Second,
		chokeEvery:     defaultChokeEvery,
		log:            slog.New(slog.DiscardHandler),
	}
	for _, p := range peers {
		if p != nil {
			m.watchPeer(p)
		}
	}
	return m
}

// watchPeer unregisters p once its connection closes, so the same peer can
// reconnect and closed peers stop counting toward limits.
func (m *Manager) watchPeer(p *peer.PeerConnection) {
	m.watchers.Go(func() {
		<-p.Done()
		m.mu.Lock()
		defer m.mu.Unlock()
		// shortcut: a block whose write finishes after Done is not counted;
		// at most one block per disconnect, fine for tracker stats.
		m.uploadedGone += p.UploadedBytes()
		m.peers = slices.DeleteFunc(m.peers, func(q *peer.PeerConnection) bool { return q == p })
	})
}

// ClosePeers closes every peer and returns once none is registered; until
// AdmitPeers, AddPeers refuses and closes new ones. A stopped torrent's
// manager drains this way, so a late inbound or dialled peer cannot join it.
func (m *Manager) ClosePeers() {
	m.mu.Lock()
	m.refusing = true
	peers := slices.Clone(m.peers)
	m.mu.Unlock()
	for _, p := range peers {
		p.Close()
	}
	m.watchers.Wait() // no watcher starts while refusing
}

// AdmitPeers lets AddPeers take peers again after ClosePeers.
func (m *Manager) AdmitPeers() {
	m.mu.Lock()
	m.refusing = false
	m.mu.Unlock()
}

// Run fetches every missing piece from the registered peers, peers added
// later through AddPeers, and the webseeds, writing verified pieces to store
// and serving uploads from it. One loop goroutine drives it; see loop. The
// caller owns store and closes it after Run returns. Pieces already marked
// completed are skipped. If SetResumePath was called, progress is saved
// every saveEvery while it changes, and when Run returns.
//
// Once every piece is stored, Run calls onComplete (from its own goroutine,
// so onComplete must not block) and keeps seeding until ctx ends or a write
// fails. With a nil onComplete it returns nil then instead.
func (m *Manager) Run(parent context.Context, store Storage, onComplete func()) error {
	if parent == nil {
		parent = context.Background()
	}
	defer m.saveResume(store) // on shutdown

	l := newLoop(m, store)
	m.mu.Lock()
	m.store = store
	m.admit, m.loopDone = l.admit, l.stop
	m.downloading = true
	initial := slices.Clone(m.peers)
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.downloading = false
		m.admit, m.loopDone = nil, nil
		m.store = nil
		m.mu.Unlock()
	}()

	return l.run(parent, initial, onComplete)
}

// initPeerUpload prepares a connection that has just joined m.peers. It must
// run after the peer is in m.peers: pieces completed from then on reach it
// through announceHave, and pieces completed earlier, after its bitfield was
// captured at connect time, are announced here. Overlap only produces a
// harmless duplicate Have.
func (m *Manager) initPeerUpload(p *peer.PeerConnection) {
	p.ConfigureTorrent(m.totalPieces, int64(m.pieceLength), int64(m.totalLength))
	p.SetPieceDataHandler(m.readUploadBlock)
	p.SetUploadLimiter(m.up)
	for i, done := range m.Completed() {
		if done && !p.AdvertisedHas(i) {
			p.SendHave(uint32(i))
		}
	}
}

// BitfieldMessage returns the first message to send on a new connection.
// Without Fast it is our bitfield, or nil when we have no verified pieces
// (the bitfield is then optional under BEP 3). With Fast one is mandatory:
// HaveNone, HaveAll, or the bitfield.
func (m *Manager) BitfieldMessage(fast bool) *peer.Message {
	completed := m.Completed()
	switch n := CountCompleted(completed); {
	case fast && n == 0:
		return &peer.Message{ID: peer.MsgHaveNone} // BEP 6: one is mandatory
	case fast && n == len(completed):
		return &peer.Message{ID: peer.MsgHaveAll}
	case n == 0:
		return nil
	}
	return &peer.Message{ID: peer.MsgBitfield, Payload: peer.BuildBitfieldBytes(completed)}
}

func (m *Manager) readUploadBlock(work peer.PieceWork) ([]byte, bool) {
	if !peer.ValidateRequest(work, m.totalPieces, int64(m.pieceLength), int64(m.totalLength)) {
		return nil, false
	}
	m.mu.Lock()
	completed := m.completed[work.Index]
	store := m.store
	m.mu.Unlock()
	if !completed || store == nil {
		return nil, false
	}
	data := make([]byte, work.Length)
	n, err := store.ReadAt(data, int64(work.Index)*int64(m.pieceLength)+int64(work.Begin))
	return data, err == nil && n == len(data)
}

func (m *Manager) sizeOfPiece(idx int) uint64 {
	pieceSize := m.pieceLength
	if idx == m.totalPieces-1 {
		pieceSize = m.totalLength - uint64(idx)*m.pieceLength
	}
	return pieceSize
}

// verifyPiece checks the assembled piece data against the expected SHA1 hash.
func (m *Manager) verifyPiece(index uint32, data []byte) bool {
	hash := sha1.Sum(data)
	return bytes.Equal(hash[:], m.pieceHashes[index][:])
}

// Helpers

func (m *Manager) markCompleted(index uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.completed[index] = true
}

// SetCompleted overrides the completed bitfield with a saved state.
func (m *Manager) SetCompleted(completed []bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(completed) == len(m.completed) {
		copy(m.completed, completed)
	}
}

// SetLogger sets where bans and resume-save failures are reported.
func (m *Manager) SetLogger(l *slog.Logger) { m.log = l }

// PeerCount returns how many open peer connections are registered.
func (m *Manager) PeerCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.peers)
}

// MaxPeers caps open peer connections, inbound and outbound together (#19).
const MaxPeers = 60

// SetLocalID tells the manager our peer ID, to settle simultaneous opens.
// Call it before AddPeers.
func (m *Manager) SetLocalID(id peer.PeerID) { m.localID = id }

// simultaneousOpenWindow is how young an existing connection must be for a
// second one to the same peer to count as both of us dialling at once.
// shortcut: each side judges age on its own clock, so dials landing about
// this far apart can be settled differently and both close; upgrade to a
// rule both sides compute the same way if that shows up in practice.
var simultaneousOpenWindow = 10 * time.Second

// staleAfter is how long an existing connection may be silent before a new
// one from the same peer replaces it: past every keep-alive interval (BEP
// 3 says two minutes), so the old one is presumed dead, e.g. dropped by a
// NAT without a FIN, before our reader's own idle timeout notices.
var staleAfter = 150 * time.Second

// prefer reports whether candidate should replace existing, a connection to
// the same peer. A silent existing connection is presumed dead. When two
// peers dial each other at once, both keep the connection opened by the
// lower peer ID, so they keep the same one; otherwise the existing
// connection stays, so a working one is never cut.
func (m *Manager) prefer(candidate, existing *peer.PeerConnection) bool {
	if candidate.AddrPort().Addr() != existing.AddrPort().Addr() {
		return false // peer IDs are self-declared: only the same host may take over
	}
	if time.Since(existing.LastRead()) > staleAfter {
		return true
	}
	if m.localID == (peer.PeerID{}) || candidate.Direction() == existing.Direction() ||
		time.Since(existing.Created()) > simultaneousOpenWindow {
		return false
	}
	remote := candidate.PeerID()
	outboundWins := bytes.Compare(m.localID[:], remote[:]) < 0
	return (candidate.Direction() == peer.DirectionOutbound) == outboundWins
}

// AddPeers appends newly discovered connections and starts workers immediately
// when a download is active. It returns the number of accepted connections.
func (m *Manager) AddPeers(peers []*peer.PeerConnection) int {
	m.mu.Lock()
	if m.refusing {
		m.mu.Unlock()
		for _, p := range peers {
			if p != nil {
				p.Close()
			}
		}
		return 0
	}
	seenIDs := make(map[peer.PeerID]*peer.PeerConnection, len(m.peers)+len(peers))
	seenEndpoints := make(map[netip.AddrPort]struct{}, len(m.peers)+len(peers))
	for _, existing := range m.peers {
		if existing != nil && existing.Active() { // a closed one may reconnect
			if existing.PeerID() != (peer.PeerID{}) {
				seenIDs[existing.PeerID()] = existing
			}
			if ap := existing.AddrPort(); ap.IsValid() {
				seenEndpoints[ap] = struct{}{}
			}
		}
	}
	valid := make([]*peer.PeerConnection, 0, len(peers))
	for _, candidate := range peers {
		if candidate == nil || !candidate.Active() {
			continue
		}
		id := candidate.PeerID()
		var replaced *peer.PeerConnection // closed only if candidate gets in
		if id != (peer.PeerID{}) {
			if existing, duplicate := seenIDs[id]; duplicate {
				if !m.prefer(candidate, existing) {
					candidate.Close()
					continue
				}
				replaced = existing
			}
		}
		if endpoint := candidate.AddrPort(); endpoint.IsValid() {
			_, duplicate := seenEndpoints[endpoint]
			if duplicate && (replaced == nil || replaced.AddrPort() != endpoint) { // replacing frees it
				candidate.Close()
				continue
			}
			seenEndpoints[endpoint] = struct{}{}
		}
		if m.banned[candidate.AddrPort().Addr()] {
			candidate.Close()
			continue
		}
		freed := 0
		if replaced != nil {
			freed = 1
		}
		if len(m.peers)+len(valid)-freed >= MaxPeers {
			candidate.Close()
			continue
		}
		if replaced != nil {
			// Its watcher drops it from m.peers and banks its upload bytes
			// together, so the upload total never dips; the cap check above
			// already discounted it. One from this batch is just unlisted.
			replaced.Close()
			valid = slices.DeleteFunc(valid, func(q *peer.PeerConnection) bool { return q == replaced })
		}
		if id != (peer.PeerID{}) {
			seenIDs[id] = candidate
		}
		valid = append(valid, candidate)
	}
	if len(valid) == 0 {
		m.mu.Unlock()
		return 0
	}
	m.peers = append(m.peers, valid...)
	for _, p := range valid {
		m.watchPeer(p)
	}
	admit, loopDone := m.admit, m.loopDone
	m.mu.Unlock()

	for _, p := range valid {
		if admit == nil {
			break // Download attaches registered peers when it starts
		}
		select {
		case admit <- p:
		case <-loopDone:
			admit = nil
		}
	}
	return len(valid)
}

// SetBanHook registers f to hear about every address banned for sending bad
// pieces, so the dialer can stop trying it. f runs on the download loop and
// must not block.
func (m *Manager) SetBanHook(f func(netip.Addr)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.banHook = f
}

// ban refuses ip from now on and reports it to the ban hook.
func (m *Manager) ban(ip netip.Addr) {
	m.mu.Lock()
	if m.banned == nil {
		m.banned = map[netip.Addr]bool{}
	}
	m.banned[ip] = true
	hook := m.banHook
	m.mu.Unlock()
	if hook != nil {
		hook(ip)
	}
}

func (m *Manager) isBanned(ip netip.Addr) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.banned[ip]
}

// Completed returns a copy of the completed bitfield for external save.
func (m *Manager) Completed() []bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]bool, len(m.completed))
	copy(out, m.completed)
	return out
}

// saveResume writes the completed pieces to the resume file, if one is
// set, once store has flushed them. Files we wrote new pieces to since the
// last save are stamped after the flush; the others keep their stamp, so
// one another program changed is checked at the next start. A failed flush
// keeps the previous file: it vouches only for pieces flushed before.
func (m *Manager) saveResume(store Storage) {
	if m.savePath == "" {
		return
	}
	completed := m.Completed() // before the flush: every piece in it is flushed
	if err := store.Sync(); err != nil {
		m.log.Warn("flushing the payload failed; resume state not saved", "err", err)
		return
	}
	fresh := slices.Clone(completed)
	for i := range m.stamped {
		fresh[i] = completed[i] && !m.stamped[i]
	}
	stamps := restamp(m.tf, m.stamps, Stamps(filepath.Dir(m.savePath), m.tf), fresh)
	if err := SaveResume(m.savePath, m.infoHash, completed, stamps); err != nil {
		m.log.Warn("saving resume state failed", "err", err)
		return
	}
	m.stamps, m.stamped = stamps, completed
}

// SetResumePath makes Run save progress to path every saveEvery, at
// completion and when it returns.
func (m *Manager) SetResumePath(path string) { m.savePath = path }

// SetStamps gives the payload files' stamps from when the pieces completed
// so far were known good. Without them saves carry none, and the next
// start checks everything.
func (m *Manager) SetStamps(files []FileStamp) { m.stamps, m.stamped = files, m.Completed() }

// TorrentName returns the torrent's display name.
func (m *Manager) TorrentName() string { return m.outputName }

// TotalLength returns the total size of the torrent in bytes.
func (m *Manager) TotalLength() uint64 { return m.totalLength }

// WebSeedCount returns the number of configured HTTP sources.
func (m *Manager) WebSeedCount() int { return len(m.webseeds) }

// SourceSnapshots returns a stable, thread-safe view of every active peer and
// configured webseed for terminal and diagnostic interfaces.
func (m *Manager) SourceSnapshots() []SourceSnapshot {
	m.mu.Lock()
	peers := append([]*peer.PeerConnection(nil), m.peers...)
	webseeds := append([]webseed.Source(nil), m.webseeds...)
	m.mu.Unlock()

	out := make([]SourceSnapshot, 0, len(peers)+len(webseeds))
	for _, connection := range peers {
		if connection == nil {
			continue
		}
		state := "active"
		if !connection.Active() {
			state = "closed"
		}
		out = append(out, SourceSnapshot{Kind: SourcePeer, Endpoint: connection.RemoteAddr(), State: state, Direction: string(connection.Direction()), Transport: connection.Transport()})
	}
	for _, source := range webseeds {
		snapshot := source.Snapshot()
		out = append(out, SourceSnapshot{Kind: SourceWebSeed, Endpoint: snapshot.Name, State: string(snapshot.State)})
	}
	return out
}

// CompletedBytes returns the exact number of verified bytes represented by the
// completed bitfield. The final piece may be shorter than pieceLength.
func (m *Manager) CompletedBytes() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	var total uint64
	for i, complete := range m.completed {
		if !complete {
			continue
		}
		size := m.pieceLength
		if i == m.totalPieces-1 {
			size = m.totalLength - uint64(i)*m.pieceLength
		}
		total += size
	}
	return total
}

// SetLimits caps the download and upload rates; nil is unlimited. Call
// before Run.
func (m *Manager) SetLimits(down, up *ratelimit.Limiter) { m.down, m.up = down, up }

// TransferredBytes returns accepted download payload bytes. Unlike
// CompletedBytes, it includes data that is later rejected or downloaded again.
func (m *Manager) TransferredBytes() uint64 { return m.transferred.Load() }

// SessionDownloadedBytes returns the verified payload stored since Download
// started, excluding pieces resumed from disk. It is BEP 3's "downloaded".
func (m *Manager) SessionDownloadedBytes() uint64 { return m.sessionDownloaded.Load() }

// SetUploadedBase counts n bytes uploaded before this Manager existed into
// UploadedBytes, so seed limits span restarts.
func (m *Manager) SetUploadedBase(n uint64) {
	m.mu.Lock()
	m.uploadedBase = n
	m.mu.Unlock()
}

// UploadedBytes returns payload bytes successfully written to remote peers,
// the SetUploadedBase included.
func (m *Manager) UploadedBytes() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	total := m.uploadedBase + m.uploadedGone
	for _, connection := range m.peers {
		if connection != nil {
			total += connection.UploadedBytes()
		}
	}
	return total
}

// Peers returns the list of connected peer connections.
func (m *Manager) Peers() []*peer.PeerConnection {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*peer.PeerConnection, len(m.peers))
	copy(out, m.peers)
	return out
}
