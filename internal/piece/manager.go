package piece

import (
	"bytes"
	"context"
	"crypto/sha1"
	"fmt"
	"io"
	"net/netip"
	"os"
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
}

// Manager orchestrates piece downloading across multiple peers.
type Manager struct {
	totalPieces  int
	pieceLength  uint64
	totalLength  uint64
	pieceHashes  [][20]byte
	peers        []*peer.PeerConnection
	uploadedGone uint64              // bytes uploaded to peers since pruned; guarded by mu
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
	savePath string   // path to .gtstate file (empty = no periodic saves)
	infoHash [20]byte // for matching saved state

	// Upload support
	store       Storage                     // set during Run for serving uploaded pieces
	admit       chan<- *peer.PeerConnection // the running loop's; nil when idle
	loopDone    <-chan struct{}
	downloading bool

	// Status output
	logWriter io.Writer // status messages (stderr by default, silenced in TUI mode)
	status    string    // high-level runtime status for the TUI
}

// NewManager creates a Manager ready to start downloading.
func NewManager(tf *torrent.TorrentFile, peers []*peer.PeerConnection) *Manager {
	m := &Manager{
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
		logWriter:      os.Stderr,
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
	go func() {
		<-p.Done()
		m.mu.Lock()
		defer m.mu.Unlock()
		// shortcut: a block whose write finishes after Done is not counted;
		// at most one block per disconnect, fine for tracker stats.
		m.uploadedGone += p.UploadedBytes()
		m.peers = slices.DeleteFunc(m.peers, func(q *peer.PeerConnection) bool { return q == p })
	}()
}

// Run fetches every missing piece from the registered peers, peers added
// later through AddPeers, and the webseeds, writing verified pieces to store
// and serving uploads from it. One loop goroutine drives it; see loop. The
// caller owns store and closes it after Run returns. Pieces already marked
// completed are skipped. If SetResumePath was called, progress is saved
// every saveEvery while it changes, and when Run returns.
//
// onComplete, if not nil, is called once every piece is stored. Run blocks
// until then, ctx ends, or a write fails.
func (m *Manager) Run(parent context.Context, store Storage, onComplete func()) error {
	if parent == nil {
		parent = context.Background()
	}
	defer m.saveResume() // on shutdown and on completion
	if m.allCompleted() {
		fmt.Fprintf(m.logWriter, "All %d pieces already completed\n", m.totalPieces)
		if onComplete != nil {
			onComplete()
		}
		return nil
	}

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

	if err := l.run(parent, initial); err != nil {
		return err
	}
	if m.logWriter != nil {
		fmt.Fprintln(m.logWriter) // end the progress line
	}
	if onComplete != nil {
		onComplete()
	}
	return nil
}

// initPeerUpload prepares a connection that has just joined m.peers. It must
// run after the peer is in m.peers: pieces completed from then on reach it
// through announceHave, and pieces completed earlier, after its bitfield was
// captured at connect time, are announced here. Overlap only produces a
// harmless duplicate Have.
func (m *Manager) initPeerUpload(p *peer.PeerConnection) {
	p.ConfigureTorrent(m.totalPieces, int64(m.pieceLength), int64(m.totalLength))
	p.SetPieceDataHandler(m.readUploadBlock)
	for i, done := range m.Completed() {
		if done && !p.AdvertisedHas(i) {
			p.SendHave(uint32(i))
		}
	}
}

// BitfieldMessage returns our bitfield as the first message to send on a new
// connection, or nil when we have no verified pieces (the bitfield is then
// optional under BEP 3).
func (m *Manager) BitfieldMessage() *peer.Message {
	completed := m.Completed()
	if CountCompleted(completed) == 0 {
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

// allCompleted returns true when every piece is marked done.
func (m *Manager) allCompleted() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.completed {
		if !c {
			return false
		}
	}
	return true
}

// SetCompleted overrides the completed bitfield with a saved state.
func (m *Manager) SetCompleted(completed []bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(completed) == len(m.completed) {
		copy(m.completed, completed)
	}
}

// SetLogWriter sets the writer for status/progress messages.
// Pass io.Discard to silence all progress output (used in TUI mode).
func (m *Manager) SetLogWriter(w io.Writer) {
	m.logWriter = w
}

// SetStatus updates the high-level runtime status shown in the TUI.
func (m *Manager) SetStatus(status string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.status = status
}

// Status returns the latest runtime status string.
func (m *Manager) Status() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status
}

// PeerCount returns how many open peer connections are registered.
func (m *Manager) PeerCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.peers)
}

// MaxPeers caps open peer connections, inbound and outbound together (#19).
const MaxPeers = 60

// AddPeers appends newly discovered connections and starts workers immediately
// when a download is active. It returns the number of accepted connections.
func (m *Manager) AddPeers(peers []*peer.PeerConnection) int {
	m.mu.Lock()
	seenIDs := make(map[[20]byte]struct{}, len(m.peers)+len(peers))
	seenEndpoints := make(map[netip.AddrPort]struct{}, len(m.peers)+len(peers))
	for _, existing := range m.peers {
		if existing != nil {
			if existing.PeerID() != ([20]byte{}) {
				seenIDs[existing.PeerID()] = struct{}{}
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
		if id != ([20]byte{}) {
			if _, duplicate := seenIDs[id]; duplicate {
				candidate.Close()
				continue
			}
			seenIDs[id] = struct{}{}
		}
		if endpoint := candidate.AddrPort(); endpoint.IsValid() {
			if _, duplicate := seenEndpoints[endpoint]; duplicate {
				candidate.Close()
				continue
			}
			seenEndpoints[endpoint] = struct{}{}
		}
		if m.banned[candidate.AddrPort().Addr()] {
			candidate.Close()
			continue
		}
		if len(m.peers)+len(valid) >= MaxPeers {
			candidate.Close()
			continue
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

// saveResume writes the completed pieces to the resume file, if one is set.
func (m *Manager) saveResume() {
	if m.savePath == "" {
		return
	}
	if err := SaveResume(m.savePath, m.infoHash, m.Completed()); err != nil {
		fmt.Fprintf(m.logWriter, "\nWarning: failed to save resume state: %v\n", err)
	}
}

// SetResumePath makes Run save progress to path every saveEvery, at
// completion and when it returns.
func (m *Manager) SetResumePath(path string) { m.savePath = path }

// TorrentName returns the torrent's display name.
func (m *Manager) TorrentName() string { return m.outputName }

// TotalPieces returns the total number of pieces in the torrent.
func (m *Manager) TotalPieces() int { return m.totalPieces }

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
		out = append(out, SourceSnapshot{Kind: SourcePeer, Endpoint: connection.RemoteAddr(), State: state, Direction: string(connection.Direction())})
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

// TransferredBytes returns accepted download payload bytes. Unlike
// CompletedBytes, it includes data that is later rejected or downloaded again.
func (m *Manager) TransferredBytes() uint64 { return m.transferred.Load() }

// SessionDownloadedBytes returns the verified payload stored since Download
// started, excluding pieces resumed from disk. It is BEP 3's "downloaded".
func (m *Manager) SessionDownloadedBytes() uint64 { return m.sessionDownloaded.Load() }

// UploadedBytes returns payload bytes successfully written to remote peers.
func (m *Manager) UploadedBytes() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	total := m.uploadedGone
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
