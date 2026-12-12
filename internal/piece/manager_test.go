package piece

import (
	"context"
	"crypto/sha1"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/webseed"
)

type fakeWebSeed struct {
	pieces map[uint32][]byte
}

func (f *fakeWebSeed) Name() string { return "fake" }
func (f *fakeWebSeed) FetchPiece(ctx context.Context, index uint32, length int64) ([]byte, error) {
	data := f.pieces[index]
	out := make([]byte, len(data))
	copy(out, data)
	return out, nil
}
func (f *fakeWebSeed) Disable()         {}
func (f *fakeWebSeed) HashFailed() bool { return false }
func (f *fakeWebSeed) Available() bool  { return true }
func (f *fakeWebSeed) Snapshot() webseed.Snapshot {
	return webseed.Snapshot{Name: f.Name(), State: webseed.StateReady}
}

// VerifyPiece Tests

func TestVerifyPiece_Success(t *testing.T) {
	expectedData := []byte("hello world, this is test piece data for verification")
	hash := sha1.Sum(expectedData)

	m := &Manager{
		pieceHashes: [][20]byte{hash},
	}

	if !m.verifyPiece(0, expectedData) {
		t.Fatal("expected piece verification to pass")
	}
}

func TestVerifyPiece_Failure(t *testing.T) {
	expectedData := []byte("correct piece data")
	wrongData := []byte("corrupted piece data")
	hash := sha1.Sum(expectedData)

	m := &Manager{
		pieceHashes: [][20]byte{hash},
	}

	if m.verifyPiece(0, wrongData) {
		t.Fatal("expected piece verification to fail with wrong data")
	}
}

func TestVerifyPiece_MultiplePieces(t *testing.T) {
	data0 := []byte("piece zero data")
	data1 := []byte("piece one data")
	hash0 := sha1.Sum(data0)
	hash1 := sha1.Sum(data1)

	m := &Manager{
		pieceHashes: [][20]byte{hash0, hash1},
	}

	if !m.verifyPiece(0, data0) {
		t.Fatal("piece 0 should verify correctly")
	}
	if !m.verifyPiece(1, data1) {
		t.Fatal("piece 1 should verify correctly")
	}
	if m.verifyPiece(0, data1) {
		t.Fatal("piece 0 should NOT match data1's hash")
	}
}

func TestUploadBlockRejectsInvalidRanges(t *testing.T) {
	m := &Manager{
		totalPieces: 2,
		pieceLength: 4,
		totalLength: 6,
		completed:   []bool{true, true},
	}
	for _, work := range []peer.PieceWork{
		{Index: -1, Begin: 0, Length: 1},
		{Index: 2, Begin: 0, Length: 1},
		{Index: 1, Begin: 1, Length: 2},
		{Index: 0, Begin: 0, Length: peer.MaxBlockLength + 1},
	} {
		if data, ok := m.readUploadBlock(work); ok || data != nil {
			t.Fatalf("readUploadBlock(%+v) = (%v, %v), want rejected", work, data, ok)
		}
	}
}

func TestDownloadWebSeedOnly(t *testing.T) {
	piece0 := []byte("abcd")
	piece1 := []byte("ef")
	hash0 := sha1.Sum(piece0)
	hash1 := sha1.Sum(piece1)

	tf := &torrent.TorrentFile{
		Name:        "out.bin",
		Length:      6,
		PieceLength: 4,
		PieceHashes: [][20]byte{hash0, hash1},
	}
	m := NewManager(tf, nil)
	m.webseeds = []webseed.Source{&fakeWebSeed{pieces: map[uint32][]byte{
		0: piece0,
		1: piece1,
	}}}
	m.SetLogWriter(io.Discard)

	store := NewMemStorage(tf.Length)
	if err := m.Run(context.Background(), store, nil); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, tf.Length)
	if _, err := store.ReadAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if string(data) != "abcdef" {
		t.Fatalf("file = %q, want abcdef", data)
	}
}

func TestDownloadAcceptsPeerAddedAtRuntime(t *testing.T) {
	data := []byte("abcd")
	hash := sha1.Sum(data)
	tf := &torrent.TorrentFile{
		Name:        "dynamic.bin",
		Length:      int64(len(data)),
		PieceLength: int64(len(data)),
		PieceHashes: [][20]byte{hash},
	}

	m := NewManager(tf, nil)
	m.SetLogWriter(io.Discard)
	store := NewMemStorage(tf.Length)
	done := make(chan error, 1)
	go func() { done <- m.Run(context.Background(), store, nil) }()

	deadline := time.Now().Add(time.Second)
	for {
		m.mu.Lock()
		active := m.downloading
		m.mu.Unlock()
		if active {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("download did not become active")
		}
		time.Sleep(time.Millisecond)
	}

	dynamic, closeDynamic := newServingPeer(t, []bool{true}, data)
	defer closeDynamic()
	time.Sleep(20 * time.Millisecond)
	if added := m.AddPeers([]*peer.PeerConnection{dynamic}); added != 1 {
		t.Fatalf("AddPeers() = %d, want 1", added)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("download did not complete from runtime peer")
	}

	written := make([]byte, tf.Length)
	if _, err := store.ReadAt(written, 0); err != nil {
		t.Fatal(err)
	}
	if string(written) != string(data) {
		t.Fatalf("downloaded data = %q, want %q", written, data)
	}
}

func TestAddPeersRejectsDuplicatePeerID(t *testing.T) {
	firstClient, firstServer := net.Pipe()
	defer firstServer.Close()
	first := peer.NewPeerConnection(firstClient, [20]byte{1})
	secondClient, secondServer := net.Pipe()
	defer secondServer.Close()
	second := peer.NewPeerConnection(secondClient, [20]byte{1})
	m := NewManager(&torrent.TorrentFile{Name: "dupe", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
	if added := m.AddPeers([]*peer.PeerConnection{first, second}); added != 1 {
		t.Fatalf("AddPeers() = %d, want one unique peer", added)
	}
	first.Close()
	second.Close()
}

func TestAddPeersRejectsDuplicateEndpoint(t *testing.T) {
	// Two connections to one listener share a remote address and port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	dial := func(id byte) *peer.PeerConnection {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		pc := peer.NewPeerConnection(conn, [20]byte{id})
		t.Cleanup(pc.Close)
		return pc
	}
	first, second := dial(1), dial(2)
	m := NewManager(&torrent.TorrentFile{Name: "dupe", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
	if added := m.AddPeers([]*peer.PeerConnection{first, second}); added != 1 {
		t.Fatalf("AddPeers() = %d, want one unique endpoint", added)
	}
	defer first.Close()
}

func TestDownloadCancellationPersistsResumeState(t *testing.T) {
	tf := &torrent.TorrentFile{
		Name: "cancel.bin", Length: 4, PieceLength: 4,
		PieceHashes: [][20]byte{sha1.Sum([]byte("data"))},
		InfoHash:    [20]byte{1, 2, 3},
	}
	dormant, closeDormant := newServingPeer(t, []bool{false}, nil)
	defer closeDormant()
	m := NewManager(tf, []*peer.PeerConnection{dormant})
	m.SetLogWriter(io.Discard)
	dir := t.TempDir()
	statePath := StateFilePath(dir, tf.Name, tf.InfoHash)
	m.EnablePeriodicSave(statePath, tf.InfoHash)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx, NewMemStorage(tf.Length), nil) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatalf("Download() error = %v, want context.Canceled", err)
	}
	state, err := LoadResume(statePath, tf.InfoHash, 1)
	if err != nil {
		t.Fatalf("resume state not saved on cancellation: %v", err)
	}
	if len(state.Completed) != 1 || state.Completed[0] {
		t.Fatalf("saved completion = %v, want [false]", state.Completed)
	}
}

func TestSourceSnapshotsIncludesWebseedsAndPeers(t *testing.T) {
	connection, closeConnection := newServingPeer(t, []bool{false}, nil)
	defer closeConnection()
	m := &Manager{
		peers:    []*peer.PeerConnection{connection},
		webseeds: []webseed.Source{&fakeWebSeed{}},
	}
	snapshots := m.SourceSnapshots()
	if len(snapshots) != 2 {
		t.Fatalf("SourceSnapshots() count = %d, want 2", len(snapshots))
	}
	if snapshots[0].Kind != SourcePeer || snapshots[0].State != "active" || snapshots[0].Direction != "outbound" {
		t.Fatalf("peer snapshot = %+v", snapshots[0])
	}
	if snapshots[1].Kind != SourceWebSeed || snapshots[1].Endpoint != "fake" || snapshots[1].State != "ready" {
		t.Fatalf("webseed snapshot = %+v", snapshots[1])
	}
}

func newServingPeer(t *testing.T, bitfield []bool, pieceData []byte) (*peer.PeerConnection, func()) {
	t.Helper()
	client, server := net.Pipe()
	connection := peer.NewPeerConnection(client, [20]byte{})
	connection.SetBitfield(bitfield)
	connection.Start(nil)

	go func() {
		_ = peer.WriteMessage(server, &peer.Message{ID: peer.MsgUnchoke})
		for {
			msg, err := peer.ReadMessage(server)
			if err != nil {
				return
			}
			if msg == nil || msg.ID != peer.MsgRequest || len(pieceData) == 0 {
				continue
			}
			_ = peer.WriteMessage(server, peer.BuildPiece(0, 0, pieceData))
		}
	}()

	return connection, func() {
		connection.Close()
		server.Close()
	}
}

// nextPiece Tests

func TestCompletedBytesUsesExactFinalPieceSize(t *testing.T) {
	m := &Manager{
		totalPieces: 3,
		pieceLength: 4,
		totalLength: 10,
		completed:   []bool{true, false, true},
	}

	if got, want := m.CompletedBytes(), uint64(6); got != want {
		t.Fatalf("CompletedBytes() = %d, want %d", got, want)
	}
}

func TestCompletedBytesIncludesResumedPieces(t *testing.T) {
	m := &Manager{
		totalPieces: 3,
		pieceLength: 4,
		totalLength: 10,
		completed:   make([]bool, 3),
	}
	m.SetCompleted([]bool{true, true, false})

	if got, want := m.CompletedBytes(), uint64(8); got != want {
		t.Fatalf("CompletedBytes() = %d, want %d", got, want)
	}
}

// InProgress/Completed Helpers

// flakySeed fails its first `failures` fetches, then serves pieces.
type flakySeed struct {
	fakeWebSeed
	failures int
	calls    atomic.Int32
}

func (f *flakySeed) FetchPiece(ctx context.Context, index uint32, length int64) ([]byte, error) {
	if int(f.calls.Add(1)) <= f.failures {
		return nil, errors.New("transient failure")
	}
	return f.fakeWebSeed.FetchPiece(ctx, index, length)
}

func TestWebseedWorkerRetriesTransientErrors(t *testing.T) {
	piece0 := []byte("abcd")
	tf := &torrent.TorrentFile{Name: "out.bin", Length: 4, PieceLength: 4, PieceHashes: [][20]byte{sha1.Sum(piece0)}}
	m := NewManager(tf, nil)
	m.webseedRetry = 10 * time.Millisecond
	m.webseeds = []webseed.Source{&flakySeed{fakeWebSeed: fakeWebSeed{pieces: map[uint32][]byte{0: piece0}}, failures: 2}}
	m.SetLogWriter(io.Discard)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := m.Run(ctx, NewMemStorage(tf.Length), nil); err != nil {
		t.Fatalf("download with a webseed that recovers: %v", err)
	}
}

func TestWebseedWorkerStopsOnCancel(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "out.bin", Length: 4, PieceLength: 4, PieceHashes: [][20]byte{{}}}
	m := NewManager(tf, nil)
	m.webseedRetry = 10 * time.Millisecond
	seed := &flakySeed{failures: 1 << 30}
	m.webseeds = []webseed.Source{seed}
	m.SetLogWriter(io.Discard)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx, NewMemStorage(tf.Length), nil) }()
	time.Sleep(200 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Download did not return after cancel")
	}
	if seed.calls.Load() < 3 {
		t.Fatalf("source tried %d times in 200ms, want it retried", seed.calls.Load())
	}
}

func pipePeer(t *testing.T, id [20]byte) *peer.PeerConnection {
	t.Helper()
	client, server := net.Pipe()
	pc := peer.NewPeerConnection(client, id)
	t.Cleanup(func() { pc.Close(); server.Close() })
	return pc
}

func waitFor(t *testing.T, limit time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func oneByteTorrent() *torrent.TorrentFile {
	return &torrent.TorrentFile{Name: "x", Length: 4, PieceLength: 4, PieceHashes: [][20]byte{{}}}
}

// A peer that drops and reconnects with the same peer ID must be accepted.
func TestAddPeersAcceptsReconnectAfterClose(t *testing.T) {
	m := NewManager(oneByteTorrent(), nil)
	id := [20]byte{7}
	first := pipePeer(t, id)
	if m.AddPeers([]*peer.PeerConnection{first}) != 1 {
		t.Fatal("first add rejected")
	}
	first.Close()
	waitFor(t, time.Second, func() bool { return m.PeerCount() == 0 })
	if got := m.AddPeers([]*peer.PeerConnection{pipePeer(t, id)}); got != 1 {
		t.Fatalf("reconnect with same peer ID accepted %d, want 1", got)
	}
}

func TestPeersOmitsClosedConnections(t *testing.T) {
	m := NewManager(oneByteTorrent(), nil)
	a, b := pipePeer(t, [20]byte{1}), pipePeer(t, [20]byte{2})
	if m.AddPeers([]*peer.PeerConnection{a, b}) != 2 {
		t.Fatal("adds rejected")
	}
	a.Close()
	waitFor(t, time.Second, func() bool { return len(m.Peers()) == 1 })
}

// The cap holds in the manager itself, so inbound and outbound adds racing
// past their own checks still cannot exceed it.
func TestAddPeersCapsAtMaxPeers(t *testing.T) {
	m := NewManager(oneByteTorrent(), nil)
	for i := range MaxPeers {
		if m.AddPeers([]*peer.PeerConnection{pipePeer(t, [20]byte{1, byte(i)})}) != 1 {
			t.Fatalf("peer %d rejected below the cap", i)
		}
	}
	extra := pipePeer(t, [20]byte{2})
	if n := m.AddPeers([]*peer.PeerConnection{extra}); n != 0 || m.PeerCount() != MaxPeers {
		t.Fatalf("AddPeers over the cap = %d, PeerCount = %d; want 0, %d", n, m.PeerCount(), MaxPeers)
	}
	select {
	case <-extra.Done():
	default:
		t.Fatal("rejected peer left open")
	}
}

// Peers stream in while Download runs, so an empty peer list at start says
// nothing; Download must not overwrite the caller's status with a guess.
func TestDownloadKeepsCallerStatusWithNoPeersYet(t *testing.T) {
	m := NewManager(oneByteTorrent(), nil)
	m.SetLogWriter(io.Discard)
	m.SetStatus("Connecting to 3 peer(s)")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx, NewMemStorage(1), nil) }()
	m.AddPeers([]*peer.PeerConnection{pipePeer(t, [20]byte{7})}) // races the start, as the swarm does
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done
	if got := m.Status(); got != "Connecting to 3 peer(s)" {
		t.Fatalf("status = %q, want the caller's status kept", got)
	}
}

// Bytes uploaded to a peer still count after it disconnects and is pruned.
func TestUploadedBytesSurvivePeerDisconnect(t *testing.T) {
	m := NewManager(oneByteTorrent(), nil)
	client, server := net.Pipe()
	defer server.Close()
	pc := peer.NewInboundPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(1, 4, 4)
	pc.SetPieceDataHandler(func(peer.PieceWork) ([]byte, bool) { return []byte("data"), true })
	pc.Start(nil)
	m.AddPeers([]*peer.PeerConnection{pc})
	pc.SetChoking(false)
	if msg, err := peer.ReadMessage(server); err != nil || msg.ID != peer.MsgUnchoke {
		t.Fatalf("first message = %v, %v; want unchoke", msg, err)
	}
	if err := peer.WriteMessage(server, peer.BuildRequest(0, 0, 4)); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.ReadMessage(server); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool { return m.UploadedBytes() == 4 })
	pc.Close()
	waitFor(t, time.Second, func() bool { return m.PeerCount() == 0 })
	if got := m.UploadedBytes(); got != 4 {
		t.Fatalf("UploadedBytes after disconnect = %d, want 4", got)
	}
}

// A webseed must not quit while every missing piece is held by a peer: the
// peer may drop it, leaving the webseed as the only source.
func TestWebseedTakesPieceDroppedByPeer(t *testing.T) {
	tf, payload := twoBlockTorrent()
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	m.webseeds = []webseed.Source{&fakeWebSeed{pieces: map[uint32][]byte{0: payload}}}
	dir, done := startDownload(t, m)
	if _, ok := remote.nextRequest(2 * time.Second); !ok {
		t.Fatal("the peer did not claim the piece first")
	}
	pc.Close() // leaves without answering
	waitDownload(t, done, dir, tf, payload)
}

// A peer that leaves mid-piece must not strand the half-finished piece: the
// webseed has to be able to finish it.
func TestWebseedFinishesPieceAPeerLeftHalfDone(t *testing.T) {
	tf, payload := twoBlockTorrent()
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	m.webseeds = []webseed.Source{&fakeWebSeed{pieces: map[uint32][]byte{0: payload}}}
	dir, done := startDownload(t, m)
	work, ok := remote.nextRequest(2 * time.Second)
	if !ok {
		t.Fatal("the peer did not claim the piece first")
	}
	remote.serve(work, payload) // one of two blocks
	waitFor(t, time.Second, func() bool { return m.TransferredBytes() == blockSize })
	pc.Close()
	waitDownload(t, done, dir, tf, payload)
}

// A peer that holds requests and goes silent must not keep them from a
// waiting webseed: once it is snubbed, the webseed gets the blocks first.
func TestWebseedGetsBlocksFromSnubbedPeer(t *testing.T) {
	tf, payload := twoBlockTorrent()
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	m.requestTimeout = 100 * time.Millisecond
	m.webseeds = []webseed.Source{&fakeWebSeed{pieces: map[uint32][]byte{0: payload}}}
	dir, done := startDownload(t, m)
	if _, ok := remote.nextRequest(2 * time.Second); !ok {
		t.Fatal("the peer did not claim the piece first")
	}
	waitDownload(t, done, dir, tf, payload) // the peer never answers
}
