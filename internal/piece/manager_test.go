package piece

import (
	"context"
	"crypto/sha1"
	"errors"
	"net"
	"net/netip"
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
	dir := t.TempDir()
	statePath := StateFilePath(dir, tf.Name, tf.InfoHash)
	m.SetResumePath(statePath)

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

func TestBitfieldMessageFast(t *testing.T) {
	m := NewManager(&torrent.TorrentFile{Name: "f", Length: 3, PieceLength: 1, PieceHashes: make([][20]byte, 3)}, nil)
	if msg := m.BitfieldMessage(false); msg != nil {
		t.Fatalf("no pieces, no Fast: got %v, want nil", msg.ID)
	}
	check := func(want peer.MessageID) {
		t.Helper()
		if msg := m.BitfieldMessage(true); msg == nil || msg.ID != want {
			t.Fatalf("BitfieldMessage(true) = %v, want message %d", msg, want)
		}
	}
	check(peer.MsgHaveNone)
	m.SetCompleted([]bool{true, false, false})
	check(peer.MsgBitfield)
	m.SetCompleted([]bool{true, true, true})
	check(peer.MsgHaveAll)
}

// When two peers dial each other at once, both must keep the same TCP
// connection: the one opened by the lower peer ID.
func TestAddPeersSimultaneousOpenTieBreak(t *testing.T) {
	remote := peer.PeerID{5}
	for _, tc := range []struct {
		local        peer.PeerID
		keepOutbound bool
	}{{peer.PeerID{1}, true}, {peer.PeerID{9}, false}} {
		inConn, inRemote := net.Pipe()
		outConn, outRemote := net.Pipe()
		inbound := peer.NewInboundPeerConnection(inConn, remote)
		outbound := peer.NewPeerConnection(outConn, remote)
		m := NewManager(&torrent.TorrentFile{Name: "tie", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
		m.SetLocalID(tc.local)
		m.AddPeers([]*peer.PeerConnection{inbound})
		m.AddPeers([]*peer.PeerConnection{outbound})
		kept, dropped := inbound, outbound
		if tc.keepOutbound {
			kept, dropped = outbound, inbound
		}
		if !kept.Active() || dropped.Active() {
			t.Errorf("local %x: kept outbound=%v active=%v, other active=%v", tc.local[0], tc.keepOutbound, kept.Active(), dropped.Active())
		}
		inbound.Close()
		outbound.Close()
		inRemote.Close()
		outRemote.Close()
	}
}

// A second connection to a peer we have been talking to for a while is not
// a simultaneous open: the working connection stays.
func TestAddPeersKeepsEstablishedConnection(t *testing.T) {
	defer func(d time.Duration) { simultaneousOpenWindow = d }(simultaneousOpenWindow)
	simultaneousOpenWindow = 0 // every existing connection counts as established
	inConn, inRemote := net.Pipe()
	outConn, outRemote := net.Pipe()
	defer inRemote.Close()
	defer outRemote.Close()
	inbound := peer.NewInboundPeerConnection(inConn, peer.PeerID{5})
	outbound := peer.NewPeerConnection(outConn, peer.PeerID{5})
	defer inbound.Close()
	defer outbound.Close()
	m := NewManager(&torrent.TorrentFile{Name: "old", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
	m.SetLocalID(peer.PeerID{1}) // would prefer the outbound one in a race
	m.AddPeers([]*peer.PeerConnection{inbound})
	if m.AddPeers([]*peer.PeerConnection{outbound}) != 0 || !inbound.Active() || outbound.Active() {
		t.Fatalf("inbound active=%v outbound active=%v; want the old inbound kept", inbound.Active(), outbound.Active())
	}
}

// Replacing a connection at the peer cap must not close both.
func TestAddPeersReplacesAtCap(t *testing.T) {
	m := NewManager(&torrent.TorrentFile{Name: "cap", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
	m.SetLocalID(peer.PeerID{1})
	var all []*peer.PeerConnection
	for i := range MaxPeers {
		c, r := net.Pipe()
		defer r.Close()
		id := peer.PeerID{2, byte(i)}
		pc := peer.NewInboundPeerConnection(c, id)
		defer pc.Close()
		all = append(all, pc)
	}
	if n := m.AddPeers(all); n != MaxPeers {
		t.Fatalf("filled %d of %d", n, MaxPeers)
	}
	c, r := net.Pipe()
	defer r.Close()
	outbound := peer.NewPeerConnection(c, all[0].PeerID()) // we dialled the same peer at once
	defer outbound.Close()
	if m.AddPeers([]*peer.PeerConnection{outbound}) != 1 || !outbound.Active() {
		t.Fatal("the preferred connection was dropped at the cap; now neither is open")
	}
}

// A candidate that wins the tie-break but is then refused (here: banned
// IP) must not have closed the connection it would have replaced.
func TestAddPeersRefusedWinnerKeepsExisting(t *testing.T) {
	inConn, inRemote := net.Pipe()
	defer inRemote.Close()
	existing := peer.NewInboundPeerConnection(inConn, peer.PeerID{5})
	defer existing.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	r, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	candidate := peer.NewPeerConnection(c, peer.PeerID{5})
	defer candidate.Close()
	m := NewManager(&torrent.TorrentFile{Name: "ban", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
	m.SetLocalID(peer.PeerID{1}) // the outbound candidate would win
	m.AddPeers([]*peer.PeerConnection{existing})
	m.ban(netip.MustParseAddr("127.0.0.1"))
	if m.AddPeers([]*peer.PeerConnection{candidate}) != 0 || !existing.Active() {
		t.Fatalf("existing active=%v after a refused replacement", existing.Active())
	}
}

// An old connection that has gone silent (NAT dropped it without a FIN) is
// presumed dead: the peer's fresh connection replaces it.
func TestAddPeersReplacesSilentConnection(t *testing.T) {
	defer func(w, s time.Duration) { simultaneousOpenWindow, staleAfter = w, s }(simultaneousOpenWindow, staleAfter)
	simultaneousOpenWindow, staleAfter = 0, 0 // old, and silent past the limit
	oldConn, oldRemote := net.Pipe()
	newConn, newRemote := net.Pipe()
	defer oldRemote.Close()
	defer newRemote.Close()
	old := peer.NewPeerConnection(oldConn, peer.PeerID{5})
	fresh := peer.NewInboundPeerConnection(newConn, peer.PeerID{5})
	defer old.Close()
	defer fresh.Close()
	m := NewManager(&torrent.TorrentFile{Name: "stale", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
	m.AddPeers([]*peer.PeerConnection{old})
	time.Sleep(time.Millisecond)
	if m.AddPeers([]*peer.PeerConnection{fresh}) != 1 || old.Active() {
		t.Fatalf("fresh accepted=%v, old active=%v; want the silent one replaced", fresh.Active(), old.Active())
	}
}

// A silent connection is replaced even when the fresh one comes from the
// same ip:port (a NAT that keeps the port).
func TestAddPeersReplacesSilentConnectionSameEndpoint(t *testing.T) {
	defer func(s time.Duration) { staleAfter = s }(staleAfter)
	staleAfter = 0
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	dial := func() *peer.PeerConnection {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		r, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close() })
		pc := peer.NewPeerConnection(c, peer.PeerID{5})
		t.Cleanup(func() { pc.Close() })
		return pc
	}
	old, fresh := dial(), dial()
	if old.AddrPort() != fresh.AddrPort() {
		t.Fatal("test setup: endpoints differ")
	}
	m := NewManager(&torrent.TorrentFile{Name: "nat", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
	m.AddPeers([]*peer.PeerConnection{old})
	time.Sleep(time.Millisecond)
	if m.AddPeers([]*peer.PeerConnection{fresh}) != 1 || old.Active() {
		t.Fatalf("fresh active=%v old active=%v; want the silent one replaced", fresh.Active(), old.Active())
	}
}

// Peer IDs are self-declared: a silent connection is only replaced by one
// from the same IP, never by another host claiming the ID.
func TestAddPeersSilentConnectionNeedsSameIP(t *testing.T) {
	defer func(s time.Duration) { staleAfter = s }(staleAfter)
	staleAfter = 0
	dialTo := func(host string) *peer.PeerConnection {
		ln, err := net.Listen("tcp", host+":0")
		if err != nil {
			t.Skipf("no %s: %v", host, err)
		}
		t.Cleanup(func() { ln.Close() })
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		r, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close() })
		pc := peer.NewPeerConnection(c, peer.PeerID{5})
		t.Cleanup(func() { pc.Close() })
		return pc
	}
	old, impostor := dialTo("127.0.0.1"), dialTo("127.0.0.2")
	m := NewManager(&torrent.TorrentFile{Name: "ip", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
	m.AddPeers([]*peer.PeerConnection{old})
	time.Sleep(time.Millisecond)
	if m.AddPeers([]*peer.PeerConnection{impostor}) != 0 || !old.Active() {
		t.Fatalf("impostor accepted; old active=%v", old.Active())
	}
}

// The simultaneous-open tie-break never lets another host take over: peer
// IDs are self-declared, and both ends of a real simultaneous open share
// one IP.
func TestAddPeersTieBreakNeedsSameIP(t *testing.T) {
	conn := func(host string, inbound bool) *peer.PeerConnection {
		ln, err := net.Listen("tcp", host+":0")
		if err != nil {
			t.Skipf("no %s: %v", host, err)
		}
		t.Cleanup(func() { ln.Close() })
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		r, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close() })
		pc := peer.NewPeerConnection(c, peer.PeerID{5})
		if inbound {
			pc = peer.NewInboundPeerConnection(c, peer.PeerID{5})
		}
		t.Cleanup(func() { pc.Close() })
		return pc
	}
	outbound, impostor := conn("127.0.0.1", false), conn("127.0.0.2", true)
	m := NewManager(&torrent.TorrentFile{Name: "tie", Length: 1, PieceLength: 1, PieceHashes: make([][20]byte, 1)}, nil)
	m.SetLocalID(peer.PeerID{9}) // higher than the remote's: inbound would win
	m.AddPeers([]*peer.PeerConnection{outbound})
	if m.AddPeers([]*peer.PeerConnection{impostor}) != 0 || !outbound.Active() {
		t.Fatalf("an inbound from another IP won the tie-break; outbound active=%v", outbound.Active())
	}
}
