package piece

import (
	"context"
	"crypto/sha1"
	"encoding/binary"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
	"net"
	"net/netip"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// scriptedPeer is the remote side of a net.Pipe connection. Requests read
// from the client are delivered on requests, so a test can decide when and
// how to answer them.
type scriptedPeer struct {
	t        *testing.T
	conn     net.Conn
	requests chan peer.PieceWork
	cancels  chan peer.PieceWork
	control  chan peer.MessageID // every other message the client sends
}

func newScriptedPeer(t *testing.T, tf *torrent.TorrentFile) (*peer.PeerConnection, *scriptedPeer) {
	t.Helper()
	client, server := net.Pipe()
	return newScriptedPeerOn(t, tf, client, server)
}

// newTCPScriptedPeer is newScriptedPeer over loopback TCP, so the connection
// has a real address (127.0.0.1) for bans.
func newTCPScriptedPeer(t *testing.T, tf *torrent.TorrentFile) (*peer.PeerConnection, *scriptedPeer) {
	t.Helper()
	return newTCPScriptedPeerFrom(t, tf, "127.0.0.1")
}

// newTCPScriptedPeerFrom is newTCPScriptedPeer with the remote at ip, a
// loopback address, so tests can tell two peers apart by IP.
func newTCPScriptedPeerFrom(t *testing.T, tf *torrent.TorrentFile, ip string) (*peer.PeerConnection, *scriptedPeer) {
	t.Helper()
	ln, err := net.Listen("tcp", ip+":0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server := <-accepted
	if server == nil {
		t.Fatal("accept failed")
	}
	return newScriptedPeerOn(t, tf, client, server)
}

func newScriptedPeerOn(t *testing.T, tf *torrent.TorrentFile, client, server net.Conn) (*peer.PeerConnection, *scriptedPeer) {
	t.Helper()
	return newScriptedPeerExt(t, tf, client, server, peer.Reserved{})
}

// newFastScriptedPeer is newScriptedPeer with BEP 6 negotiated.
func newFastScriptedPeer(t *testing.T, tf *torrent.TorrentFile) (*peer.PeerConnection, *scriptedPeer) {
	t.Helper()
	client, server := net.Pipe()
	return newScriptedPeerExt(t, tf, client, server, peer.Reserved{7: 0x04})
}

func newScriptedPeerExt(t *testing.T, tf *torrent.TorrentFile, client, server net.Conn, reserved peer.Reserved) (*peer.PeerConnection, *scriptedPeer) {
	t.Helper()
	pc := peer.NewPeerConnection(client, [20]byte{9})
	pc.SetExtensions(reserved)
	pc.ConfigureTorrent(len(tf.PieceHashes), tf.PieceLength, tf.Length)
	pc.SetBitfield(make([]bool, len(tf.PieceHashes)))
	pc.Start(nil)
	sp := &scriptedPeer{
		t:        t,
		conn:     server,
		requests: make(chan peer.PieceWork, 64),
		cancels:  make(chan peer.PieceWork, 64),
		control:  make(chan peer.MessageID, 64),
	}
	go func() {
		for {
			msg, err := peer.ReadMessage(server)
			if err != nil {
				return
			}
			if msg == nil {
				continue
			}
			if msg.ID != peer.MsgRequest && msg.ID != peer.MsgCancel {
				sp.control <- msg.ID
				continue
			}
			work := peer.PieceWork{
				Index:  int(binary.BigEndian.Uint32(msg.Payload[0:4])),
				Begin:  int(binary.BigEndian.Uint32(msg.Payload[4:8])),
				Length: int(binary.BigEndian.Uint32(msg.Payload[8:12])),
			}
			if msg.ID == peer.MsgCancel {
				sp.cancels <- work
			} else {
				sp.requests <- work
			}
		}
	}()
	t.Cleanup(func() {
		pc.Close()
		server.Close()
	})
	return pc, sp
}

func (sp *scriptedPeer) send(msg *peer.Message) {
	sp.t.Helper()
	if err := peer.WriteMessage(sp.conn, msg); err != nil {
		sp.t.Fatalf("scripted peer write: %v", err)
	}
}

func (sp *scriptedPeer) nextRequest(timeout time.Duration) (peer.PieceWork, bool) {
	select {
	case work := <-sp.requests:
		return work, true
	case <-time.After(timeout):
		return peer.PieceWork{}, false
	}
}

func (sp *scriptedPeer) serve(work peer.PieceWork, payload []byte) {
	sp.t.Helper()
	off := work.Index*blockSize*2 + work.Begin // tests use two-block pieces
	sp.send(peer.BuildPiece(uint32(work.Index), uint32(work.Begin), payload[off:off+work.Length]))
}

// twoBlockTorrent returns a one-piece torrent whose piece spans two blocks.
func twoBlockTorrent() (*torrent.TorrentFile, []byte) {
	payload := patterned(2 * blockSize)
	return &torrent.TorrentFile{
		Name:        "choke.bin",
		Length:      int64(len(payload)),
		PieceLength: int64(len(payload)),
		PieceHashes: [][20]byte{sha1.Sum(payload)},
	}, payload
}

func startDownload(t *testing.T, m *Manager) (*MemStorage, <-chan error) {
	t.Helper()
	store := NewMemStorage(int64(m.totalLength))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() { done <- m.Run(ctx, store, nil); close(finished) }()
	t.Cleanup(func() { cancel(); <-finished }) // Run's last save ends before TempDir cleanup
	return store, done
}

func waitDownload(t *testing.T, done <-chan error, store *MemStorage, tf *torrent.TorrentFile, payload []byte) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("download did not complete")
	}
	got := make([]byte, tf.Length)
	if _, err := store.ReadAt(got, 0); err != nil || string(got) != string(payload) {
		t.Fatalf("downloaded payload mismatch (err=%v)", err)
	}
}

// Before the fix, the worker treated "still choked" as fatal and exited, so a
// peer that unchoked after the worker started never received a request.
func TestWorkerWaitsForLateUnchoke(t *testing.T) {
	tf, payload := twoBlockTorrent()
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})

	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)

	time.Sleep(300 * time.Millisecond)
	if _, ok := remote.nextRequest(0); ok {
		t.Fatal("request sent while choked")
	}
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	for range 2 {
		work, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("no request after a late unchoke")
		}
		remote.serve(work, payload)
	}
	waitDownload(t, done, store, tf, payload)
}

// BEP 3: a choke discards outstanding requests. Before the fix the worker
// waited forever for them and the piece stayed in progress.
func TestWorkerRerequestsAfterChokeMidPiece(t *testing.T) {
	tf, payload := twoBlockTorrent()
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})

	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)

	first, ok := remote.nextRequest(2 * time.Second)
	if !ok {
		t.Fatal("no initial request")
	}
	if _, ok := remote.nextRequest(2 * time.Second); !ok {
		t.Fatal("second block was not pipelined")
	}
	remote.serve(first, payload)
	remote.send(&peer.Message{ID: peer.MsgChoke}) // drops the second request
	time.Sleep(100 * time.Millisecond)
	remote.send(&peer.Message{ID: peer.MsgUnchoke})

	served := 0
	for served < 2 {
		work, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			break
		}
		remote.serve(work, payload)
		served++
	}
	if served == 0 {
		t.Fatal("blocks were not re-requested after unchoke")
	}
	waitDownload(t, done, store, tf, payload)
}

// A peer that unchokes but never answers must not hold the piece forever.
func TestWorkerReleasesPieceFromSnubbingPeer(t *testing.T) {
	tf, _ := twoBlockTorrent()
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})

	m := NewManager(tf, []*peer.PeerConnection{pc})
	m.requestTimeout = 200 * time.Millisecond
	startDownload(t, m)

	if _, ok := remote.nextRequest(2 * time.Second); !ok {
		t.Fatal("no request sent")
	}
	select {
	case <-remote.cancels:
	case <-time.After(2 * time.Second):
		t.Fatal("snubbed requests were not cancelled")
	}
	// The worker keeps going and asks again rather than exiting.
	deadline := time.After(2 * time.Second)
	for {
		select {
		case <-remote.requests:
			return
		case <-remote.cancels:
		case <-deadline:
			t.Fatal("worker did not retry after snub timeout")
		}
	}
}

// BEP 3: interested means the remote has a piece we lack.
func TestWorkerSendsInterestedOnlyWhenPeerHasNeededPiece(t *testing.T) {
	tf := &torrent.TorrentFile{
		Name: "interest.bin", Length: 8, PieceLength: 4,
		PieceHashes: [][20]byte{sha1.Sum([]byte("aaaa")), sha1.Sum([]byte("bbbb"))},
	}
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}}) // has piece 0 only

	m := NewManager(tf, []*peer.PeerConnection{pc})
	m.SetCompleted([]bool{true, false})
	startDownload(t, m)

	// Our catch-up Have for piece 0 is fine; Interested is not.
	quiet := time.After(300 * time.Millisecond)
	for waiting := true; waiting; {
		select {
		case id := <-remote.control:
			if id == peer.MsgInterested {
				t.Fatal("sent Interested to a peer with nothing we need")
			}
		case <-quiet:
			waiting = false
		}
	}

	remote.send(peer.BuildHave(1))
	deadline := time.After(2 * time.Second)
	for {
		select {
		case id := <-remote.control:
			if id == peer.MsgInterested {
				return
			}
		case <-deadline:
			t.Fatal("no Interested after the peer announced a needed piece")
		}
	}
}

// A choke immediately followed by an unchoke still discards every request
// sent before it. The worker must notice even though the peer is unchoked by
// the time it wakes, instead of waiting out the snub timeout.
func TestWorkerRerequestsAfterQuickChokeUnchoke(t *testing.T) {
	tf, payload := twoBlockTorrent()
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})

	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)

	for range 2 {
		if _, ok := remote.nextRequest(2 * time.Second); !ok {
			t.Fatal("initial requests not sent")
		}
	}
	remote.send(&peer.Message{ID: peer.MsgChoke})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})

	for served := 0; served < 2; served++ {
		work, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("requests were not re-sent after a quick choke/unchoke")
		}
		remote.serve(work, payload)
	}
	waitDownload(t, done, store, tf, payload)
}

// Pieces completed after a connection's bitfield was captured, but before it
// joined the manager, must still be announced to it.
func TestNewPeerIsToldAboutPiecesMissingFromItsBitfield(t *testing.T) {
	tf := &torrent.TorrentFile{
		Name: "late.bin", Length: 8, PieceLength: 4,
		PieceHashes: [][20]byte{sha1.Sum([]byte("aaaa")), sha1.Sum([]byte("bbbb"))},
	}
	pc, remote := newScriptedPeer(t, tf) // started with no bitfield

	m := NewManager(tf, []*peer.PeerConnection{pc})
	m.SetCompleted([]bool{true, false}) // completed after the snapshot
	startDownload(t, m)

	deadline := time.After(2 * time.Second)
	for {
		select {
		case id := <-remote.control:
			if id == peer.MsgHave {
				return
			}
		case <-deadline:
			t.Fatal("peer was never told about piece 0")
		}
	}
}

// A choked peer loses our interest when another peer completes the only
// piece we needed from it.
func TestChokedPeerLosesInterestWhenPieceCompletedElsewhere(t *testing.T) {
	tf, payload := twoBlockTorrent()
	pcA, a := newScriptedPeer(t, tf)
	a.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}}) // stays choking
	pcB, b := newScriptedPeer(t, tf)
	b.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	b.send(&peer.Message{ID: peer.MsgUnchoke})

	m := NewManager(tf, []*peer.PeerConnection{pcA, pcB})
	store, done := startDownload(t, m)
	a.waitControl(peer.MsgInterested)
	for range 2 {
		work, ok := b.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("b was not asked for the piece")
		}
		b.serve(work, payload)
	}
	waitDownload(t, done, store, tf, payload)
	a.waitControl(peer.MsgNotInterested)
}

func (sp *scriptedPeer) waitControl(want peer.MessageID) {
	sp.t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case id := <-sp.control:
			if id == want {
				return
			}
		case <-deadline:
			sp.t.Fatalf("message %d not sent", want)
		}
	}
}

// twoPeerEndgame starts a download of the two-block piece from a and b, both
// unchoked. a is attached first and gets both blocks; b then gets duplicates
// of both because every block is already requested.
func twoPeerEndgame(t *testing.T) (m *Manager, a, b *scriptedPeer, payload []byte, store *MemStorage, done <-chan error) {
	t.Helper()
	tf, payload := twoBlockTorrent()
	pcA, a := newScriptedPeer(t, tf)
	pcB, b := newScriptedPeer(t, tf)
	for _, sp := range []*scriptedPeer{a, b} {
		sp.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
		sp.send(&peer.Message{ID: peer.MsgUnchoke})
	}
	m = NewManager(tf, []*peer.PeerConnection{pcA, pcB})
	store, done = startDownload(t, m)
	for _, sp := range []*scriptedPeer{a, b} {
		for range 2 {
			if _, ok := sp.nextRequest(2 * time.Second); !ok {
				t.Fatal("both peers should be asked for both blocks in endgame")
			}
		}
	}
	return m, a, b, payload, store, done
}

func TestEndgameCancelsDuplicate(t *testing.T) {
	_, a, b, payload, _, _ := twoPeerEndgame(t)
	b.serve(peer.PieceWork{Index: 0, Begin: 0, Length: blockSize}, payload)
	select {
	case work := <-a.cancels:
		if work.Begin != 0 {
			t.Fatalf("cancelled %+v, want block 0", work)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("duplicate request on a was not cancelled")
	}
}

func TestLateCancelledBlockIgnored(t *testing.T) {
	m, a, b, payload, store, done := twoPeerEndgame(t)
	first := peer.PieceWork{Index: 0, Begin: 0, Length: blockSize}
	b.serve(first, payload)
	<-a.cancels
	a.serve(first, payload) // arrives after our Cancel
	b.serve(peer.PieceWork{Index: 0, Begin: blockSize, Length: blockSize}, payload)
	tf, _ := twoBlockTorrent()
	waitDownload(t, done, store, tf, payload)
	if got := m.TransferredBytes(); got != 2*blockSize {
		t.Fatalf("TransferredBytes = %d, want %d: the late copy was counted", got, 2*blockSize)
	}
}

func TestEndgameRecoversWhenPeerChokes(t *testing.T) {
	tf, payload := twoBlockTorrent()
	pcA, a := newScriptedPeer(t, tf)
	pcB, b := newScriptedPeer(t, tf)
	a.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	a.send(&peer.Message{ID: peer.MsgUnchoke})
	b.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}}) // choking for now

	m := NewManager(tf, []*peer.PeerConnection{pcA, pcB})
	store, done := startDownload(t, m)
	for range 2 {
		if _, ok := a.nextRequest(2 * time.Second); !ok {
			t.Fatal("a was not asked for both blocks")
		}
	}
	a.send(&peer.Message{ID: peer.MsgChoke}) // discards both requests
	b.send(&peer.Message{ID: peer.MsgUnchoke})
	for range 2 {
		work, ok := b.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("blocks a dropped were not re-requested from b")
		}
		b.serve(work, payload)
	}
	waitDownload(t, done, store, tf, payload)
}

// oneBlockPieces returns a torrent of n pieces of one block each.
func oneBlockPieces(n int) (*torrent.TorrentFile, []byte) {
	payload := patterned(n * blockSize)
	hashes := make([][20]byte, n)
	for i := range hashes {
		hashes[i] = sha1.Sum(payload[i*blockSize : (i+1)*blockSize])
	}
	return &torrent.TorrentFile{Name: "span.bin", Length: int64(len(payload)), PieceLength: blockSize, PieceHashes: hashes}, payload
}

func serveFlat(sp *scriptedPeer, work peer.PieceWork, payload []byte) {
	off := work.Index*blockSize + work.Begin
	sp.send(peer.BuildPiece(uint32(work.Index), uint32(work.Begin), payload[off:off+work.Length]))
}

// The old worker asked for one piece at a time, so a peer with small pieces
// sat idle between them.
func TestRequestsSpanPieces(t *testing.T) {
	tf, payload := oneBlockPieces(4)
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0xf0}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})

	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)
	var works []peer.PieceWork
	for range 4 {
		work, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			t.Fatalf("only %d requests in flight before any reply, want 4", len(works))
		}
		works = append(works, work)
	}
	for _, work := range works {
		serveFlat(remote, work, payload)
	}
	waitDownload(t, done, store, tf, payload)
}

func TestUnexpectedPieceDoesNotKillPeer(t *testing.T) {
	tf, payload := twoBlockTorrent()
	pc, remote := newScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})

	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)
	remote.waitControl(peer.MsgInterested)
	remote.send(peer.BuildPiece(0, 0, payload[:blockSize])) // never requested
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	for range 2 {
		work, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("peer was dropped after an unrequested block")
		}
		remote.serve(work, payload)
	}
	waitDownload(t, done, store, tf, payload)
	if got := m.TransferredBytes(); got != 2*blockSize {
		t.Fatalf("TransferredBytes = %d, want %d", got, 2*blockSize)
	}
}

// chokeStates drains each peer's control messages for d and reports which
// ones were last told Unchoke, and how many Unchokes each received.
func chokeStates(peers []*scriptedPeer, d time.Duration) (unchoked []bool, unchokes []int) {
	unchoked, unchokes = make([]bool, len(peers)), make([]int, len(peers))
	deadline := time.After(d)
	for {
		for i, sp := range peers {
			select {
			case id := <-sp.control:
				switch id {
				case peer.MsgUnchoke:
					unchoked[i] = true
					unchokes[i]++
				case peer.MsgChoke:
					unchoked[i] = false
				}
			default:
			}
		}
		select {
		case <-deadline:
			return unchoked, unchokes
		case <-time.After(time.Millisecond):
		}
	}
}

func interestedPeers(t *testing.T, n int) ([]*peer.PeerConnection, []*scriptedPeer) {
	t.Helper()
	tf, _ := twoBlockTorrent()
	var pcs []*peer.PeerConnection
	var sps []*scriptedPeer
	for range n {
		pc, sp := newScriptedPeer(t, tf)
		sp.send(&peer.Message{ID: peer.MsgInterested})
		pcs = append(pcs, pc)
		sps = append(sps, sp)
	}
	return pcs, sps
}

// An interested peer takes a free upload slot at once instead of waiting
// up to 10 s for the next round, but slots stay capped at 3 + 1 optimistic.
func TestInterestedPeerFillsFreeSlotBeforeTick(t *testing.T) {
	tf, _ := twoBlockTorrent()
	pcs, sps := interestedPeers(t, 5)
	m := NewManager(tf, pcs)
	m.chokeEvery = time.Hour
	startDownload(t, m)
	unchoked, _ := chokeStates(sps, 300*time.Millisecond)
	n := 0
	for _, u := range unchoked {
		if u {
			n++
		}
	}
	if n != regularUnchokes+1 {
		t.Fatalf("%d peers unchoked before any round, want %d", n, regularUnchokes+1)
	}
}

func TestChokeTickUnchokesFourOfFive(t *testing.T) {
	tf, _ := twoBlockTorrent()
	pcs, sps := interestedPeers(t, 5)
	m := NewManager(tf, pcs)
	m.chokeEvery = 20 * time.Millisecond
	startDownload(t, m)
	unchoked, _ := chokeStates(sps, 300*time.Millisecond)
	n := 0
	for _, u := range unchoked {
		if u {
			n++
		}
	}
	if n != 4 {
		t.Fatalf("%d peers unchoked, want 4 (3 regular + 1 optimistic)", n)
	}
}

func TestChokeSentOnlyOnChange(t *testing.T) {
	tf, _ := twoBlockTorrent()
	pcs, sps := interestedPeers(t, 1)
	m := NewManager(tf, pcs)
	m.chokeEvery = 20 * time.Millisecond
	startDownload(t, m)
	unchoked, n := chokeStates(sps, 300*time.Millisecond)
	if !unchoked[0] || n[0] != 1 {
		t.Fatalf("unchoked=%v after %d Unchokes, want one Unchoke across ~15 rounds", unchoked[0], n[0])
	}
}

var loopback = netip.MustParseAddr("127.0.0.1")

// bannedIPs records what the manager reports through its ban hook.
func bannedIPs(m *Manager) <-chan netip.Addr {
	ch := make(chan netip.Addr, 8)
	m.SetBanHook(func(ip netip.Addr) { ch <- ip })
	return ch
}

// serveGarbage answers the next n requests with wrong bytes.
func serveGarbage(sp *scriptedPeer, n int) {
	for range n {
		work, ok := sp.nextRequest(2 * time.Second)
		if !ok {
			sp.t.Fatal("no request to answer with garbage")
		}
		sp.send(peer.BuildPiece(uint32(work.Index), uint32(work.Begin), make([]byte, work.Length)))
	}
}

func TestPeerBannedAfterThreeBadPieces(t *testing.T) {
	tf, _ := oneBlockPieces(1)
	pc, remote := newTCPScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	bans := bannedIPs(m)
	startDownload(t, m)

	serveGarbage(remote, 3) // the same piece fails three times
	select {
	case ip := <-bans:
		if ip != loopback {
			t.Fatalf("banned %v, want %v", ip, loopback)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("peer not banned after three bad pieces")
	}
	select {
	case <-pc.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("banned peer still connected")
	}
	again, _ := newTCPScriptedPeer(t, tf)
	if n := m.AddPeers([]*peer.PeerConnection{again}); n != 0 {
		t.Fatal("a new connection from the banned address was accepted")
	}
}

// A peer that sends a bad piece and leaves still gets the failure, so
// reconnecting does not reset its count.
func TestBanCountsContributorAfterDisconnect(t *testing.T) {
	tf, _ := oneBlockPieces(1)
	m := NewManager(tf, nil)
	bans := bannedIPs(m)
	startDownload(t, m)
	waitFor(t, time.Second, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.downloading })
	for range 3 {
		pc, remote := newTCPScriptedPeer(t, tf)
		remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
		remote.send(&peer.Message{ID: peer.MsgUnchoke})
		if m.AddPeers([]*peer.PeerConnection{pc}) != 1 {
			t.Fatal("connection rejected before the ban")
		}
		serveGarbage(remote, 1)
		remote.conn.Close() // leaves, maybe before the hash check
		<-pc.Done()
	}
	select {
	case <-bans:
	case <-time.After(2 * time.Second):
		t.Fatal("contributor that disconnected was never banned")
	}
}

// A connection admitted just as its IP is banned must not be attached.
func TestBannedPeerNotAttached(t *testing.T) {
	tf, _ := oneBlockPieces(1)
	m := NewManager(tf, nil)
	startDownload(t, m)
	waitFor(t, time.Second, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.admit != nil })
	pc, _ := newTCPScriptedPeer(t, tf)
	m.ban(loopback) // after AddPeers' check, before the loop sees it
	m.mu.Lock()
	admit := m.admit
	m.mu.Unlock()
	admit <- pc
	select {
	case <-pc.Done():
	case <-time.After(time.Second):
		t.Fatal("banned connection was attached and kept open")
	}
}

// An attacker that spoils a block of every piece it shares with an honest
// peer must be the only one banned (#27 smart ban), and must not stall the
// download: after a shared failure a piece goes to one source at a time, so
// either the honest peer completes it (and the attacker is judged) or the
// attacker fails it alone.
func TestSmartBanBlamesOnlyTheBadBlockSender(t *testing.T) {
	payload := patterned(banAfterFailures * 2 * blockSize)
	hashes := make([][20]byte, banAfterFailures)
	for i := range hashes {
		hashes[i] = sha1.Sum(payload[i*2*blockSize : (i+1)*2*blockSize])
	}
	tf := &torrent.TorrentFile{Name: "ban.bin", Length: int64(len(payload)), PieceLength: 2 * blockSize, PieceHashes: hashes}
	pcA, honest := newTCPScriptedPeerFrom(t, tf, "127.0.0.1")
	pcB, attacker := newTCPScriptedPeerFrom(t, tf, "127.0.0.2")
	for _, sp := range []*scriptedPeer{honest, attacker} {
		sp.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0xE0}})
		sp.send(&peer.Message{ID: peer.MsgUnchoke})
	}
	m := NewManager(tf, []*peer.PeerConnection{pcA, pcB})
	m.requestTimeout = 100 * time.Millisecond
	bans := bannedIPs(m)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	t.Cleanup(func() { close(stop); wg.Wait() })
	respond := func(sp *scriptedPeer, answer func(peer.PieceWork) (data []byte, delay time.Duration, ok bool)) {
		var mu sync.Mutex
		write := func(w peer.PieceWork, data []byte) {
			mu.Lock()
			defer mu.Unlock()
			_ = peer.WriteMessage(sp.conn, peer.BuildPiece(uint32(w.Index), uint32(w.Begin), data)) // conn may be closed
		}
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				case w := <-sp.requests:
					if data, delay, ok := answer(w); ok {
						wg.Go(func() {
							select {
							case <-time.After(delay):
								write(w, data)
							case <-stop:
							}
						})
					}
				}
			}
		})
	}
	respond(honest, func(w peer.PieceWork) ([]byte, time.Duration, bool) {
		delay := time.Duration(0)
		if w.Begin == 0 {
			delay = 30 * time.Millisecond // loses block 0 to the attacker when both are asked
		}
		off := w.Index*2*blockSize + w.Begin
		return payload[off : off+w.Length], delay, true
	})
	respond(attacker, func(w peer.PieceWork) ([]byte, time.Duration, bool) {
		return make([]byte, w.Length), 0, w.Begin == 0 // spoils block 0, ignores block 1
	})
	store, done := startDownload(t, m)
	waitDownload(t, done, store, tf, payload)
	select {
	case ip := <-bans:
		if ip != netip.MustParseAddr("127.0.0.2") {
			t.Fatalf("banned %v, want only the attacker 127.0.0.2", ip)
		}
	case <-time.After(time.Second):
		t.Fatal("attacker not banned")
	}
	select {
	case ip := <-bans:
		t.Fatalf("also banned %v", ip)
	case <-time.After(100 * time.Millisecond):
	}
}

// A disk slower than the network must not let finished pieces pile up in
// memory: while maxStoring pieces wait to be written, no new blocks are
// requested, and requests resume as writes finish. Nothing reads l.stored
// here, so every finished piece stays waiting, like a stalled disk.
func TestSlowDiskPausesRequests(t *testing.T) {
	tf, payload := oneBlockPieces(40)
	pc, sp := newScriptedPeer(t, tf)
	sp.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0xff, 0xff, 0xff, 0xff, 0xff}})
	sp.send(&peer.Message{ID: peer.MsgUnchoke})
	waitFor(t, time.Second, func() bool { return !pc.PeerChoking() })
	m := NewManager(tf, nil)
	l := newLoop(m, NewMemStorage(tf.Length))
	t.Cleanup(func() { close(l.stop); l.storing.Wait() })
	l.attach(pc)
	serve := func() int { // answers every request until none come
		n := 0
		for {
			w, ok := sp.nextRequest(100 * time.Millisecond)
			if !ok {
				return n
			}
			off := w.Index * blockSize
			l.handle(peer.Event{Peer: pc, Msg: peer.BuildPiece(uint32(w.Index), uint32(w.Begin), payload[off:off+w.Length])})
			n++
		}
	}
	// Each piece finished before storage fills frees a request slot.
	if limit := initialQueue + maxStoring - 1; serve() > limit {
		t.Fatalf("more than %d blocks requested while the disk is stalled", limit)
	}
	for l.inStore >= maxStoring { // writes land until storage has room
		if n := serve(); n != 0 {
			t.Fatalf("%d blocks requested while storage is still full", n)
		}
		if err := l.finish(<-l.stored); err != nil {
			t.Fatal(err)
		}
	}
	if n := serve(); n == 0 {
		t.Fatal("requests did not resume once storage had room")
	}
}

// Webseeds obey the same pause: a fast mirror must not pile pieces up in
// memory behind a slow disk. A waiting claim is served once a write lands.
func TestSlowDiskPausesWebseedClaims(t *testing.T) {
	tf, _ := oneBlockPieces(maxStoring + 2)
	m := NewManager(tf, nil)
	l := newLoop(m, NewMemStorage(tf.Length))
	t.Cleanup(func() { close(l.stop); l.storing.Wait() })
	l.inStore = maxStoring // storage is full
	reply := make(chan int, 1)
	l.pending = append(l.pending, wsClaim{key: -1, reply: reply})
	l.serveClaims()
	select {
	case i := <-reply:
		t.Fatalf("webseed given piece %d while storage is full", i)
	default:
	}
	l.inStore = maxStoring - 1
	l.refill() // what finish does when a write lands
	select {
	case <-reply:
	default:
		t.Fatal("waiting webseed not served once storage had room")
	}
}

// gateStorage blocks every WriteAt until release closes, and records the
// most writes it ever saw at once.
type gateStorage struct {
	*MemStorage
	release         chan struct{}
	mu              sync.Mutex
	active, maxSeen int
}

func (g *gateStorage) WriteAt(p []byte, off int64) (int, error) {
	g.mu.Lock()
	g.active++
	g.maxSeen = max(g.maxSeen, g.active)
	g.mu.Unlock()
	<-g.release
	g.mu.Lock()
	g.active--
	g.mu.Unlock()
	return g.MemStorage.WriteAt(p, off)
}

// #33: hashing and writing run on at most GOMAXPROCS goroutines at once, so
// a burst of finished pieces cannot start maxStoring SHA-1s and writes.
func TestHashersBoundedByGOMAXPROCS(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(2))
	tf, payload := oneBlockPieces(maxStoring + 2)
	pc, sp := newScriptedPeer(t, tf)
	sp.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0xff, 0xc0}})
	sp.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	g := &gateStorage{MemStorage: NewMemStorage(tf.Length), release: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx, g, nil) }()
	defer func() { cancel(); close(g.release); <-done }()

	for range maxStoring { // fill storage while every write is held
		w, ok := sp.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("no request")
		}
		off := w.Index * blockSize
		sp.send(peer.BuildPiece(uint32(w.Index), uint32(w.Begin), payload[off:off+w.Length]))
	}
	time.Sleep(200 * time.Millisecond) // let every hasher reach WriteAt
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.maxSeen > 2 {
		t.Fatalf("%d writes ran at once, want at most GOMAXPROCS=2", g.maxSeen)
	}
	if g.maxSeen == 0 {
		t.Fatal("no write started")
	}
}

// A peer with nothing we need leaves the download allowance full. The
// limit timer must then stay off: firing at once would refill the same
// peer forever and spin the loop.
func TestLimitWakeIdlesWithFullAllowance(t *testing.T) {
	tf := &torrent.TorrentFile{Length: blockSize, PieceLength: blockSize, PieceHashes: make([][20]byte, 1)}
	m := NewManager(tf, nil)
	full := ratelimit.New(1e9)
	time.Sleep(time.Millisecond) // the allowance refills past one block
	m.SetLimits(full, nil)
	l := newLoop(m, NewMemStorage(tf.Length))
	l.throttled = true
	l.armLimitWake()
	select {
	case <-l.limitWake.C:
		t.Fatal("limit timer fired with a full allowance")
	case <-time.After(50 * time.Millisecond):
	}
	m.SetLimits(ratelimit.New(1e6), nil) // empty: a block is 16 ms away
	l.throttled = true
	l.armLimitWake()
	select {
	case <-l.limitWake.C:
	case <-time.After(time.Second):
		t.Fatal("limit timer never fired while short of allowance")
	}
}
