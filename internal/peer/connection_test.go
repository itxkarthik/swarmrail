package peer

import (
	"encoding/binary"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewPeerConnection(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	if pc == nil {
		t.Fatal("NewPeerConnection returned nil")
	}
	if pc.PeerChoking() != true {
		t.Fatal("expected PeerConnection to start choked")
	}
	if pc.peerID != peerID {
		t.Fatalf("peerID mismatch")
	}
}

func TestPeerConnection_StartClose(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	pc.Start(nil)

	// Give goroutines time to start
	time.Sleep(50 * time.Millisecond)

	// Close should not panic (idempotent via sync.Once)
	pc.Close()
	pc.Close() // second call must be safe
}

func TestPeerConnection_StartBeforeClose(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	pc.Start(nil)
	defer pc.Close()

	// Connection should be alive
	if pc.conn == nil {
		t.Fatal("connection is nil")
	}
}

func TestPeerConnection_ReaderReceivesMessage(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	pc.ConfigureTorrent(50, 16384, 50*16384)
	pc.SetBitfield(make([]bool, 50))
	pc.Start(nil)
	defer pc.Close()

	// Send a Have message through conn2 (the mock peer side)
	msg := &Message{ID: MsgHave, Payload: []byte{0, 0, 0, 42}}
	if err := WriteMessage(conn2, msg); err != nil {
		t.Fatalf("WriteMessage error: %v", err)
	}

	// Have is folded into connection state, not forwarded to Incoming.
	select {
	case <-pc.StateChanged():
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for state change after Have")
	}
	if !pc.Bitfield()[42] {
		t.Fatal("Have did not mark piece 42 as available")
	}
}

func TestPeerConnection_ReaderHandlesChoke(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	pc.Start(nil)
	defer pc.Close()

	if !pc.PeerChoking() {
		t.Fatal("expected to start choked")
	}

	// Send Unchoke
	if err := WriteMessage(conn2, &Message{ID: MsgUnchoke}); err != nil {
		t.Fatalf("WriteMessage error: %v", err)
	}

	// Give the reader time to process and update state
	time.Sleep(100 * time.Millisecond)

	if pc.PeerChoking() {
		t.Fatal("expected to be unchoked after receiving unchoke message")
	}

	// Send Choke
	if err := WriteMessage(conn2, &Message{ID: MsgChoke}); err != nil {
		t.Fatalf("WriteMessage error: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	if !pc.PeerChoking() {
		t.Fatal("expected to be choked after receiving choke message")
	}
}

func TestPeerConnection_ReaderHandlesUnchoke(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	pc.Start(nil)
	defer pc.Close()

	if !pc.PeerChoking() {
		t.Fatal("expected to start choked")
	}

	// Send Unchoke
	if err := WriteMessage(conn2, &Message{ID: MsgUnchoke}); err != nil {
		t.Fatalf("WriteMessage error: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	if pc.PeerChoking() {
		t.Fatal("expected to be unchoked")
	}

	// The unchoke is signalled as a state change.
	select {
	case <-pc.StateChanged():
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for unchoke state change")
	}
}

func TestPeerConnection_ReaderKeepalive(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	pc.ConfigureTorrent(2, 16384, 2*16384)
	pc.Start(nil)
	defer pc.Close()

	// Send keep-alive (length=0)
	keepalive := []byte{0, 0, 0, 0}
	if _, err := conn2.Write(keepalive); err != nil {
		t.Fatalf("Write error: %v", err)
	}

	// Keep-alive should be silently consumed — NOT delivered on Incoming
	// Send a real message after it to verify the reader is still alive
	time.Sleep(50 * time.Millisecond)
	if err := WriteMessage(conn2, &Message{ID: MsgHave, Payload: []byte{0, 0, 0, 1}}); err != nil {
		t.Fatalf("WriteMessage error: %v", err)
	}

	select {
	case <-pc.StateChanged():
	case <-time.After(2 * time.Second):
		t.Fatal("timeout — reader likely stalled after keep-alive")
	}
}

func TestPeerConnection_SetAndGetBitfield(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	pc.Start(nil)
	defer pc.Close()

	bitfield := []bool{true, false, true, true, false}
	pc.SetBitfield(bitfield)

	got := pc.Bitfield()
	if len(got) != len(bitfield) {
		t.Fatalf("bitfield length: got %d, want %d", len(got), len(bitfield))
	}
	for i := range bitfield {
		if got[i] != bitfield[i] {
			t.Fatalf("bitfield[%d]: got %v, want %v", i, got[i], bitfield[i])
		}
	}
}

func TestPeerConnection_CloseTwice(t *testing.T) {
	conn1, conn2 := net.Pipe()
	defer conn1.Close()
	defer conn2.Close()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	pc.Start(nil)

	// Close twice — must not panic
	pc.Close()
	pc.Close()
}

func TestPeerConnection_ReaderStopsOnClose(t *testing.T) {
	conn1, conn2 := net.Pipe()

	var peerID [20]byte
	copy(peerID[:], []byte("testpeerid12345678"))

	pc := NewPeerConnection(conn1, peerID)
	pc.Start(nil)

	// Close the connection — reader should notice and exit
	conn2.Close()

	// Give reader time to detect the closed connection
	time.Sleep(200 * time.Millisecond)

	// Close should still be safe
	pc.Close()
}

func TestPeerConnectionCountsSuccessfullyUploadedPayload(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	pc := NewInboundPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(1, 4, 4)
	pc.SetPieceDataHandler(func(PieceWork) ([]byte, bool) { return []byte("data"), true })
	pc.Start(nil)
	pc.SetChoking(false)
	if msg, err := ReadMessage(server); err != nil || msg.ID != MsgUnchoke {
		t.Fatalf("first message = %v, %v; want unchoke", msg, err)
	}
	if err := WriteMessage(server, BuildRequest(0, 0, 4)); err != nil {
		t.Fatal(err)
	}
	msg, err := ReadMessage(server)
	if err != nil {
		t.Fatal(err)
	}
	if msg.ID != MsgPiece || string(msg.Payload[8:]) != "data" {
		t.Fatalf("response = %+v", msg)
	}
	deadline := time.Now().Add(time.Second)
	for pc.UploadedBytes() != 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := pc.UploadedBytes(); got != 4 {
		t.Fatalf("UploadedBytes() = %d, want 4", got)
	}
	pc.Close()
}

func TestPeerConnectionTracksLateBitfieldAndSignalsAvailability(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	pc := NewInboundPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(2, 4, 8)
	pc.SetBitfield(make([]bool, 2))
	pc.Start(nil)
	if err := WriteMessage(server, &Message{ID: MsgBitfield, Payload: []byte{0b10000000}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-pc.StateChanged():
	case <-time.After(time.Second):
		t.Fatal("late bitfield did not signal availability")
	}
	if bits := pc.Bitfield(); len(bits) != 2 || !bits[0] || bits[1] {
		t.Fatalf("bitfield = %v, want [true false]", bits)
	}
	pc.Close()
}

// An idle worker never reads Incoming. Before the fix, the reader forwarded
// every Have to Incoming, blocked once its 100-slot buffer filled, and then
// stopped reading upload requests too.
func TestReaderKeepsServingRequestsAfterManyHaves(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	const pieces = 300
	pc := NewInboundPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(pieces, 4, pieces*4)
	pc.SetBitfield(make([]bool, pieces))
	pc.SetPieceDataHandler(func(PieceWork) ([]byte, bool) { return []byte("data"), true })
	pc.Start(nil)
	defer pc.Close()
	pc.SetChoking(false)
	if msg, err := ReadMessage(server); err != nil || msg.ID != MsgUnchoke {
		t.Fatalf("first message = %v, %v; want unchoke", msg, err)
	}

	go func() {
		for i := range uint32(200) {
			if err := WriteMessage(server, BuildHave(i)); err != nil {
				return
			}
		}
		_ = WriteMessage(server, BuildRequest(0, 0, 4))
	}()

	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	msg, err := ReadMessage(server)
	if err != nil {
		t.Fatalf("no reply to request after 200 Have messages: %v", err)
	}
	if msg.ID != MsgPiece {
		t.Fatalf("reply ID = %d, want piece", msg.ID)
	}
	if got := pc.Bitfield(); !got[0] || !got[199] || got[200] {
		t.Fatal("Have messages were not applied to the bitfield")
	}
}

func TestStartWritesFirstMessageBeforeQueuedMessages(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(8, 4, 32)
	defer pc.Close()

	// Queue a message before Start, the way a caller racing with the
	// connection setup might.
	pc.SetInterested(true)
	pc.Start(&Message{ID: MsgBitfield, Payload: []byte{0x80}})

	_ = server.SetReadDeadline(time.Now().Add(time.Second))
	first, err := ReadMessage(server)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != MsgBitfield {
		t.Fatalf("first message ID = %d, want bitfield", first.ID)
	}
	second, err := ReadMessage(server)
	if err != nil {
		t.Fatal(err)
	}
	if second.ID != MsgInterested {
		t.Fatalf("second message ID = %d, want interested", second.ID)
	}
}

func TestLateBitfieldClosesConnection(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(8, 4, 32)
	pc.SetBitfield(make([]bool, 8))
	pc.Start(nil)
	defer pc.Close()

	if err := WriteMessage(server, &Message{ID: MsgUnchoke}); err != nil {
		t.Fatal(err)
	}
	if err := WriteMessage(server, &Message{ID: MsgBitfield, Payload: []byte{0xFF}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-pc.Done():
	case <-time.After(time.Second):
		t.Fatal("connection stayed open after a bitfield that was not the first message")
	}
}

func TestSetInterestedSendsOnlyOnChange(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.Start(nil)
	defer pc.Close()

	got := make(chan MessageID, 8)
	go func() {
		for {
			msg, err := ReadMessage(server)
			if err != nil {
				return
			}
			got <- msg.ID
		}
	}()

	pc.SetInterested(false) // already not interested: nothing sent
	pc.SetInterested(true)
	pc.SetInterested(true)
	pc.SetInterested(false)

	for _, want := range []MessageID{MsgInterested, MsgNotInterested} {
		select {
		case id := <-got:
			if id != want {
				t.Fatalf("message ID = %d, want %d", id, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for message %d", want)
		}
	}
	select {
	case id := <-got:
		t.Fatalf("unexpected extra message %d", id)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestWriterSendsKeepAliveWhenIdle(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.keepAliveInterval = 50 * time.Millisecond
	pc.Start(nil)
	defer pc.Close()

	_ = server.SetReadDeadline(time.Now().Add(time.Second))
	for range 2 {
		msg, err := ReadMessage(server)
		if err != nil {
			t.Fatalf("no keep-alive from idle writer: %v", err)
		}
		if msg != nil {
			t.Fatalf("got message %d, want keep-alive", msg.ID)
		}
	}
}

func TestReaderToleratesKeepAliveOnlyPeerUntilIdleTimeout(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.idleTimeout = 150 * time.Millisecond
	pc.keepAliveInterval = time.Hour
	pc.Start(nil)
	defer pc.Close()

	// A choking peer that only sends keep-alives stays connected...
	for range 8 {
		if _, err := server.Write(make([]byte, 4)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !pc.Active() {
		t.Fatal("connection closed while the peer was sending keep-alives")
	}
	// ...and is dropped once it goes completely silent.
	select {
	case <-pc.Done():
	case <-time.After(time.Second):
		t.Fatal("silent peer was not dropped after the idle timeout")
	}
}

// Requests we cannot serve write nothing, so they must not postpone the
// keep-alive: a peer sending them faster than the keep-alive interval would
// otherwise hear nothing from us at all.
func TestUnservableRequestsDoNotSuppressKeepAlive(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(1, 16384, 16384)
	pc.SetPieceDataHandler(func(PieceWork) ([]byte, bool) { return nil, false })
	pc.keepAliveInterval = 150 * time.Millisecond
	pc.Start(nil)
	defer pc.Close()

	keepAlives := make(chan struct{}, 16)
	go func() {
		for {
			msg, err := ReadMessage(server)
			if err != nil {
				return
			}
			if msg == nil {
				keepAlives <- struct{}{}
			}
		}
	}()

	deadline := time.After(600 * time.Millisecond)
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-keepAlives:
			return
		case <-tick.C:
			if err := WriteMessage(server, BuildRequest(0, 0, 16384)); err != nil {
				t.Fatal(err)
			}
		case <-deadline:
			t.Fatal("no keep-alive while the peer sent requests we could not serve")
		}
	}
}

// startUploader starts an inbound connection for a 4-piece, 16-byte torrent
// that we are unchoking, and consumes the Unchoke on the remote side.
func startUploader(t *testing.T, handler func(PieceWork) ([]byte, bool)) (*PeerConnection, net.Conn) {
	t.Helper()
	client, server := net.Pipe()
	pc := NewInboundPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(4, 4, 16)
	pc.SetBitfield(make([]bool, 4))
	pc.SetPieceDataHandler(handler)
	pc.Start(nil)
	t.Cleanup(func() { pc.Close(); server.Close() })
	pc.SetChoking(false)
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	if msg, err := ReadMessage(server); err != nil || msg == nil || msg.ID != MsgUnchoke {
		t.Fatalf("first message = %v, %v; want unchoke", msg, err)
	}
	return pc, server
}

func buildCancel(index, begin, length int) *Message {
	msg := BuildRequest(index, begin, length)
	msg.ID = MsgCancel
	return msg
}

// blockingHandler serves "data" once release is closed. The release channel
// is closed at cleanup so no goroutine outlives the test.
func blockingHandler(t *testing.T) (func(PieceWork) ([]byte, bool), func(), *atomic.Int32) {
	ch := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(ch) }) }
	t.Cleanup(release)
	calls := new(atomic.Int32)
	return func(PieceWork) ([]byte, bool) {
		calls.Add(1)
		<-ch
		return []byte("data"), true
	}, release, calls
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func expectSilence(t *testing.T, server net.Conn) {
	t.Helper()
	_ = server.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if msg, err := ReadMessage(server); err == nil {
		t.Fatalf("unexpected message %+v", msg)
	}
}

func TestUploadQueueHonoursCancel(t *testing.T) {
	handler, release, calls := blockingHandler(t)
	pc, server := startUploader(t, handler)
	for _, msg := range []*Message{BuildRequest(0, 0, 4), BuildRequest(1, 0, 4), buildCancel(1, 0, 4)} {
		if err := WriteMessage(server, msg); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, "request 0 in service and request 1 cancelled", func() bool {
		return calls.Load() == 1 && pc.uploadQueueLen() == 0
	})
	release()
	_ = server.SetReadDeadline(time.Now().Add(time.Second))
	msg, err := ReadMessage(server)
	if err != nil || msg.ID != MsgPiece || binary.BigEndian.Uint32(msg.Payload) != 0 {
		t.Fatalf("got %+v, %v; want piece 0", msg, err)
	}
	expectSilence(t, server)
	if calls.Load() != 1 {
		t.Fatalf("handler called %d times, want 1", calls.Load())
	}
}

func TestUploadFloodDoesNotBlockReader(t *testing.T) {
	handler, _, _ := blockingHandler(t)
	pc, server := startUploader(t, handler)
	_ = server.SetWriteDeadline(time.Now().Add(time.Second))
	for i := range 200 {
		if err := WriteMessage(server, BuildRequest(i%4, 0, 4)); err != nil {
			t.Fatalf("request %d blocked: %v", i, err)
		}
	}
	if err := WriteMessage(server, &Message{ID: MsgUnchoke}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "unchoke after the flood", func() bool { return !pc.PeerChoking() })
}

func TestUploadQueueCapDisconnects(t *testing.T) {
	handler, _, _ := blockingHandler(t)
	pc, server := startUploader(t, handler)
	_ = server.SetWriteDeadline(time.Now().Add(time.Second))
	for i := range maxUploadQueue + 2 { // one in service, the rest queued
		if WriteMessage(server, BuildRequest(i%4, 0, 4)) != nil {
			break // closed
		}
	}
	select {
	case <-pc.Done():
	case <-time.After(time.Second):
		t.Fatal("connection stayed open past the upload queue cap")
	}
}

func TestUploadQueueDropsUnservable(t *testing.T) {
	pc, server := startUploader(t, func(PieceWork) ([]byte, bool) { return nil, false })
	for _, msg := range []*Message{BuildRequest(3, 0, 4), BuildRequest(9, 0, 4), BuildHave(2)} {
		if err := WriteMessage(server, msg); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, "Have after unservable requests", func() bool { return pc.Bitfield()[2] })
	expectSilence(t, server)
	if pc.uploadQueueLen() != 0 {
		t.Fatalf("queue = %d, want 0", pc.uploadQueueLen())
	}
}

func TestChokeClearsUploadQueue(t *testing.T) {
	handler, release, calls := blockingHandler(t)
	pc, server := startUploader(t, handler)
	for i := range 3 {
		if err := WriteMessage(server, BuildRequest(i, 0, 4)); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, "two queued behind one in service", func() bool {
		return calls.Load() == 1 && pc.uploadQueueLen() == 2
	})
	pc.SetChoking(true)
	pc.SetChoking(true) // no second Choke
	_ = server.SetReadDeadline(time.Now().Add(time.Second))
	if msg, err := ReadMessage(server); err != nil || msg == nil || msg.ID != MsgChoke {
		t.Fatalf("got %+v, %v; want choke", msg, err)
	}
	release()
	expectSilence(t, server)
	if pc.uploadQueueLen() != 0 || !pc.AmChoking() {
		t.Fatal("choking left requests queued")
	}
}

func TestEventsForwardEveryMessageThenClose(t *testing.T) {
	client, server := net.Pipe()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(8, 4, 32)
	events := make(chan Event, 16)
	pc.Start(nil)
	if !pc.AttachEvents(events, make(chan struct{})) {
		t.Fatal("AttachEvents refused a running connection")
	}
	t.Cleanup(func() { pc.Close(); server.Close() })
	go func() { // drain what we write so the writer never blocks the test
		for {
			if _, err := ReadMessage(server); err != nil {
				return
			}
		}
	}()
	sent := []*Message{
		{ID: MsgBitfield, Payload: []byte{0x80}},
		BuildHave(3),
		{ID: MsgUnchoke},
		BuildPiece(0, 0, []byte("data")),
		{ID: MsgInterested},
	}
	for _, msg := range sent {
		if err := WriteMessage(server, msg); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range sent {
		select {
		case ev := <-events:
			if ev.Peer != pc || ev.Msg == nil || ev.Msg.ID != want.ID {
				t.Fatalf("event %d = %+v, want ID %d", i, ev, want.ID)
			}
		case <-time.After(time.Second):
			t.Fatalf("event %d missing", i)
		}
	}
	server.Close()
	select {
	case ev := <-events:
		if ev.Peer != pc || ev.Msg != nil {
			t.Fatalf("close event = %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("no close event")
	}
	select {
	case ev := <-events:
		t.Fatalf("event after close: %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestSendNeverBlocks(t *testing.T) {
	client, server := net.Pipe()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.Start(nil)
	t.Cleanup(func() { pc.Close(); server.Close() })
	start := time.Now()
	for range 10000 {
		pc.Send(BuildHave(1))
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("10000 sends to a stalled peer took %v", d)
	}
}

func TestPeerInterestedTracksRemote(t *testing.T) {
	client, server := net.Pipe()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.Start(nil)
	t.Cleanup(func() { pc.Close(); server.Close() })
	go func() {
		for {
			if _, err := ReadMessage(server); err != nil {
				return
			}
		}
	}()
	if err := WriteMessage(server, &Message{ID: MsgInterested}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "peer interested", pc.PeerInterested)
	if err := WriteMessage(server, &Message{ID: MsgNotInterested}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "peer not interested", func() bool { return !pc.PeerInterested() })
}

// An owner that stops draining must not stall the reader.
func TestAttachedReaderKeepsGoingAfterOwnerDone(t *testing.T) {
	client, server := net.Pipe()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(8, 4, 32)
	pc.SetBitfield(make([]bool, 8))
	pc.Start(nil)
	t.Cleanup(func() { pc.Close(); server.Close() })
	done := make(chan struct{})
	if !pc.AttachEvents(make(chan Event), done) { // unbuffered, never read
		t.Fatal("attach refused")
	}
	close(done)
	for i := range uint32(4) {
		if err := WriteMessage(server, BuildHave(i)); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, "Haves applied", func() bool { return pc.Bitfield()[3] })
}

func TestAttachEventsRefusedAfterReaderStops(t *testing.T) {
	client, server := net.Pipe()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.Start(nil)
	server.Close()
	<-pc.Done()
	waitUntil(t, "attach refused", func() bool { return !pc.AttachEvents(make(chan Event, 1), nil) })
}

// libtorrent keeps up to 500 requests outstanding when the peer sends no
// BEP 10 reqq, as we don't; such a peer is fast, not flooding.
func TestUploadQueueToleratesDeepPipelines(t *testing.T) {
	handler, _, _ := blockingHandler(t)
	pc, server := startUploader(t, handler)
	_ = server.SetWriteDeadline(time.Now().Add(time.Second))
	for i := range 500 {
		if err := WriteMessage(server, BuildRequest(i%4, 0, 4)); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	waitUntil(t, "all queued", func() bool { return pc.uploadQueueLen() == 499 })
	if !pc.Active() {
		t.Fatal("peer with 500 outstanding requests was disconnected")
	}
}

// Upload traffic is the connection's own business; the owner only hears
// about what it acts on, so a request flood cannot clog its channel.
func TestEventsSkipUploadTraffic(t *testing.T) {
	pc, server := startUploader(t, func(PieceWork) ([]byte, bool) { return []byte("data"), true })
	events := make(chan Event, 16)
	if !pc.AttachEvents(events, make(chan struct{})) {
		t.Fatal("attach refused")
	}
	go func() {
		for {
			if _, err := ReadMessage(server); err != nil {
				return
			}
		}
	}()
	for _, msg := range []*Message{BuildRequest(0, 0, 4), buildCancel(0, 0, 4), {ID: 21, Payload: []byte{0}}, BuildHave(1)} {
		if err := WriteMessage(server, msg); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case ev := <-events:
		if ev.Msg == nil || ev.Msg.ID != MsgHave {
			t.Fatalf("first event = %+v, want the Have", ev.Msg)
		}
	case <-time.After(time.Second):
		t.Fatal("no event")
	}
}

// A peer that stops reading cannot make us buffer without limit: past
// maxSendQueue waiting messages it is disconnected.
func TestSendQueueCapDisconnects(t *testing.T) {
	client, server := net.Pipe() // the remote never reads
	pc := NewPeerConnection(client, [20]byte{1})
	pc.Start(nil)
	t.Cleanup(func() { pc.Close(); server.Close() })
	for range maxSendQueue + 2 { // one may sit in the blocked writer
		pc.Send(BuildHave(1))
	}
	select {
	case <-pc.Done():
	case <-time.After(time.Second):
		t.Fatal("peer that never reads still connected with a full send queue")
	}
}

// Haves are bounded by the piece count (one per piece), so a slow but
// honest peer collecting one per verified piece must not hit the cap.
func TestSendQueueCapAllowsAHavePerPiece(t *testing.T) {
	const pieces = maxSendQueue + 1000
	client, server := net.Pipe() // the remote is mid-way through a slow read
	pc := NewPeerConnection(client, [20]byte{1})
	pc.ConfigureTorrent(pieces, 16384, pieces*16384)
	pc.Start(nil)
	t.Cleanup(func() { pc.Close(); server.Close() })
	for i := range pieces {
		pc.SendHave(uint32(i))
	}
	for range 100 { // plus a normal batch of requests and control messages
		pc.Send(BuildRequest(0, 0, 16384))
	}
	if !pc.Active() {
		t.Fatal("slow peer dropped for collecting one Have per piece")
	}
}

// remoteConn is a pipe end that reports remote as its peer's address.
type remoteConn struct {
	net.Conn
	remote net.Addr
}

func (c remoteConn) RemoteAddr() net.Addr { return c.remote }

// A uTP peer has a UDP address: it keys bans and duplicates like a TCP
// one, IPv4-unmapped, and is labelled utp.
func TestAddrPortUDP(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	for _, c := range []struct {
		remote    net.Addr
		addr      string
		transport string
	}{
		{&net.UDPAddr{IP: net.ParseIP("::ffff:1.2.3.4"), Port: 5}, "1.2.3.4:5", "utp"},
		{&net.TCPAddr{IP: net.ParseIP("::ffff:1.2.3.4"), Port: 5}, "1.2.3.4:5", "tcp"},
		{a.RemoteAddr(), "invalid AddrPort", ""},
	} {
		pc := NewPeerConnection(remoteConn{a, c.remote}, PeerID{})
		if got := pc.AddrPort().String(); got != c.addr {
			t.Errorf("%v: AddrPort %s, want %s", c.remote, got, c.addr)
		}
		if got := pc.Transport(); got != c.transport {
			t.Errorf("%v: Transport %q, want %q", c.remote, got, c.transport)
		}
	}
}
