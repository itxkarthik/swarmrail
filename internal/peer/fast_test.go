package peer

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func TestValidateFastMessages(t *testing.T) {
	reject := func(length uint32) []byte {
		p := make([]byte, 12)
		binary.BigEndian.PutUint32(p[8:], length)
		return p
	}
	index := func(i uint32) []byte { return binary.BigEndian.AppendUint32(nil, i) }
	for _, tc := range []struct {
		name string
		msg  *Message
		ok   bool
	}{
		{"have all", &Message{ID: MsgHaveAll}, true},
		{"have all payload", &Message{ID: MsgHaveAll, Payload: []byte{0}}, false},
		{"have none payload", &Message{ID: MsgHaveNone, Payload: []byte{0}}, false},
		{"reject", &Message{ID: MsgReject, Payload: reject(16384)}, true},
		{"reject short", &Message{ID: MsgReject, Payload: make([]byte, 11)}, false},
		{"reject zero length", &Message{ID: MsgReject, Payload: reject(0)}, false},
		{"allowed fast", &Message{ID: MsgAllowedFast, Payload: index(7)}, true},
		{"allowed fast out of range", &Message{ID: MsgAllowedFast, Payload: index(8)}, false},
		{"suggest out of range", &Message{ID: MsgSuggest, Payload: index(8)}, false},
		{"suggest short", &Message{ID: MsgSuggest, Payload: []byte{0}}, false},
	} {
		if err := ValidateMessage(tc.msg, 8); (err == nil) != tc.ok {
			t.Errorf("%s: ValidateMessage = %v, want ok=%v", tc.name, err, tc.ok)
		}
	}
}

// fastPair starts a connection with 8 pieces whose events go to the
// returned channel; server is the remote's end of the pipe.
func fastPair(t *testing.T, fast bool) (*PeerConnection, net.Conn, chan Event) {
	t.Helper()
	client, server := net.Pipe()
	pc := NewPeerConnection(client, [20]byte{1})
	if fast {
		pc.SetExtensions(Reserved{5: 0x10, 7: 0x04})
	}
	pc.ConfigureTorrent(8, 4, 32)
	pc.SetBitfield(make([]bool, 8))
	pc.Start(nil)
	events := make(chan Event, 16)
	done := make(chan struct{})
	pc.AttachEvents(events, done)
	t.Cleanup(func() {
		close(done)
		pc.Close()
		server.Close()
	})
	return pc, server, events
}

func send(t *testing.T, conn net.Conn, msgs ...*Message) {
	t.Helper()
	for _, m := range msgs {
		if err := WriteMessage(conn, m); err != nil {
			t.Fatal(err)
		}
	}
}

func waitClosed(t *testing.T, pc *PeerConnection, why string) {
	t.Helper()
	select {
	case <-pc.Done():
	case <-time.After(time.Second):
		t.Fatal(why)
	}
}

func TestFastMessageWithoutFastCloses(t *testing.T) {
	pc, server, _ := fastPair(t, false)
	_ = WriteMessage(server, &Message{ID: MsgHaveAll}) // the pipe may close mid-write
	waitClosed(t, pc, "HaveAll from a peer without Fast did not close the connection")
}

func TestExtendedBeforeBitfieldIsAccepted(t *testing.T) {
	pc, server, events := fastPair(t, true) // negotiates BEP 10 too
	send(t, server, &Message{ID: MsgExtended, Payload: []byte{0, 'd', 'e'}}, &Message{ID: MsgBitfield, Payload: []byte{0x80}})
	select {
	case ev := <-events:
		if ev.Msg == nil || ev.Msg.ID != MsgBitfield {
			t.Fatalf("event = %+v, want the bitfield", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("no bitfield event")
	}
	if !pc.Active() || !pc.Bitfield()[0] {
		t.Fatalf("active=%v bitfield=%v, want open with piece 0", pc.Active(), pc.Bitfield())
	}
}

func TestSecondAvailabilityMessageCloses(t *testing.T) {
	pc, server, _ := fastPair(t, true)
	send(t, server, &Message{ID: MsgHaveNone})
	_ = WriteMessage(server, &Message{ID: MsgHaveAll}) // the pipe may close mid-write
	waitClosed(t, pc, "a second availability message did not close the connection")
}

func TestHaveAllSetsFullBitfield(t *testing.T) {
	pc, server, events := fastPair(t, true)
	send(t, server, &Message{ID: MsgHaveAll})
	select {
	case ev := <-events:
		if ev.Msg == nil || ev.Msg.ID != MsgBitfield {
			t.Fatalf("event = %+v, want a bitfield", ev)
		}
		for i, has := range ParseBitfield(ev.Msg.Payload, 8) {
			if !has {
				t.Fatalf("forwarded bitfield misses piece %d", i)
			}
		}
	case <-time.After(time.Second):
		t.Fatal("no event for HaveAll")
	}
	for i, has := range pc.Bitfield() {
		if !has {
			t.Fatalf("Bitfield()[%d] = false after HaveAll", i)
		}
	}
}

func TestSuggestIsDropped(t *testing.T) {
	pc, server, events := fastPair(t, true)
	send(t, server, &Message{ID: MsgSuggest, Payload: []byte{0, 0, 0, 1}}, &Message{ID: MsgUnchoke})
	select {
	case ev := <-events:
		if ev.Msg == nil || ev.Msg.ID != MsgUnchoke {
			t.Fatalf("event = %+v, want only the unchoke", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("no event")
	}
	if !pc.Active() {
		t.Fatal("Suggest closed the connection")
	}
}

// remoteReads collects every message the connection writes to server.
func remoteReads(server net.Conn) chan *Message {
	out := make(chan *Message, 64)
	go func() {
		defer close(out)
		for {
			msg, err := ReadMessage(server)
			if err != nil {
				return
			}
			if msg != nil {
				out <- msg
			}
		}
	}()
	return out
}

// next returns the next message of one of ids, skipping others.
func next(t *testing.T, in chan *Message, ids ...MessageID) *Message {
	t.Helper()
	timeout := time.After(time.Second)
	for {
		select {
		case msg, ok := <-in:
			if !ok {
				t.Fatalf("connection closed waiting for %v", ids)
			}
			for _, id := range ids {
				if msg.ID == id {
					return msg
				}
			}
		case <-timeout:
			t.Fatalf("no message %v", ids)
		}
	}
}

func request(index, begin, length int) *Message { return BuildRequest(index, begin, length) }

func work(msg *Message) PieceWork {
	return PieceWork{
		Index:  int(binary.BigEndian.Uint32(msg.Payload[0:4])),
		Begin:  int(binary.BigEndian.Uint32(msg.Payload[4:8])),
		Length: int(binary.BigEndian.Uint32(msg.Payload[8:12])),
	}
}

// heldHandler serves 4 zero bytes once release is closed, and reports
// each call on started.
func heldHandler(pc *PeerConnection) (started chan PieceWork, release chan struct{}) {
	started, release = make(chan PieceWork, 8), make(chan struct{})
	pc.SetPieceDataHandler(func(w PieceWork) ([]byte, bool) {
		started <- w
		<-release
		return make([]byte, w.Length), true
	})
	return started, release
}

func waitQueued(t *testing.T, pc *PeerConnection, n int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for pc.uploadQueueLen() != n {
		if time.Now().After(deadline) {
			t.Fatalf("upload queue = %d, want %d", pc.uploadQueueLen(), n)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestChokeRejectsQueuedRequests(t *testing.T) {
	pc, server, _ := fastPair(t, true)
	in := remoteReads(server)
	started, release := heldHandler(pc)
	pc.SetChoking(false)
	next(t, in, MsgUnchoke)
	send(t, server, request(0, 0, 4), request(1, 0, 4))
	<-started
	waitQueued(t, pc, 1)
	pc.SetChoking(true)
	close(release) // the in-flight read finishes after the choke: rejected too
	rejected := map[PieceWork]bool{}
	for range 2 {
		rejected[work(next(t, in, MsgReject, MsgPiece))] = true
	}
	want := map[PieceWork]bool{{0, 0, 4}: true, {1, 0, 4}: true}
	if len(rejected) != 2 || !rejected[PieceWork{0, 0, 4}] || !rejected[PieceWork{1, 0, 4}] {
		t.Fatalf("rejected %v, want %v", rejected, want)
	}
}

func TestRequestWhileChokedIsRejected(t *testing.T) {
	_, server, _ := fastPair(t, true)
	in := remoteReads(server)
	send(t, server, request(2, 0, 4))
	if got := work(next(t, in, MsgReject, MsgPiece)); got != (PieceWork{2, 0, 4}) {
		t.Fatalf("rejected %v", got)
	}
}

func TestInvalidRequestIsRejected(t *testing.T) {
	pc, server, _ := fastPair(t, true)
	in := remoteReads(server)
	pc.SetChoking(false)
	send(t, server, request(0, 2, 4)) // runs past the 4-byte piece
	if got := work(next(t, in, MsgReject, MsgPiece)); got != (PieceWork{0, 2, 4}) {
		t.Fatalf("rejected %v", got)
	}
}

func TestMissingPieceIsRejected(t *testing.T) {
	pc, server, _ := fastPair(t, true)
	in := remoteReads(server)
	pc.SetPieceDataHandler(func(PieceWork) ([]byte, bool) { return nil, false })
	pc.SetChoking(false)
	send(t, server, request(3, 0, 4))
	if msg := next(t, in, MsgReject, MsgPiece); msg.ID != MsgReject || work(msg) != (PieceWork{3, 0, 4}) {
		t.Fatalf("got message %d %v, want reject of 3/0/4", msg.ID, work(msg))
	}
}

func TestCancelIsAnsweredWithReject(t *testing.T) {
	pc, server, _ := fastPair(t, true)
	in := remoteReads(server)
	started, release := heldHandler(pc)
	pc.SetChoking(false)
	send(t, server, request(0, 0, 4), request(1, 0, 4))
	<-started
	waitQueued(t, pc, 1)
	cancel := request(1, 0, 4)
	cancel.ID = MsgCancel
	send(t, server, cancel)
	if msg := next(t, in, MsgReject, MsgPiece); msg.ID != MsgReject || work(msg) != (PieceWork{1, 0, 4}) {
		t.Fatalf("got message %d %v, want reject of 1/0/4", msg.ID, work(msg))
	}
	close(release)
	if msg := next(t, in, MsgReject, MsgPiece); msg.ID != MsgPiece {
		t.Fatalf("in-flight request answered with %d, want the piece", msg.ID)
	}
}

func TestNonFastChokeStaysSilent(t *testing.T) {
	pc, server, _ := fastPair(t, false)
	in := remoteReads(server)
	send(t, server, request(2, 0, 4))
	pc.SetInterested(true)
	if msg := next(t, in, MsgReject, MsgInterested); msg.ID != MsgInterested {
		t.Fatalf("non-Fast peer got message %d, want no reject", msg.ID)
	}
}

func TestAllowedFastCap(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.SetExtensions(Reserved{7: 0x04})
	pc.ConfigureTorrent(1000, 4, 4000)
	pc.SetBitfield(make([]bool, 1000))
	pc.Start(nil)
	defer pc.Close()
	for i := range 100 {
		send(t, server, &Message{ID: MsgAllowedFast, Payload: binary.BigEndian.AppendUint32(nil, uint32(i))})
	}
	send(t, server, &Message{ID: MsgAllowedFast, Payload: []byte{0, 0, 0, 3}}, &Message{ID: MsgUnchoke})
	deadline := time.Now().Add(time.Second)
	for pc.PeerChoking() {
		if time.Now().After(deadline) {
			t.Fatal("unchoke not processed")
		}
		time.Sleep(time.Millisecond)
	}
	if got := pc.AllowedFast(); len(got) != maxAllowedFast || got[3] != 3 {
		t.Fatalf("AllowedFast has %d entries, want %d without duplicates", len(got), maxAllowedFast)
	}
}

// HaveAll as our first message advertises every piece, so no Have follows
// for pieces the peer already knows we have.
func TestHaveAllCountsAsAdvertised(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	go io.Copy(io.Discard, remote)
	pc := NewPeerConnection(local, [20]byte{1})
	defer pc.Close()
	pc.Start(&Message{ID: MsgHaveAll})
	if !pc.AdvertisedHas(0) || !pc.AdvertisedHas(99) {
		t.Fatal("pieces covered by HaveAll count as not advertised")
	}
}

// A block already read and queued for the writer when we choke is not sent;
// BEP 6 then needs a Reject for it, or the peer waits until its timeout.
func TestChokeRejectsBlockAwaitingWriter(t *testing.T) {
	pc, server, _ := fastPair(t, true)
	pc.SetPieceDataHandler(func(w PieceWork) ([]byte, bool) { return make([]byte, w.Length), true })
	pc.SetChoking(false) // the writer blocks on this Unchoke: nobody reads yet
	// Once the writer has taken the Unchoke it stays in that write; before,
	// it could take the block itself and leave nothing queued.
	waitFor(t, func() bool { pc.sendMu.Lock(); defer pc.sendMu.Unlock(); return len(pc.sendQueue) == 0 }, "Unchoke never taken by the writer")
	send(t, server, request(0, 0, 4))
	deadline := time.Now().Add(time.Second)
	for len(pc.pieces) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("block never queued for the writer")
		}
		time.Sleep(time.Millisecond)
	}
	pc.SetChoking(true)
	in := remoteReads(server)
	next(t, in, MsgUnchoke)
	if got := next(t, in, MsgReject, MsgPiece); got.ID != MsgReject || work(got) != (PieceWork{0, 0, 4}) {
		t.Fatalf("got %v, want a Reject of the queued block", got.ID)
	}
}
