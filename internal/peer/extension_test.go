package peer

import (
	"bytes"
	"net"
	"reflect"
	"testing"
	"time"
)

func TestExtHandshakeRoundTrip(t *testing.T) {
	h := ExtHandshake{M: map[string]int{"ut_metadata": 1, "ut_pex": 2}, MetadataSize: 31235, Port: 6881, Version: "SwarmRail 0.1"}
	msg := h.Message()
	if msg.ID != MsgExtended || msg.Payload[0] != 0 {
		t.Fatalf("message %d sub-ID %d, want 20/0", msg.ID, msg.Payload[0])
	}
	got, err := ParseExtHandshake(msg.Payload[1:])
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, h) {
		t.Fatalf("round trip = %+v, want %+v", got, h)
	}
}

func TestExtHandshakeOmitsZeroFields(t *testing.T) {
	msg := ExtHandshake{M: map[string]int{"ut_metadata": 1}}.Message()
	if want := "d1:md11:ut_metadatai1eee"; string(msg.Payload[1:]) != want {
		t.Fatalf("payload = %q, want %q", msg.Payload[1:], want)
	}
}

func TestParseExtHandshakeBounds(t *testing.T) {
	for _, tc := range []struct {
		name, in string
		want     ExtHandshake
	}{
		{"id too large", "d1:md6:ut_pexi300eee", ExtHandshake{M: map[string]int{}}},
		{"id not int", "d1:md6:ut_pex1:xee", ExtHandshake{M: map[string]int{}}},
		{"disabled", "d1:md6:ut_pexi0eee", ExtHandshake{M: map[string]int{}}},
		{"negative size", "d13:metadata_sizei-1ee", ExtHandshake{M: map[string]int{}}},
		{"port too large", "d1:pi70000ee", ExtHandshake{M: map[string]int{}}},
		{"m not dict", "d1:mi1ee", ExtHandshake{M: map[string]int{}}},
	} {
		got, err := ParseExtHandshake([]byte(tc.in))
		if err != nil {
			t.Errorf("%s: error %v, want the field ignored", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
	for _, bad := range []string{"", "i1e", "le", "d1:m"} {
		if _, err := ParseExtHandshake([]byte(bad)); err == nil {
			t.Errorf("ParseExtHandshake(%q) accepted", bad)
		}
	}
}

// extPair starts a connection with Launch; the remote negotiated reserved.
func extPair(t *testing.T, reserved Reserved, opts Options) (*PeerConnection, net.Conn) {
	t.Helper()
	client, server := net.Pipe()
	pc := NewPeerConnection(client, [20]byte{1})
	pc.SetExtensions(reserved)
	pc.ConfigureTorrent(8, 4, 32)
	pc.SetBitfield(make([]bool, 8))
	pc.Launch(opts)
	t.Cleanup(func() {
		pc.Close()
		server.Close()
	})
	return pc, server
}

var bep10 = Reserved{5: 0x10}

func TestLaunchSendsExtHandshakeAfterFirst(t *testing.T) {
	_, server := extPair(t, bep10, Options{
		First:     func(bool) *Message { return &Message{ID: MsgBitfield, Payload: []byte{0x80}} },
		Handshake: ExtHandshake{M: map[string]int{"ut_metadata": 1}},
	})
	in := remoteReads(server)
	if msg := next(t, in, MsgBitfield, MsgExtended); msg.ID != MsgBitfield {
		t.Fatalf("first message %d, want the bitfield", msg.ID)
	}
	if msg := next(t, in, MsgBitfield, MsgExtended); msg.ID != MsgExtended || msg.Payload[0] != 0 {
		t.Fatalf("second message %d, want the extended handshake", msg.ID)
	}
}

func TestLaunchSkipsExtHandshakeWithoutBEP10(t *testing.T) {
	pc, server := extPair(t, Reserved{}, Options{Handshake: ExtHandshake{M: map[string]int{"ut_metadata": 1}}})
	in := remoteReads(server)
	pc.SetInterested(true)
	if msg := next(t, in, MsgExtended, MsgInterested); msg.ID != MsgInterested {
		t.Fatal("extended handshake sent to a peer without BEP 10")
	}
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestRemoteExtUpdatedBySecondHandshake(t *testing.T) {
	pc, server := extPair(t, bep10, Options{})
	go func() { _, _ = remoteReadsDrain(server) }()
	send(t, server, ExtHandshake{M: map[string]int{"ut_pex": 3}, Port: 7000}.Message())
	waitFor(t, func() bool { return pc.RemoteExt().Port == 7000 }, "first handshake not stored")
	send(t, server, ExtHandshake{M: map[string]int{"ut_metadata": 4}, MetadataSize: 100}.Message())
	waitFor(t, func() bool { return pc.RemoteExt().MetadataSize == 100 }, "second handshake not stored")
	got := pc.RemoteExt()
	if got.M["ut_pex"] != 3 || got.M["ut_metadata"] != 4 || got.Port != 7000 {
		t.Fatalf("RemoteExt = %+v, want both extensions and port 7000 kept", got)
	}
}

// remoteReadsDrain discards everything the connection writes.
func remoteReadsDrain(server net.Conn) (int64, error) {
	var buf bytes.Buffer
	return buf.ReadFrom(server)
}

func TestExtendedDispatch(t *testing.T) {
	type call struct {
		id      uint8
		payload string
	}
	calls := make(chan call, 4)
	events := make(chan Event, 4)
	pc, server := extPair(t, bep10, Options{OnExtended: func(_ *PeerConnection, id uint8, payload []byte) {
		calls <- call{id, string(payload)}
	}})
	done := make(chan struct{})
	defer close(done)
	pc.AttachEvents(events, done)
	go func() { _, _ = remoteReadsDrain(server) }()
	send(t, server, BuildExtended(1, []byte("abc")), BuildExtended(9, []byte("x")))
	for _, want := range []call{{1, "abc"}, {9, "x"}} {
		select {
		case got := <-calls:
			if got != want {
				t.Fatalf("OnExtended(%d, %q), want %v", got.id, got.payload, want)
			}
		case <-time.After(time.Second):
			t.Fatal("OnExtended not called")
		}
	}
	select {
	case ev := <-events:
		t.Fatalf("extended message reached the events channel: %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestSendExtendedUsesRemoteID(t *testing.T) {
	pc, server := extPair(t, bep10, Options{})
	in := remoteReads(server)
	send(t, server, ExtHandshake{M: map[string]int{"ut_pex": 7}}.Message())
	waitFor(t, func() bool { return pc.RemoteExt().M["ut_pex"] == 7 }, "handshake not stored")
	if pc.SendExtended("ut_metadata", []byte("p")) {
		t.Fatal("SendExtended sent an extension the remote never advertised")
	}
	if !pc.SendExtended("ut_pex", []byte("p")) {
		t.Fatal("SendExtended(ut_pex) = false")
	}
	msg := next(t, in, MsgExtended)
	if msg.Payload[0] == 0 { // our own handshake, sent by Launch
		msg = next(t, in, MsgExtended)
	}
	if !bytes.Equal(msg.Payload, []byte{7, 'p'}) {
		t.Fatalf("payload = %v, want [7 'p']", msg.Payload)
	}
}

func TestExtendedWithoutBEP10Closes(t *testing.T) {
	pc, server := extPair(t, Reserved{}, Options{})
	_ = WriteMessage(server, BuildExtended(0, []byte("de"))) // the pipe may close mid-write
	waitClosed(t, pc, "extended message from a peer without BEP 10 did not close the connection")
}

// Only the extensions we use are kept, so repeated handshakes full of other
// names cannot grow what we store per peer; metadata_size must fit an int
// on 32-bit platforms.
func TestParseExtHandshakeKeepsKnownOnly(t *testing.T) {
	got, err := ParseExtHandshake([]byte("d1:md6:ut_pexi2e11:ut_metadatai3e5:junk1i4e5:junk2i0ee13:metadata_sizei2147483648ee"))
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{"ut_pex": 2, "ut_metadata": 3}; !reflect.DeepEqual(got.M, want) || got.MetadataSize != 0 {
		t.Fatalf("got M=%v size=%d, want %v and size 0", got.M, got.MetadataSize, want)
	}
}
