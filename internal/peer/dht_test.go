package peer

import (
	"encoding/binary"
	"sync/atomic"
	"testing"
)

// BEP 5: the last reserved bit says we take PORT messages.
func TestHandshakeAdvertisesDHT(t *testing.T) {
	hs := buildHandshake([20]byte{}, [20]byte{})
	var r Reserved
	copy(r[:], hs[20:28])
	if !r.DHT() || !r.Extended() || !r.Fast() {
		t.Fatalf("reserved %x lacks DHT, BEP 10 or Fast", r)
	}
}

func TestValidatePort(t *testing.T) {
	if err := ValidateMessage(&Message{ID: MsgPort, Payload: []byte{0x1a, 0xe1}}, 1); err != nil {
		t.Fatal(err)
	}
	for _, payload := range [][]byte{nil, {1}, {1, 2, 3}} {
		if ValidateMessage(&Message{ID: MsgPort, Payload: payload}, 1) == nil {
			t.Errorf("PORT with %d-byte payload accepted", len(payload))
		}
	}
}

var bep10DHT = Reserved{5: 0x10, 7: 0x01}

func TestLaunchSendsPortToDHTPeers(t *testing.T) {
	_, server := extPair(t, bep10DHT, Options{DHTPort: 6881})
	in := remoteReads(server)
	msg := next(t, in, MsgPort)
	if binary.BigEndian.Uint16(msg.Payload) != 6881 {
		t.Fatalf("PORT %x", msg.Payload)
	}
}

func TestLaunchSkipsPortWithoutDHT(t *testing.T) {
	for name, tc := range map[string]struct {
		reserved Reserved
		port     uint16
	}{"peer without DHT": {bep10, 6881}, "we run no DHT": {bep10DHT, 0}} {
		pc, server := extPair(t, tc.reserved, Options{DHTPort: tc.port})
		in := remoteReads(server)
		pc.SetInterested(true)
		if msg := next(t, in, MsgPort, MsgInterested); msg.ID != MsgInterested {
			t.Errorf("%s: PORT sent", name)
		}
	}
}

// A peer may send PORT before its bitfield: it is not an "other" message
// that would make a later bitfield a protocol error.
func TestPortReachesOnPort(t *testing.T) {
	var got atomic.Uint32
	pc, server := extPair(t, bep10DHT, Options{OnPort: func(_ *PeerConnection, port uint16) { got.Store(uint32(port)) }})
	go func() { _, _ = remoteReadsDrain(server) }()
	send(t, server, &Message{ID: MsgPort, Payload: []byte{0x1a, 0xe1}}, &Message{ID: MsgBitfield, Payload: []byte{0x80}})
	waitFor(t, func() bool { return got.Load() == 6881 }, "PORT not delivered")
	waitFor(t, func() bool { return pc.Bitfield()[0] }, "bitfield after PORT not taken")
}

// Public gives each peer the ports it can reach us on: a router may map
// both to other numbers.
func TestLaunchPublicPorts(t *testing.T) {
	_, server := extPair(t, bep10DHT, Options{
		Handshake: ExtHandshake{Port: 6881}, DHTPort: 6881,
		Public: func(*PeerConnection) (uint16, uint16) { return 51413, 51414 },
	})
	in := remoteReads(server)
	msg := next(t, in, MsgExtended)
	if hs, err := ParseExtHandshake(msg.Payload[1:]); err != nil || hs.Port != 51413 {
		t.Fatalf("handshake p = %d (err %v), want 51413", hs.Port, err)
	}
	if msg := next(t, in, MsgPort); binary.BigEndian.Uint16(msg.Payload) != 51414 {
		t.Fatalf("PORT %x, want 51414", msg.Payload)
	}
}
