package pex

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
)

// launched returns a BEP 10 connection over loopback TCP whose remote
// advertised m and port, plus the remote end.
func launched(t *testing.T, inbound bool, m map[string]int, port uint16) (*peer.PeerConnection, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	local, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	remote, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	pc := peer.NewPeerConnection(local, [20]byte{1})
	if inbound {
		pc = peer.NewInboundPeerConnection(local, [20]byte{1})
	}
	pc.SetExtensions(peer.Reserved{5: 0x10})
	pc.Launch(peer.Options{})
	t.Cleanup(func() {
		pc.Close()
		remote.Close()
	})
	if _, err := peer.ReadMessage(remote); err != nil { // our handshake
		t.Fatal(err)
	}
	if err := peer.WriteMessage(remote, peer.ExtHandshake{M: m, Port: port}.Message()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for len(pc.RemoteExt().M) != len(m) || pc.RemoteExt().Port != port {
		if time.Now().After(deadline) {
			t.Fatal("remote handshake not applied")
		}
		time.Sleep(time.Millisecond)
	}
	return pc, remote
}

func TestReceiverRateLimit(t *testing.T) {
	now := time.Unix(0, 0)
	var mu sync.Mutex
	var got int
	r := NewReceiver(func(a []netip.AddrPort) { mu.Lock(); got += len(a); mu.Unlock() }, func() time.Time { return now })
	pc, _ := launched(t, false, map[string]int{"ut_pex": 5}, 0)
	msg := Encode(set(v4(1)), nil)
	r.Handle(pc, msg)
	now = now.Add(30 * time.Second)
	r.Handle(pc, msg)
	if got != 1 {
		t.Fatalf("added %d addresses after messages 30 s apart, want 1", got)
	}
	now = now.Add(45 * time.Second)
	r.Handle(pc, msg)
	if got != 2 {
		t.Fatalf("added %d after 75 s, want 2", got)
	}
}

func TestAdvertisedInboundNeedsPort(t *testing.T) {
	in, _ := launched(t, true, map[string]int{"ut_pex": 5}, 0)
	if _, _, ok := Advertised(in); ok {
		t.Fatal("inbound peer without a listen port was advertised")
	}
	in2, _ := launched(t, true, map[string]int{"ut_pex": 5}, 7000)
	ap, _, ok := Advertised(in2)
	if !ok || ap.Port() != 7000 {
		t.Fatalf("Advertised = %v, %v; want its listen port 7000", ap, ok)
	}
}

func TestRunSendsOnlyToPEXPeers(t *testing.T) {
	withPEX, remoteWith := launched(t, false, map[string]int{"ut_pex": 5}, 0)
	without, remoteWithout := launched(t, false, map[string]int{"ut_metadata": 3}, 0)
	other, _ := launched(t, false, map[string]int{"ut_pex": 6}, 0)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() {
		Run(ctx, func() []*peer.PeerConnection { return []*peer.PeerConnection{withPEX, without, other} }, 50*time.Millisecond)
	})
	defer func() { cancel(); wg.Wait() }()

	msg, err := peer.ReadMessage(remoteWith)
	if err != nil || msg.ID != peer.MsgExtended || msg.Payload[0] != 5 {
		t.Fatalf("PEX peer got %v, %v; want a ut_pex message", msg, err)
	}
	if addrs, err := Decode(msg.Payload[1:]); err != nil || len(addrs) == 0 {
		t.Fatalf("ut_pex payload: %v, %v", addrs, err)
	}
	remoteWithout.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if msg, err := peer.ReadMessage(remoteWithout); err == nil {
		t.Fatalf("peer without ut_pex got message %d", msg.ID)
	}
}

func TestUsableRejectsPrivateFromPublicPeer(t *testing.T) {
	public, lan := netip.MustParseAddr("203.0.113.7"), netip.MustParseAddr("192.168.1.20")
	for _, tc := range []struct {
		from netip.Addr
		ip   string
		want bool
	}{
		{public, "192.168.1.1", false},
		{public, "10.0.0.5", false},
		{public, "fd00::1", false},
		{public, "255.255.255.255", false},
		{public, "0.0.0.0", false},
		{lan, "192.168.1.1", true},
		{lan, "198.51.100.1", true},
	} {
		if got := usable(tc.from, netip.MustParseAddr(tc.ip)); got != tc.want {
			t.Errorf("usable(%v, %s) = %v, want %v", tc.from, tc.ip, got, tc.want)
		}
	}
}

// Handle must filter what a peer tells us, not just decode it: a sender
// with no local address may not point us at loopback or private hosts.
func TestReceiverFiltersAddresses(t *testing.T) {
	c, r := net.Pipe() // no IP: counts as a remote sender
	defer r.Close()
	pc := peer.NewPeerConnection(c, [20]byte{1})
	defer pc.Close()
	var got []netip.AddrPort
	rc := NewReceiver(func(a []netip.AddrPort) { got = a }, time.Now)
	public := netip.MustParseAddrPort("198.51.100.1:1")
	rc.Handle(pc, Encode(map[netip.AddrPort]byte{
		netip.MustParseAddrPort("127.0.0.1:1"): 0,
		netip.MustParseAddrPort("10.0.0.1:1"):  0,
		public:                                 0,
	}, nil))
	if len(got) != 1 || got[0] != public {
		t.Fatalf("added %v, want only %v", got, public)
	}
}

// What one peer is told is filtered the same way: a public peer never
// hears our LAN peers' private addresses.
func TestVisibleToHidesLocalAddresses(t *testing.T) {
	lanPeer := netip.MustParseAddrPort("192.168.1.20:6881")
	public := netip.MustParseAddrPort("198.51.100.1:6881")
	current := map[netip.AddrPort]byte{lanPeer: FlagConnectable, public: FlagConnectable}
	if got := visibleTo(current, netip.MustParseAddr("203.0.113.7")); len(got) != 1 || got[public] != FlagConnectable {
		t.Fatalf("public peer told %v", got)
	}
	if got := visibleTo(current, netip.MustParseAddr("192.168.1.30")); len(got) != 2 {
		t.Fatalf("LAN peer told %v, want both", got)
	}
}

func TestUsableRejectsSpecialRanges(t *testing.T) {
	public := netip.MustParseAddr("203.0.113.7")
	for _, ip := range []string{"100.64.1.1", "0.1.2.3", "240.0.0.1"} {
		if usable(public, netip.MustParseAddr(ip)) {
			t.Errorf("usable(public, %s) = true", ip)
		}
	}
	if !usable(netip.MustParseAddr("100.64.9.9"), netip.MustParseAddr("100.64.1.1")) {
		t.Error("a CGNAT peer may tell us about its CGNAT neighbours")
	}
}
