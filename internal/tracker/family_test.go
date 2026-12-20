package tracker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

// dualLocalhost skips unless localhost names both 127.0.0.1 and ::1, so one
// tracker URL reaches a fake tracker on each family.
func dualLocalhost(t *testing.T) {
	t.Helper()
	addrs, err := net.DefaultResolver.LookupNetIP(context.Background(), "ip", "localhost")
	if err != nil {
		t.Skip(err)
	}
	if !slices.ContainsFunc(addrs, netip.Addr.Is4) || !slices.ContainsFunc(addrs, func(a netip.Addr) bool { return a.Is6() && !a.Is4In6() }) {
		t.Skipf("localhost is %v, not both families", addrs)
	}
}

// udpPair starts fake UDP trackers on 127.0.0.1 and [::1] with one port.
func udpPair(t *testing.T, peer4, peer6 netip.AddrPort) (v4, v6 *fakeUDPTracker) {
	t.Helper()
	for range 20 {
		v4 = startFakeUDPTracker(t, "udp4", "127.0.0.1:0", func(f *fakeUDPTracker) { f.peers = []netip.AddrPort{peer4} })
		port := v4.conn.LocalAddr().(*net.UDPAddr).Port
		addr := &net.UDPAddr{IP: net.IPv6loopback, Port: port}
		conn, err := net.ListenUDP("udp6", addr)
		if err != nil {
			continue // port taken on ::1: try another
		}
		v6 = &fakeUDPTracker{conn: conn, ipv6: true, peers: []netip.AddrPort{peer6}}
		t.Cleanup(func() { conn.Close() })
		go v6.serve()
		return v4, v6
	}
	t.Skip("no port free on both families")
	return nil, nil
}

// A tracker reachable on both families hears from us on each, so it learns
// both our addresses, and we get the peers of both.
func TestAnnounceUDPBothFamilies(t *testing.T) {
	dualLocalhost(t)
	p4, p6 := netip.MustParseAddrPort("192.0.2.1:6881"), netip.MustParseAddrPort("[2001:db8::1]:6881")
	v4, v6 := udpPair(t, p4, p6)
	url := "udp://localhost:" + strconv.Itoa(v4.conn.LocalAddr().(*net.UDPAddr).Port) + "/announce"
	resp, err := announceOne(context.Background(), url, AnnounceRequest{Port: 6881})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(resp.Peers, p4) || !slices.Contains(resp.Peers, p6) {
		t.Fatalf("peers = %v, want both %v and %v", resp.Peers, p4, p6)
	}
	if v4.lastAnnounces.Load() != 1 || v6.lastAnnounces.Load() != 1 {
		t.Fatalf("announces: IPv4 %d, IPv6 %d; want one each", v4.lastAnnounces.Load(), v6.lastAnnounces.Load())
	}
}

func TestAnnounceHTTPBothFamilies(t *testing.T) {
	dualLocalhost(t)
	var hits4, hits6 atomic.Int32
	var port4, port6 atomic.Value
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/announce" { // the scrape for counts
			http.NotFound(w, r)
			return
		}
		ap := netip.MustParseAddrPort(r.RemoteAddr)
		peer := "\xc0\x00\x02\x01\x1a\xe1" // 192.0.2.1:6881
		key := "peers"
		if ap.Addr().Is4() || ap.Addr().Is4In6() {
			hits4.Add(1)
			port4.Store(r.URL.Query().Get("port"))
		} else {
			hits6.Add(1)
			port6.Store(r.URL.Query().Get("port"))
			peer, key = "\x20\x01\x0d\xb8"+string(make([]byte, 11))+"\x01\x1a\xe1", "peers6" // [2001:db8::1]:6881
		}
		body, _ := bencode.Marshal(map[string]any{"interval": 1800, key: peer})
		w.Write(body)
	})
	port := 0
	for range 20 {
		ln4, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Skip(err)
		}
		port = ln4.Addr().(*net.TCPAddr).Port
		ln6, err := net.Listen("tcp6", fmt.Sprintf("[::1]:%d", port))
		if err != nil {
			ln4.Close()
			continue
		}
		for _, ln := range []net.Listener{ln4, ln6} {
			srv := &http.Server{Handler: handler}
			go srv.Serve(ln)
			t.Cleanup(func() { srv.Close() })
		}
		break
	}
	// The router mapped 6881 to 51413 for IPv4; IPv6 has no NAT.
	resp, err := announceOne(context.Background(), fmt.Sprintf("http://localhost:%d/announce", port), AnnounceRequest{Port: 51413, Port6: 6881})
	if err != nil {
		t.Fatal(err)
	}
	if hits4.Load() != 1 || hits6.Load() != 1 {
		t.Fatalf("announces: IPv4 %d, IPv6 %d; want one each", hits4.Load(), hits6.Load())
	}
	if port4.Load() != "51413" || port6.Load() != "6881" {
		t.Fatalf("ports announced: IPv4 %v, IPv6 %v; want 51413 and 6881", port4.Load(), port6.Load())
	}
	if len(resp.Peers) != 2 {
		t.Fatalf("peers = %v, want one from each family", resp.Peers)
	}
}

// When only one family answers, the announce still succeeds with its peers.
func TestAnnounceOneFamilyDownIsHidden(t *testing.T) {
	dualLocalhost(t)
	p4 := netip.MustParseAddrPort("192.0.2.1:6881")
	v4 := startFakeUDPTracker(t, "udp4", "127.0.0.1:0", func(f *fakeUDPTracker) { f.peers = []netip.AddrPort{p4} })
	url := "udp://localhost:" + strconv.Itoa(v4.conn.LocalAddr().(*net.UDPAddr).Port) + "/announce"
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := announceOne(ctx, url, AnnounceRequest{Port: 6881})
	if err != nil {
		t.Fatalf("one family down failed the announce: %v", err)
	}
	if !slices.Equal(resp.Peers, []netip.AddrPort{p4}) {
		t.Fatalf("peers = %v", resp.Peers)
	}
}

// A tracker whose first address is down is still reached on the next one,
// as the standard dialer would.
func TestDialEachTriesEveryAddress(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
	}
	defer ln.Close()
	go func() {
		if c, err := ln.Accept(); err == nil {
			c.Close()
		}
	}()
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	down := netip.MustParseAddr("127.0.0.2") // nothing listens there
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := dialEach(ctx, (&net.Dialer{}).DialContext, "tcp", []netip.Addr{down, netip.MustParseAddr("127.0.0.1")}, port)
	if err != nil {
		t.Fatalf("dial = %v, want the second address", err)
	}
	c.Close()
}

// net/http dials with a context stripped of the request's deadline, so the
// dialer sets its own budget: a dead first address must not take the
// dialer's full timeout while the announce gives up much sooner.
func TestHTTPDialHasBudget(t *testing.T) {
	defer func(d time.Duration) { httpDialBudget = d }(httpDialBudget)
	httpDialBudget = 300 * time.Millisecond
	defer func(d func(context.Context, string, string) (net.Conn, error)) { dialTCP = d }(dialTCP)
	dialTCP = func(ctx context.Context, _, _ string) (net.Conn, error) { // an address that never answers
		<-ctx.Done()
		return nil, ctx.Err()
	}
	dial := familyClient("ip4").Transport.(*http.Transport).DialContext
	done := make(chan error, 1)
	go func() {
		_, err := dial(context.Background(), "tcp", "192.0.2.1:80") // as net/http calls it: no deadline
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("dial to a silent address succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("dial still waiting after 2s, want about the %v budget", httpDialBudget)
	}
}

func TestCombineFamilies(t *testing.T) {
	a := AnnounceResponse{Peers: []netip.AddrPort{netip.MustParseAddrPort("192.0.2.1:1")}, Interval: 30 * time.Minute, MinInterval: time.Minute, TrackerID: "a"}
	b := AnnounceResponse{Peers: []netip.AddrPort{netip.MustParseAddrPort("[2001:db8::1]:1")}, Interval: 45 * time.Minute, MinInterval: 2 * time.Minute, TrackerID: "b", Warning: "w"}
	got, err := combineFamilies([]familyResult{{resp: a}, {resp: b}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Peers) != 2 || got.Interval != 45*time.Minute || got.MinInterval != 2*time.Minute || got.TrackerID != "a" || got.Warning != "w" {
		t.Fatalf("combined = %+v", got)
	}
	bad := errors.New("down")
	if _, err := combineFamilies([]familyResult{{err: bad}, {err: errNoFamily}}); !errors.Is(err, bad) {
		t.Fatalf("all failed: err = %v, want the real failure, not the missing family", err)
	}
	if _, err := combineFamilies([]familyResult{{err: errNoFamily}, {err: errNoFamily}}); err == nil {
		t.Fatal("no family at all reported success")
	}
}

// A family that drops packets does not hold up the one that answered: it
// gets familyGrace more, then the announce goes on without it.
func TestAnnounceSilentFamilyDoesNotStall(t *testing.T) {
	dualLocalhost(t)
	defer func(d time.Duration) { familyGrace = d }(familyGrace)
	familyGrace = 200 * time.Millisecond
	p4 := netip.MustParseAddrPort("192.0.2.1:6881")
	v4 := startFakeUDPTracker(t, "udp4", "127.0.0.1:0", func(f *fakeUDPTracker) { f.peers = []netip.AddrPort{p4} })
	port := v4.conn.LocalAddr().(*net.UDPAddr).Port
	silent, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback, Port: port})
	if err != nil {
		t.Skip(err)
	}
	defer silent.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	resp, err := announceOne(ctx, "udp://localhost:"+strconv.Itoa(port)+"/announce", AnnounceRequest{Port: 6881})
	if err != nil || !slices.Equal(resp.Peers, []netip.AddrPort{p4}) {
		t.Fatalf("announce = %v, %v", resp.Peers, err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("announce took %v waiting on the silent family", took)
	}
}

// One lost datagram on the slower family is retransmitted within the grace,
// so the tracker still learns both our addresses.
func TestFamilyGraceCoversOneRetransmit(t *testing.T) {
	if familyGrace <= udpBaseTimeout || familyGrace >= defaultAnnounceTimeout {
		t.Fatalf("familyGrace %v: want above one retransmit (%v) and below the announce timeout (%v)", familyGrace, udpBaseTimeout, defaultAnnounceTimeout)
	}
}
