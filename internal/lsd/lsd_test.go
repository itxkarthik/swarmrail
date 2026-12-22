package lsd

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

var ih = [20]byte{0xab, 0xcd, 1, 2, 3}

func hs(h ...[20]byte) [][20]byte { return h }

func one(h [20]byte) func() [][20]byte { return func() [][20]byte { return hs(h) } }

// One node announces every torrent it is given in one message (BEP 14
// allows several Infohash headers) and hands a neighbour's announce to
// the torrent it names.
func TestLSDManyHashes(t *testing.T) {
	a, b := [20]byte{0xa}, [20]byte{0xb}
	msg := encode("g", 6881, hs(a, b), "c")
	if got, err := parse(msg); err != nil || len(got.hashes) != 2 || got.hashes[0] != a || got.hashes[1] != b {
		t.Fatalf("announce of two torrents parsed as %+v (err %v)", got, err)
	}
	got := map[[20]byte][]netip.AddrPort{}
	n := newNode(Config{InfoHashes: func() [][20]byte { return hs(a, b) }, Port: 1,
		Peers: func(h [20]byte, p []netip.AddrPort) { got[h] = append(got[h], p...) }})
	n.setLocal([]netip.Prefix{netip.MustParsePrefix("192.168.1.0/24")})
	lan := netip.MustParseAddrPort("192.168.1.7:6771")
	n.handle(lan, encode("g", 6881, hs(b, [20]byte{0xc}), "x"))
	want := netip.MustParseAddrPort("192.168.1.7:6881")
	if len(got) != 1 || len(got[b]) != 1 || got[b][0] != want {
		t.Fatalf("peers by torrent %v, want only %v for b", got, want)
	}
}

func TestMessageRoundTrip(t *testing.T) {
	msg := encode("239.192.152.143:6771", 51413, hs(ih), "c00k1e")
	want := "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: 51413\r\nInfohash: abcd010203000000000000000000000000000000\r\ncookie: c00k1e\r\n\r\n\r\n"
	if string(msg) != want {
		t.Fatalf("message\n%q\nwant\n%q", msg, want)
	}
	a, err := parse(msg)
	if err != nil || a.port != 51413 || a.cookie != "c00k1e" || len(a.hashes) != 1 || a.hashes[0] != ih {
		t.Fatalf("parsed %+v (err %v)", a, err)
	}
}

func TestParseAcceptsOtherClients(t *testing.T) {
	// Header names in any case, bare \n, uppercase hex, several infohashes.
	other := [20]byte{9}
	msg := "BT-SEARCH * HTTP/1.1\nhost: 239.192.152.143:6771\nPORT: 6881\ninfohash: 0900000000000000000000000000000000000000\nInfohash: ABCD010203000000000000000000000000000000\n\n"
	a, err := parse([]byte(msg))
	if err != nil || a.port != 6881 || len(a.hashes) != 2 || a.hashes[0] != other || a.hashes[1] != ih {
		t.Fatalf("parsed %+v (err %v)", a, err)
	}
}

func TestParseRejects(t *testing.T) {
	for name, msg := range map[string]string{
		"other method": "M-SEARCH * HTTP/1.1\r\nPort: 6881\r\nInfohash: " + strings.Repeat("ab", 20) + "\r\n\r\n",
		"port zero":    "BT-SEARCH * HTTP/1.1\r\nPort: 0\r\nInfohash: " + strings.Repeat("ab", 20) + "\r\n\r\n",
		"port too big": "BT-SEARCH * HTTP/1.1\r\nPort: 65536\r\nInfohash: " + strings.Repeat("ab", 20) + "\r\n\r\n",
		"no port":      "BT-SEARCH * HTTP/1.1\r\nInfohash: " + strings.Repeat("ab", 20) + "\r\n\r\n",
		"short hash":   "BT-SEARCH * HTTP/1.1\r\nPort: 6881\r\nInfohash: abcd\r\n\r\n",
		"no hash":      "BT-SEARCH * HTTP/1.1\r\nPort: 6881\r\n\r\n",
	} {
		if a, err := parse([]byte(msg)); err == nil {
			t.Errorf("%s: parsed %+v, want an error", name, a)
		}
	}
}

func TestHandleFilters(t *testing.T) {
	var got []netip.AddrPort
	n := newNode(Config{InfoHashes: one(ih), Port: 1, Peers: func(_ [20]byte, p []netip.AddrPort) { got = append(got, p...) }})
	n.setLocal([]netip.Prefix{netip.MustParsePrefix("192.168.1.0/24"), netip.MustParsePrefix("fe80::/64")})
	lan := netip.MustParseAddrPort("192.168.1.7:6771")
	for name, c := range map[string]struct {
		src  netip.AddrPort
		msg  []byte
		want bool
	}{
		"neighbour":       {lan, encode("g", 6881, hs(ih), "x"), true},
		"link-local v6":   {netip.MustParseAddrPort("[fe80::1%wlan0]:6771"), encode("g", 6881, hs(ih), ""), true}, // the zone stays, to dial it
		"our own":         {lan, encode("g", 6881, hs(ih), n.cookie), false},
		"other torrent":   {lan, encode("g", 6881, hs([20]byte{1}), "x"), false},
		"off our network": {netip.MustParseAddrPort("203.0.113.9:6771"), encode("g", 6881, hs(ih), "x"), false},
		"other subnet":    {netip.MustParseAddrPort("192.168.2.7:6771"), encode("g", 6881, hs(ih), "x"), false},
		"garbage":         {lan, []byte("hello"), false},
	} {
		got = nil
		n.handle(c.src, c.msg)
		if want := netip.AddrPortFrom(c.src.Addr(), 6881); c.want != (len(got) == 1 && got[0] == want) || !c.want && len(got) != 0 {
			t.Errorf("%s: peers %v", name, got)
		}
	}
}

// Run announces to its group and turns a neighbour's announce into a peer.
// The group is a loopback address here: tests cannot rely on multicast.
func TestRunAnnouncesAndListens(t *testing.T) {
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	groupAddr := probe.LocalAddr().(*net.UDPAddr)
	// The node listens on its own loopback port; the probe plays the group.
	nodeAddr := make(chan *net.UDPAddr, 1)
	listenGroup = func(network string, _ *net.UDPAddr) (*net.UDPConn, error) {
		c, err := net.ListenUDP(network, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err == nil {
			nodeAddr <- c.LocalAddr().(*net.UDPAddr)
		}
		return c, err
	}
	groups = []group{{"udp4", groupAddr.String()}}
	t.Cleanup(func() { listenGroup, groups = listenMulticast, defaultGroups })

	peers := make(chan []netip.AddrPort, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		Run(ctx, Config{InfoHashes: one(ih), Port: 51413, Peers: func(_ [20]byte, p []netip.AddrPort) { peers <- p }})
		close(done)
	}()
	defer func() { cancel(); <-done }()

	probe.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 1500)
	n, _, err := probe.ReadFromUDP(buf)
	if err != nil {
		t.Fatal(err)
	}
	a, err := parse(buf[:n])
	if err != nil || a.port != 51413 || a.hashes[0] != ih {
		t.Fatalf("announce %q: %+v (err %v)", buf[:n], a, err)
	}
	if _, err := probe.WriteToUDP(encode(groupAddr.String(), 6881, hs(ih), "neighbour"), <-nodeAddr); err != nil {
		t.Fatal(err)
	}
	select {
	case p := <-peers:
		if want := netip.MustParseAddrPort("127.0.0.1:6881"); len(p) != 1 || p[0] != want {
			t.Fatalf("peers %v, want %v", p, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no peer from the neighbour's announce")
	}
}

func FuzzParse(f *testing.F) {
	f.Add(encode("239.192.152.143:6771", 6881, hs(ih), "c"))
	f.Add([]byte("BT-SEARCH * HTTP/1.1\nPort: 1\nInfohash: " + strings.Repeat("0", 40) + "\n"))
	f.Add([]byte("BT-SEARCH * HTTP/1.1\r\nPort: 99999\r\n"))
	f.Fuzz(func(t *testing.T, b []byte) {
		a, err := parse(b)
		if err == nil && (a.port == 0 || len(a.hashes) == 0) {
			t.Fatalf("accepted %+v", a)
		}
	})
}

// A torrent started after Run is announced when Wake says so, not at the
// next interval, but never sooner than minGap after the last announce.
func TestWakeAnnounces(t *testing.T) {
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	listenGroup = func(network string, _ *net.UDPAddr) (*net.UDPConn, error) {
		return net.ListenUDP(network, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	}
	groups = []group{{"udp4", probe.LocalAddr().String()}}
	oldGap := minGap
	minGap = 300 * time.Millisecond
	t.Cleanup(func() { listenGroup, groups, minGap = listenMulticast, defaultGroups, oldGap })

	var running atomic.Bool
	wake, done := make(chan struct{}, 1), make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		defer close(done)
		Run(ctx, Config{Port: 1, Wake: wake, Peers: func([20]byte, []netip.AddrPort) {}, InfoHashes: func() [][20]byte {
			if running.Load() {
				return hs(ih)
			}
			return nil
		}})
	}()
	defer func() { cancel(); <-done }()
	read := func() time.Time {
		t.Helper()
		probe.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, _, err := probe.ReadFromUDP(make([]byte, 1500)); err != nil {
			t.Fatalf("no announce after a wake: %v", err)
		}
		return time.Now()
	}
	time.Sleep(50 * time.Millisecond) // past the first, empty, round
	running.Store(true)
	wake <- struct{}{}
	first := read()
	wake <- struct{}{}
	if gap := read().Sub(first); gap < minGap*9/10 {
		t.Fatalf("announced again after %v, want at least %v", gap, minGap)
	}
}
