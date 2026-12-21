package dht

import (
	"context"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

func init() { maintenanceEvery = 300 * time.Millisecond } // re-bootstrap and refresh within a test

// testTransport binds addr4 (and addr6, when valid) itself, so test nodes
// can each have their own loopback IP, and feeds the node its datagrams.
type testTransport struct {
	c4, c6 *net.UDPConn
}

func (t *testTransport) WriteTo(b []byte, to netip.AddrPort) error {
	c := t.c4
	if !to.Addr().Is4() {
		c = t.c6
	}
	_, err := c.WriteToUDPAddrPort(b, to)
	return err
}

func (t *testTransport) Port() uint16 { return t.addr4().Port() }
func (t *testTransport) Has6() bool   { return t.c6 != nil }
func (t *testTransport) addr4() netip.AddrPort {
	return t.c4.LocalAddr().(*net.UDPAddr).AddrPort()
}

func (s *Server) addr4() netip.AddrPort { return s.tr.(*testTransport).addr4() }

// newServer is a node on its own sockets at addr4 and, if valid, addr6
// (port 0 there takes addr4's), read until the node closes.
func newServer(cfg Config, addr4, addr6 netip.AddrPort) (*Server, error) {
	c4, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(addr4))
	if err != nil {
		return nil, err
	}
	tr := &testTransport{c4: c4}
	if addr6.IsValid() {
		if addr6.Port() == 0 {
			addr6 = netip.AddrPortFrom(addr6.Addr(), tr.Port())
		}
		tr.c6, _ = net.ListenUDP("udp6", net.UDPAddrFromAddrPort(addr6))
	}
	s, err := New(cfg, tr)
	if err != nil {
		c4.Close()
		return nil, err
	}
	for _, c := range []*net.UDPConn{tr.c4, tr.c6} {
		if c == nil {
			continue
		}
		go func() { <-s.closed; c.Close() }()
		go func() {
			buf := make([]byte, 1500)
			for {
				n, from, err := c.ReadFromUDPAddrPort(buf)
				if err != nil {
					return
				}
				s.HandlePacket(buf[:n], netip.AddrPortFrom(from.Addr().Unmap(), from.Port()))
			}
		}()
	}
	return s, nil
}

// testNode starts a node on ip (one per IP: the table keeps one node per
// address), bootstrapping from boot when given.
func testNode(t *testing.T, ip string, boot ...string) *Server {
	t.Helper()
	s, err := newServer(Config{Bootstrap: boot}, netip.AddrPortFrom(netip.MustParseAddr(ip), 0), netip.AddrPort{})
	if err != nil {
		t.Skipf("cannot listen on %s: %v", ip, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return s
}

func testNetwork(t *testing.T, n int) []*Server {
	t.Helper()
	first := testNode(t, "127.0.0.2") // bootstraps from no one
	nodes := []*Server{first}
	boot := first.addr4().String()
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 1; i < n; i++ {
		wg.Go(func() {
			s := testNode(t, netip.AddrFrom4([4]byte{127, 0, 0, byte(2 + i)}).String(), boot)
			mu.Lock()
			nodes = append(nodes, s)
			mu.Unlock()
		})
	}
	wg.Wait()
	for _, s := range nodes {
		waitFor(t, "a populated table", func() bool { return s.Nodes() >= 3 })
	}
	return nodes
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// One node announces; another, which never talked to it, finds it.
func TestLookupFindsAnnouncedPeer(t *testing.T) {
	nodes := testNetwork(t, 24)
	ih := ID{0xab, 0xcd}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	seeder, leecher := nodes[5], nodes[17]
	if _, announced := seeder.Peers(ctx, ih, 7000, 0); !announced {
		t.Fatal("announce reached no node")
	}
	want := netip.AddrPortFrom(seeder.addr4().Addr(), 7000)
	if got, _ := leecher.Peers(ctx, ih, 0, 0); !slices.Contains(got, want) {
		t.Fatalf("lookup found %v, want %v", got, want)
	}
}

// rawClient sends hand-made KRPC datagrams to a node.
type rawClient struct {
	t    *testing.T
	conn *net.UDPConn
	to   netip.AddrPort
}

func newRawClient(t *testing.T, s *Server) *rawClient {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &rawClient{t: t, conn: conn, to: s.addr4()}
}

func (c *rawClient) send(b []byte) {
	if _, err := c.conn.WriteToUDPAddrPort(b, c.to); err != nil {
		c.t.Fatal(err)
	}
}

func (c *rawClient) query(q string, a map[string]any) {
	b, err := bencode.Marshal(map[string]any{"t": "aa", "y": "q", "q": q, "a": a})
	if err != nil {
		c.t.Fatal(err)
	}
	c.send(b)
}

// replies reads datagrams for wait and returns the replies and errors
// decoded, leaving out the node's own queries (it pings who queried it).
func (c *rawClient) replies(wait time.Duration) []msg {
	replies, _ := c.read(wait)
	return replies
}

// read returns the replies and errors, then the queries, sent to c in wait.
func (c *rawClient) read(wait time.Duration) (replies, queries []msg) {
	buf := make([]byte, 2048)
	_ = c.conn.SetReadDeadline(time.Now().Add(wait))
	for {
		n, err := c.conn.Read(buf)
		if err != nil {
			return replies, queries
		}
		m, err := decodeMsg(buf[:n])
		if err != nil {
			c.t.Fatalf("undecodable reply: %v", err)
		}
		if m.str("y") == "q" {
			queries = append(queries, m)
		} else {
			replies = append(replies, m)
		}
	}
}

var someID = string(make([]byte, 20))

func TestQueriesAreRateLimited(t *testing.T) {
	s := testNode(t, "127.0.0.2")
	c := newRawClient(t, s)
	for range 100 {
		c.query("ping", map[string]any{"id": someID})
	}
	if n := len(c.replies(300 * time.Millisecond)); n < 10 || n > queryBurst+2 {
		t.Fatalf("%d replies to 100 pings at once, want the burst of %d", n, queryBurst)
	}
}

// An unknown node that queries us gets one ping to see if it answers, not
// one per query: the source may be forged, and the pings aimed at someone.
func TestOnePingPerUnknownNode(t *testing.T) {
	s := testNode(t, "127.0.0.2")
	c := newRawClient(t, s)
	for range 10 {
		c.query("ping", map[string]any{"id": someID})
	}
	replies, queries := c.read(500 * time.Millisecond)
	if len(replies) != 10 || len(queries) != 1 || queries[0].str("q") != "ping" {
		t.Fatalf("%d replies and queries %v, want 10 replies and one ping", len(replies), queries)
	}
}

func TestBadQueries(t *testing.T) {
	s := testNode(t, "127.0.0.2")
	c := newRawClient(t, s)
	errorCode := func(m msg) int64 {
		e, _ := m["e"].([]any)
		if len(e) == 0 {
			return 0
		}
		code, _ := e[0].(int64)
		return code
	}
	c.query("ping", map[string]any{"id": "short"})
	c.query("frobnicate", map[string]any{"id": someID})
	c.query("get_peers", map[string]any{"id": someID, "info_hash": "short"})
	got := c.replies(300 * time.Millisecond)
	if len(got) != 3 || errorCode(got[0]) != 203 || errorCode(got[1]) != 204 || errorCode(got[2]) != 203 {
		t.Fatalf("replies %v, want errors 203, 204, 203", got)
	}
	c.send(paddedPing(t, maxDatagram+1)) // a valid ping, but too large
	c.send([]byte("not bencode"))
	if got := c.replies(200 * time.Millisecond); len(got) != 0 {
		t.Fatalf("replied to garbage: %v", got)
	}
}

// paddedPing is a valid ping query of exactly size bytes.
func paddedPing(t *testing.T, size int) []byte {
	t.Helper()
	ping := func(pad int) []byte {
		b, err := bencode.Marshal(map[string]any{"t": "aa", "y": "q", "q": "ping", "a": map[string]any{"id": someID, "pad": strings.Repeat("x", pad)}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	for pad := size - len(ping(0)) - 4; pad <= size; pad++ { // the pad's length prefix takes a few bytes
		if b := ping(pad); len(b) == size {
			return b
		}
	}
	t.Fatalf("no ping of %d bytes", size)
	return nil
}

func TestLargestDatagramAnswered(t *testing.T) {
	s := testNode(t, "127.0.0.2")
	c := newRawClient(t, s)
	c.send(paddedPing(t, maxDatagram))
	if got := c.replies(200 * time.Millisecond); len(got) != 1 {
		t.Fatalf("%d replies to a %d-byte ping", len(got), maxDatagram)
	}
}

// A node on the internet gets no LAN or loopback nodes from us, and we
// take none from it.
func TestNodesKeptFromPublicAskers(t *testing.T) {
	s, err := newServer(Config{}, netip.MustParseAddrPort("127.0.0.1:0"), netip.AddrPort{})
	if err != nil {
		t.Skip(err)
	}
	defer s.close()
	public := node{id: ID{1}, addr: addr("198.51.100.1:6881")}
	lan := []node{{id: ID{2}, addr: addr("10.0.0.1:6881")}, {id: ID{3}, addr: addr("127.0.0.5:6881")}}
	for _, n := range append([]node{public}, lan...) {
		s.t4.seen(n, time.Now())
	}
	asker := addr("203.0.113.9:6881")
	r := map[string]any{}
	s.addNodes(r, ID{}, msg{}, asker)
	if got := parseNodes(r["nodes"].(string), false); len(got) != 1 || got[0] != public {
		t.Fatalf("told a public node about %v", got)
	}
	reply := msg{"nodes": string(appendNodes(nil, append([]node{public}, lan...), false))}
	if got := s.nodesFrom(asker, reply); len(got) != 1 || got[0] != public {
		t.Fatalf("took %v from a public node", got)
	}
}

func TestAnnounceNeedsToken(t *testing.T) {
	s := testNode(t, "127.0.0.2")
	c := newRawClient(t, s)
	ih := string(make([]byte, 20))
	c.query("announce_peer", map[string]any{"id": someID, "info_hash": ih, "port": int64(7000), "token": "forged"})
	if got := c.replies(200 * time.Millisecond); len(got) != 1 || got[0].str("y") != "e" {
		t.Fatalf("forged token: %v", got)
	}
	c.query("get_peers", map[string]any{"id": someID, "info_hash": ih})
	got := c.replies(200 * time.Millisecond)
	if len(got) != 1 {
		t.Fatalf("get_peers: %v", got)
	}
	c.query("announce_peer", map[string]any{"id": someID, "info_hash": ih, "port": int64(7000), "token": got[0].dict("r").str("token")})
	if got := c.replies(200 * time.Millisecond); len(got) != 1 || got[0].str("y") != "r" {
		t.Fatalf("real token: %v", got)
	}
	s.mu.Lock()
	peers := s.store.get(ID{}, false, 10)
	s.mu.Unlock()
	if len(peers) != 1 || peers[0] != netip.MustParseAddrPort("127.0.0.1:7000") {
		t.Fatalf("stored %v", peers)
	}
	if got, _ := s.Peers(t.Context(), ID{}, 0, 0); !slices.Equal(got, peers) {
		t.Fatalf("Peers = %v, want the peer announced to this node, %v", got, peers)
	}
}

// The node ID and good nodes survive a restart.
func TestStateSavedAndLoaded(t *testing.T) {
	boot := testNode(t, "127.0.0.2")
	path := filepath.Join(t.TempDir(), "dht.dat")
	cfg := Config{Bootstrap: []string{boot.addr4().String()}, StatePath: path}
	s, err := newServer(cfg, netip.MustParseAddrPort("127.0.0.3:0"), netip.AddrPort{})
	if err != nil {
		t.Skip(err)
	}
	other := testNode(t, "127.0.0.4", boot.addr4().String())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	s.AddNode(other.addr4())
	waitFor(t, "the pinged node in the table", func() bool { return s.Nodes() >= 1 })
	cancel()
	<-done
	again, err := newServer(cfg, netip.MustParseAddrPort("127.0.0.3:0"), netip.AddrPort{})
	if err != nil {
		t.Fatal(err)
	}
	defer again.close()
	if again.id != s.id || len(again.saved) == 0 {
		t.Fatalf("restart: same ID %v, %d saved nodes", again.id == s.id, len(again.saved))
	}
}

// A run stopped before it heard from anyone keeps the nodes saved before.
func TestStateKeptWhenStoppedEarly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dht.dat")
	saved := node{id: ID{9}, addr: addr("192.0.2.9:6881")}
	b, _ := bencode.Marshal(map[string]any{"id": string(someID), "nodes": string(appendNodes(nil, []node{saved}, false))})
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := newServer(Config{StatePath: path}, netip.MustParseAddrPort("127.0.0.3:0"), netip.AddrPort{})
	if err != nil {
		t.Skip(err)
	}
	s.close()
	s.save()
	if _, nodes, _ := loadState(path); !slices.Equal(nodes, []node{saved}) {
		t.Fatalf("saved %v, want %v", nodes, saved)
	}
}

// BEP 43: a read-only node sets "ro" at the top of its query and is not
// pinged, as it would not answer.
func TestReadOnlyNodesNotPinged(t *testing.T) {
	s := testNode(t, "127.0.0.2")
	c := newRawClient(t, s)
	b, _ := bencode.Marshal(map[string]any{"t": "aa", "y": "q", "q": "ping", "ro": int64(1), "a": map[string]any{"id": someID}})
	c.send(b)
	if replies, queries := c.read(500 * time.Millisecond); len(replies) != 1 || len(queries) != 0 {
		t.Fatalf("%d replies, queries %v: want a reply and no ping", len(replies), queries)
	}
}

// BEP 32: a lookup stays in one address family, so IPv4 nodes, being
// more, never crowd the IPv6 ones out of it.
func TestLookupStaysInFamily(t *testing.T) {
	s, err := newServer(Config{}, netip.MustParseAddrPort("127.0.0.2:0"), netip.MustParseAddrPort("[::1]:0"))
	if err != nil || !s.tr.Has6() {
		t.Skip("no IPv6 loopback")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	other := testNode(t, "127.0.0.3")
	seed := []node{{id: other.id, addr: other.addr4()}}
	if _, nearest := s.lookup(t.Context(), ID{}, false, seed, true); len(nearest) != 0 {
		t.Fatalf("IPv6 lookup asked IPv4 nodes: %v", nearest)
	}
	if _, nearest := s.lookup(t.Context(), ID{}, false, seed, false); len(nearest) != 1 {
		t.Fatalf("IPv4 lookup reached %d nodes, want 1", len(nearest))
	}
}

func FuzzHandle(f *testing.F) {
	f.Add([]byte("d1:ad2:id20:aaaaaaaaaaaaaaaaaaaa6:target20:bbbbbbbbbbbbbbbbbbbbe1:q9:find_node1:t2:aa1:y1:qe"))
	f.Add([]byte("d1:rd2:id20:aaaaaaaaaaaaaaaaaaaa5:nodes26:bbbbbbbbbbbbbbbbbbbbccccdde1:t2:aa1:y1:re"))
	s, err := newServer(Config{}, netip.MustParseAddrPort("127.0.0.1:0"), netip.AddrPort{})
	if err != nil {
		f.Skip(err)
	}
	defer s.close()
	from := netip.MustParseAddrPort("127.0.0.1:9") // discard
	f.Fuzz(func(t *testing.T, b []byte) {
		s.HandlePacket(b, from)
	})
}

// IPv6 nodes are told port6: a router maps only the IPv4 port.
func TestAnnounceUsesPort6OverIPv6(t *testing.T) {
	start := func(ip string) *Server {
		s, err := newServer(Config{}, netip.AddrPortFrom(netip.MustParseAddr(ip), 0), netip.MustParseAddrPort("[::1]:0"))
		if err != nil || !s.tr.Has6() {
			t.Skip("no IPv6 loopback")
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { s.Run(ctx); close(done) }()
		t.Cleanup(func() { cancel(); <-done })
		return s
	}
	s, other := start("127.0.0.2"), start("127.0.0.3")
	s.AddNode(netip.AddrPortFrom(netip.IPv6Loopback(), other.Port()))
	waitFor(t, "the IPv6 node in the table", func() bool { return s.Nodes() == 1 })
	ih := ID{7}
	if _, ok := s.Peers(t.Context(), ih, 51413, 6881); !ok {
		t.Fatal("announce not taken")
	}
	other.mu.Lock()
	got := other.store.get(ih, true, maxValues6)
	other.mu.Unlock()
	if want := netip.AddrPortFrom(netip.IPv6Loopback(), 6881); !slices.Equal(got, []netip.AddrPort{want}) {
		t.Fatalf("stored %v, want %v", got, want)
	}
}

// A uTP datagram on the shared socket is not the DHT's: no reply, no panic.
func TestDHTIgnoresNonBencode(t *testing.T) {
	s := testNode(t, "127.0.0.2")
	c := newRawClient(t, s)
	b := make([]byte, 20)
	b[0] = 0x41 // uTP SYN, version 1
	s.HandlePacket(b, c.conn.LocalAddr().(*net.UDPAddr).AddrPort())
	if replies, queries := c.read(200 * time.Millisecond); len(replies)+len(queries) != 0 {
		t.Fatalf("answered a uTP packet: %v %v", replies, queries)
	}
	if IsPacket(b) || !IsPacket([]byte("d1:ae")) {
		t.Fatal("IsPacket misjudges")
	}
}
