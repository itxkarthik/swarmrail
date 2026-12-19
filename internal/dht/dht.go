// Package dht is a node of the BitTorrent DHT (BEP 5) over IPv4 and IPv6
// (BEP 32): it finds peers for an info-hash without a tracker and tells
// other nodes about us.
package dht

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/netaddr"
)

// Limits on what other nodes send us and on what we send them.
const (
	maxDatagram  = 1500 // larger datagrams are dropped unread
	maxTxID      = 16   // bytes of a transaction ID we echo back
	queryTimeout = 2 * time.Second
	maxInFlight  = 64 // our queries waiting for a reply
	maxPings     = 16 // pings to unknown nodes at once
	queryRate    = 5  // queries a second from one IP, after a burst of
	queryBurst   = 20
	globalRate   = 500   // queries a second from everyone
	maxLimited   = 10000 // IPs the rate limiter tracks before it starts over
	maxValues6   = 30    // IPv6 peers in a reply: keeps it under the 1280-byte IPv6 MTU
	maxSaved     = 200   // nodes per family kept between runs
	maxStateFile = 64 << 10
)

// maintenanceEvery is how often the table is checked and refreshed.
var maintenanceEvery = time.Minute

// DefaultBootstrap are well-known nodes to join the DHT through.
var DefaultBootstrap = []string{
	"router.bittorrent.com:6881",
	"router.utorrent.com:6881",
	"dht.transmissionbt.com:6881",
	"dht.libtorrent.org:25401",
}

// Config sets up a Server.
type Config struct {
	Port int // UDP port, for IPv4 and IPv6 alike; 0 picks one
	// StatePath keeps our node ID and good nodes between runs; "" keeps
	// nothing.
	StatePath string
	// Bootstrap are host:port of nodes to join through when the table is
	// nearly empty; nil joins through none (DefaultBootstrap is the usual
	// choice).
	Bootstrap []string
	Logger    *slog.Logger
}

// Server is a DHT node. Run must be running for its lookups to get
// replies.
type Server struct {
	cfg          Config
	id           ID
	conn4, conn6 *net.UDPConn // conn6 is nil without IPv6
	saved        []node       // from the state file: where to start
	slots        chan struct{}
	closed       chan struct{}
	ready        chan struct{} // closed once the first bootstrap is done
	closeOnce    sync.Once

	mu      sync.Mutex
	t4, t6  *table
	store   *peerStore
	tokens  *tokens
	pending map[txKey]chan msg
	limits  map[netip.Addr]*rateBucket
	global  rateBucket
	routers map[netip.AddrPort]bool // bootstrap nodes: asked, never put in the table
	pinging map[netip.AddrPort]bool // AddNode pings under way: one per address
}

type txKey struct {
	addr netip.AddrPort
	t    string
}

// New listens on cfg.Port over UDP, IPv4 and, where the machine has it,
// IPv6.
func New(cfg Config) (*Server, error) {
	port := uint16(cfg.Port)
	return newServer(cfg, netip.AddrPortFrom(netip.IPv4Unspecified(), port), netip.AddrPortFrom(netip.IPv6Unspecified(), port))
}

// newServer listens on addr4, and on addr6 if it is valid; addr6 with port
// 0 takes addr4's port.
func newServer(cfg Config, addr4, addr6 netip.AddrPort) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	conn4, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(addr4))
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg: cfg, conn4: conn4,
		slots: make(chan struct{}, maxInFlight), closed: make(chan struct{}), ready: make(chan struct{}),
		store: newPeerStore(), tokens: newTokens(time.Now()),
		pending: map[txKey]chan msg{}, limits: map[netip.Addr]*rateBucket{}, routers: map[netip.AddrPort]bool{},
		pinging: map[netip.AddrPort]bool{},
	}
	if addr6.IsValid() {
		if addr6.Port() == 0 {
			addr6 = netip.AddrPortFrom(addr6.Addr(), s.Port())
		}
		if s.conn6, err = net.ListenUDP("udp6", net.UDPAddrFromAddrPort(addr6)); err != nil {
			cfg.Logger.Info("DHT over IPv4 only", "err", err)
		}
	}
	var ok bool
	if s.id, s.saved, ok = loadState(cfg.StatePath); !ok {
		_, _ = rand.Read(s.id[:])
	}
	s.t4, s.t6 = newTable(s.id), newTable(s.id)
	return s, nil
}

// Port is the UDP port the node listens on.
func (s *Server) Port() uint16 { return s.addr4().Port() }

func (s *Server) addr4() netip.AddrPort { return s.conn4.LocalAddr().(*net.UDPAddr).AddrPort() }

// Nodes is how many nodes the routing tables hold.
func (s *Server) Nodes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.t4.len() + s.t6.len()
}

func (s *Server) close() {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.conn4.Close()
		if s.conn6 != nil {
			s.conn6.Close()
		}
	})
}

func (s *Server) connFor(addr netip.AddrPort) *net.UDPConn {
	if addr.Addr().Is4() {
		return s.conn4
	}
	return s.conn6
}

func (s *Server) table(addr netip.AddrPort) *table {
	if addr.Addr().Is4() {
		return s.t4
	}
	return s.t6
}

// Run answers queries and keeps the routing table fresh until ctx ends,
// then closes the sockets and saves the state.
func (s *Server) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { s.read(s.conn4) })
	if s.conn6 != nil {
		wg.Go(func() { s.read(s.conn6) })
	}
	stop := context.AfterFunc(ctx, s.close)
	defer stop()
	s.bootstrap(ctx)
	close(s.ready) // lookups may start; the far buckets fill meanwhile
	s.refresh(ctx, 160)
	tick := time.NewTicker(maintenanceEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			s.save()
			return
		case <-tick.C:
			s.maintain(ctx)
		}
	}
}

func (s *Server) read(conn *net.UDPConn) {
	buf := make([]byte, maxDatagram+1)
	for {
		n, from, err := conn.ReadFromUDPAddrPort(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil || n > maxDatagram {
			continue // e.g. an ICMP error for an earlier send (Windows)
		}
		s.handle(conn, buf[:n], netip.AddrPortFrom(from.Addr().Unmap(), from.Port()))
	}
}

// handle takes one datagram from the network.
func (s *Server) handle(conn *net.UDPConn, b []byte, from netip.AddrPort) {
	if from.Port() == 0 {
		return
	}
	m, err := decodeMsg(b)
	if err != nil {
		return
	}
	t := m.str("t")
	if t == "" || len(t) > maxTxID {
		return
	}
	switch m.str("y") {
	case "r", "e":
		s.mu.Lock()
		ch := s.pending[txKey{from, t}]
		s.mu.Unlock()
		if ch != nil {
			select {
			case ch <- m:
			default: // already answered
			}
		}
	case "q":
		if s.allow(from.Addr(), time.Now()) {
			s.answer(conn, from, t, m)
		}
	}
}

// KRPC error codes (BEP 5).
const (
	errProtocol      = 203
	errMethodUnknown = 204
)

// answer replies to a query.
func (s *Server) answer(conn *net.UDPConn, from netip.AddrPort, t string, m msg) {
	a := m.dict("a")
	id, ok := a.id("id")
	if !ok {
		s.send(conn, from, map[string]any{"t": t, "y": "e", "e": []any{int64(errProtocol), "missing id"}})
		return
	}
	r := map[string]any{"id": string(s.id[:])}
	fail := func(code int, text string) {
		s.send(conn, from, map[string]any{"t": t, "y": "e", "e": []any{int64(code), text}})
	}
	switch m.str("q") {
	case "ping":
	case "find_node":
		target, ok := a.id("target")
		if !ok {
			fail(errProtocol, "bad target")
			return
		}
		s.addNodes(r, target, a, from)
	case "get_peers":
		ih, ok := a.id("info_hash")
		if !ok {
			fail(errProtocol, "bad info_hash")
			return
		}
		limit := maxValues
		if from.Addr().Is6() {
			limit = maxValues6
		}
		s.mu.Lock()
		r["token"] = s.tokens.make(from.Addr())
		peers := s.store.get(ih, from.Addr().Is6(), limit)
		s.mu.Unlock()
		var values []any
		for _, p := range peers {
			if netaddr.Usable(from.Addr(), p.Addr()) {
				values = append(values, string(appendPeer(nil, p)))
			}
		}
		if len(values) > 0 {
			r["values"] = values
		}
		s.addNodes(r, ih, a, from)
	case "announce_peer":
		ih, ok := a.id("info_hash")
		port, _ := a.int("port")
		if implied, _ := a.int("implied_port"); implied != 0 {
			port = int64(from.Port())
		}
		if !ok || port < 1 || port > 65535 {
			fail(errProtocol, "bad info_hash or port")
			return
		}
		s.mu.Lock()
		valid := s.tokens.valid(a.str("token"), from.Addr())
		if valid {
			s.store.add(ih, netip.AddrPortFrom(from.Addr(), uint16(port)), time.Now())
		}
		s.mu.Unlock()
		if !valid {
			fail(errProtocol, "bad token")
			return
		}
	default:
		fail(errMethodUnknown, "method unknown")
		return
	}
	s.send(conn, from, map[string]any{"t": t, "y": "r", "r": r})
	if ro, _ := m.int("ro"); ro != 1 { // BEP 43: read-only nodes take no queries
		s.consider(node{id: id, addr: from})
	}
}

// addNodes puts the nodes nearest target into reply r, of the families the
// query wants (BEP 32), or else of the family it came over. Nodes the
// asker could not use (a LAN address, to someone outside the LAN) are left
// out.
func (s *Server) addNodes(r map[string]any, target ID, a msg, from netip.AddrPort) {
	want4, want6 := from.Addr().Is4(), from.Addr().Is6()
	if want := a.list("want"); len(want) > 0 {
		want4, want6 = slices.Contains(want, "n4"), slices.Contains(want, "n6")
	}
	hidden := func(n node) bool { return !netaddr.Usable(from.Addr(), n.addr.Addr()) }
	s.mu.Lock()
	defer s.mu.Unlock()
	if want4 {
		r["nodes"] = string(appendNodes(nil, slices.DeleteFunc(s.t4.closest(target, k), hidden), false))
	}
	if want6 {
		r["nodes6"] = string(appendNodes(nil, slices.DeleteFunc(s.t6.closest(target, k), hidden), true))
	}
}

func (s *Server) send(conn *net.UDPConn, to netip.AddrPort, v map[string]any) {
	b, err := bencode.Marshal(v)
	if err == nil && conn != nil {
		_, _ = conn.WriteToUDPAddrPort(b, to)
	}
}

// rateBucket is a token bucket: up to burst at once, then rate a second.
type rateBucket struct {
	tokens float64
	last   time.Time
}

func (b *rateBucket) take(now time.Time, rate, burst float64) bool {
	if b.last.IsZero() {
		b.tokens = burst
	} else {
		b.tokens = min(burst, b.tokens+now.Sub(b.last).Seconds()*rate)
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// allow reports whether a query from ip is answered: queries past the
// limits are dropped silently, so a flood gets nothing to amplify.
func (s *Server) allow(ip netip.Addr, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.limits[ip]
	if b == nil {
		if len(s.limits) >= maxLimited {
			clear(s.limits) // shortcut: forgets everyone's history; fine at this size
		}
		b = &rateBucket{}
		s.limits[ip] = b
	}
	return b.take(now, queryRate, queryBurst) && s.global.take(now, globalRate, globalRate)
}

// consider pings a node that queried us, if it would get a place in the
// table: only its reply puts it there, so a forged source address cannot.
func (s *Server) consider(n node) {
	s.mu.Lock()
	ok := !s.routers[n.addr] && s.table(n.addr).wouldAdd(n)
	s.mu.Unlock()
	if ok {
		s.AddNode(n.addr)
	}
}

// AddNode pings the node at addr, which joins the table if it answers: for
// a peer's PORT message (BEP 5). It does not block. It drops the ping when
// one to addr is under way, so queries with a forged source cannot aim a
// stream of pings at someone, or when too many are.
func (s *Server) AddNode(addr netip.AddrPort) {
	addr = netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port())
	if addr.Port() == 0 || s.connFor(addr) == nil {
		return
	}
	s.mu.Lock()
	busy := s.pinging[addr] || len(s.pinging) >= maxPings
	if !busy {
		s.pinging[addr] = true
	}
	s.mu.Unlock()
	if busy {
		return
	}
	go func() {
		defer func() {
			s.mu.Lock()
			delete(s.pinging, addr)
			s.mu.Unlock()
		}()
		_, _ = s.query(context.Background(), addr, "ping", map[string]any{})
	}()
}

var (
	errNoSocket = errors.New("no socket for this address family")
	errTimeout  = errors.New("DHT query timed out")
	errBadReply = errors.New("DHT reply without a node ID")
)

// query sends a query to addr and returns the reply's "r" dictionary. A
// reply adds the node to the table; a timeout counts against it.
func (s *Server) query(ctx context.Context, to netip.AddrPort, q string, a map[string]any) (msg, error) {
	conn := s.connFor(to)
	if conn == nil {
		return nil, errNoSocket
	}
	select {
	case s.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.closed:
		return nil, net.ErrClosed
	}
	defer func() { <-s.slots }()
	a["id"] = string(s.id[:])
	ch := make(chan msg, 1)
	var key txKey
	s.mu.Lock()
	for {
		var t [2]byte
		_, _ = rand.Read(t[:])
		if key = (txKey{to, string(t[:])}); s.pending[key] == nil {
			break
		}
	}
	s.pending[key] = ch
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.pending, key)
		s.mu.Unlock()
	}()
	b, err := bencode.Marshal(map[string]any{"t": key.t, "y": "q", "q": q, "a": a})
	if err != nil {
		return nil, err
	}
	if _, err := conn.WriteToUDPAddrPort(b, to); err != nil {
		return nil, err
	}
	timer := time.NewTimer(queryTimeout)
	defer timer.Stop()
	select {
	case m := <-ch:
		if m.str("y") == "e" {
			return nil, fmt.Errorf("DHT error reply %v", m["e"])
		}
		r := m.dict("r")
		id, ok := r.id("id")
		if !ok {
			return nil, errBadReply
		}
		s.mu.Lock()
		if !s.routers[to] {
			s.table(to).seen(node{id: id, addr: to}, time.Now())
		}
		s.mu.Unlock()
		return r, nil
	case <-timer.C:
		s.mu.Lock()
		s.table(to).failed(to)
		s.mu.Unlock()
		return nil, errTimeout
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.closed:
		return nil, net.ErrClosed
	}
}

// nodesFrom returns the nodes in reply r from the node at from that we may
// contact: not ourselves, and on an address from could know about.
func (s *Server) nodesFrom(from netip.AddrPort, r msg) []node {
	ns := append(parseNodes(r.str("nodes"), false), parseNodes(r.str("nodes6"), true)...)
	return slices.DeleteFunc(ns, func(n node) bool {
		return n.id == s.id || !netaddr.Usable(from.Addr(), n.addr.Addr()) || s.connFor(n.addr) == nil
	})
}

// bootstrap joins the DHT: it asks the bootstrap nodes for nodes near our
// ID, then looks our ID up from them and the saved nodes.
func (s *Server) bootstrap(ctx context.Context) {
	seeds := slices.Clone(s.saved)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, hostPort := range s.cfg.Bootstrap {
		for _, ap := range s.resolve(ctx, hostPort) {
			s.mu.Lock()
			s.routers[ap] = true
			s.mu.Unlock()
			wg.Go(func() {
				r, err := s.query(ctx, ap, "find_node", s.args("target", s.id))
				if err != nil {
					return
				}
				mu.Lock()
				seeds = append(seeds, s.nodesFrom(ap, r)...)
				mu.Unlock()
			})
		}
	}
	wg.Wait()
	s.lookupBoth(ctx, s.id, false, seeds)
}

// refresh looks up a random ID in each of up to n stale buckets, one
// lookup at a time.
func (s *Server) refresh(ctx context.Context, n int) {
	type target struct {
		id ID
		v6 bool
	}
	now := time.Now()
	var targets []target
	s.mu.Lock()
	for _, i := range s.t4.stale(now, n) {
		targets = append(targets, target{randomIDIn(s.id, i), false})
	}
	for _, i := range s.t6.stale(now, n) {
		targets = append(targets, target{randomIDIn(s.id, i), true})
	}
	s.mu.Unlock()
	for _, t := range targets {
		if ctx.Err() != nil {
			return
		}
		s.lookup(ctx, t.id, false, nil, t.v6)
	}
}

// resolve returns the first address of each family we have a socket for.
func (s *Server) resolve(ctx context.Context, hostPort string) []netip.AddrPort {
	host, portText, err := net.SplitHostPort(hostPort)
	if err != nil {
		return nil
	}
	port, err := net.DefaultResolver.LookupPort(ctx, "udp", portText)
	if err != nil || port == 0 {
		return nil
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		s.cfg.Logger.Debug("cannot resolve DHT bootstrap node", "host", host, "err", err)
		return nil
	}
	var out []netip.AddrPort
	var have4, have6 bool
	for _, ip := range ips {
		ap := netip.AddrPortFrom(ip.Unmap(), uint16(port))
		if is4 := ap.Addr().Is4(); is4 && !have4 || !is4 && !have6 && s.conn6 != nil {
			out = append(out, ap)
			have4, have6 = have4 || is4, have6 || !is4
		}
	}
	return out
}

// args are a query's arguments with target or info_hash, asking for both
// families' nodes where we have both sockets.
func (s *Server) args(key string, id ID) map[string]any {
	a := map[string]any{key: string(id[:])}
	if s.conn6 != nil {
		a["want"] = []any{"n4", "n6"}
	}
	return a
}

// maintain runs every maintenanceEvery: rotates tokens, forgets old peers,
// pings nodes gone quiet, refreshes idle buckets, and joins again when the
// table has run dry.
func (s *Server) maintain(ctx context.Context) {
	now := time.Now()
	s.mu.Lock()
	s.tokens.rotate(now)
	s.store.expire(now)
	empty := len(s.t4.closest(s.id, k))+len(s.t6.closest(s.id, k)) < k // good nodes only
	quiet := append(s.t4.questionable(now, maxPings/2), s.t6.questionable(now, maxPings/2)...)
	s.mu.Unlock()
	for _, n := range quiet {
		s.AddNode(n.addr)
	}
	n := 2
	if empty {
		s.bootstrap(ctx)
		n = 160 // fill the table again now, not two buckets a minute
	}
	s.refresh(ctx, n)
}

// save writes our ID and the nodes nearest it to cfg.StatePath, best
// effort.
func (s *Server) save() {
	if s.cfg.StatePath == "" {
		return
	}
	s.mu.Lock()
	n4, n6 := s.t4.closest(s.id, maxSaved), s.t6.closest(s.id, maxSaved)
	s.mu.Unlock()
	// A run that ended before its table filled keeps last run's nodes.
	for _, n := range s.saved {
		ns := &n4
		if n.addr.Addr().Is6() {
			ns = &n6
		}
		if len(*ns) < maxSaved && !slices.ContainsFunc(*ns, func(m node) bool { return m.id == n.id || m.addr.Addr() == n.addr.Addr() }) {
			*ns = append(*ns, n)
		}
	}
	b, err := bencode.Marshal(map[string]any{
		"id": string(s.id[:]), "nodes": string(appendNodes(nil, n4, false)), "nodes6": string(appendNodes(nil, n6, true)),
	})
	if err == nil {
		err = os.MkdirAll(filepath.Dir(s.cfg.StatePath), 0o700)
	}
	tmp := s.cfg.StatePath + ".tmp"
	if err == nil {
		err = os.WriteFile(tmp, b, 0o600)
	}
	if err == nil {
		err = os.Rename(tmp, s.cfg.StatePath)
	}
	if err != nil {
		s.cfg.Logger.Debug("could not save DHT state", "err", err)
	}
}

func loadState(path string) (ID, []node, bool) {
	if path == "" {
		return ID{}, nil, false
	}
	f, err := os.Open(path)
	if err != nil {
		return ID{}, nil, false
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxStateFile+1))
	if err != nil || len(b) > maxStateFile {
		return ID{}, nil, false
	}
	m, err := decodeMsg(b)
	if err != nil {
		return ID{}, nil, false
	}
	id, ok := m.id("id")
	nodes := append(parseNodes(m.str("nodes"), false), parseNodes(m.str("nodes6"), true)...)
	return id, nodes, ok
}
