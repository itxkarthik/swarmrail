package dht

import (
	"context"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/itxkarthik/swarmrail/internal/netaddr"
)

// Limits on one lookup.
const (
	alpha             = 3   // queries in flight (BEP 5)
	maxLookupQueries  = 200 // nodes asked in one lookup
	maxCandidates     = 64  // nearest nodes kept as candidates
	maxValuesPerReply = 100 // peers read from one reply
	maxPeersFound     = 500 // peers one lookup returns
)

type candState uint8

const (
	unasked candState = iota
	asked
	replied
	failedState
)

type candidate struct {
	node
	state candState
	token string // from a get_peers reply, for announce_peer
}

// lookup walks the DHT towards target (Kademlia's iterative lookup): it
// asks the nearest nodes it knows, alpha at a time, for nodes nearer
// still, until the k nearest it has heard of have all answered or failed.
// With getPeers it asks get_peers and gathers the peers found on the way.
// It returns those peers and the k nearest nodes that answered. It asks
// only IPv6 nodes, or only IPv4 ones (BEP 32).
func (s *Server) lookup(ctx context.Context, target ID, getPeers bool, seeds []node, v6 bool) ([]netip.AddrPort, []*candidate) {
	tb := s.t4
	if v6 {
		tb = s.t6
	}
	var cands []*candidate
	known := map[netip.AddrPort]bool{}
	add := func(n node) {
		if n.id == s.id || known[n.addr] || n.addr.Addr().Is6() != v6 {
			return
		}
		known[n.addr] = true
		i, _ := slices.BinarySearchFunc(cands, n.id, func(c *candidate, id ID) int {
			switch {
			case closer(target, c.id, id):
				return -1
			case closer(target, id, c.id):
				return 1
			}
			return 0
		})
		if i < maxCandidates {
			cands = slices.Insert(cands, i, &candidate{node: n})
			cands = cands[:min(len(cands), maxCandidates)]
		}
	}
	s.mu.Lock()
	start := tb.closest(target, k)
	s.mu.Unlock()
	for _, n := range append(start, seeds...) {
		add(n)
	}

	q, key := "find_node", "target"
	if getPeers {
		q, key = "get_peers", "info_hash"
	}
	type result struct {
		c   *candidate
		r   msg
		err error
	}
	results := make(chan result)
	var peers []netip.AddrPort
	found := map[netip.AddrPort]bool{}
	inflight, queries := 0, 0
	for {
		for inflight < alpha && queries < maxLookupQueries && ctx.Err() == nil {
			c := nextCandidate(cands)
			if c == nil {
				break
			}
			c.state = asked
			inflight++
			queries++
			go func() {
				r, err := s.query(ctx, c.addr, q, s.args(key, target))
				results <- result{c, r, err}
			}()
		}
		if inflight == 0 {
			break
		}
		res := <-results
		inflight--
		if res.err != nil {
			res.c.state = failedState
			continue
		}
		res.c.state, res.c.token = replied, res.r.str("token")
		for _, n := range s.nodesFrom(res.c.addr, res.r) {
			add(n)
		}
		if !getPeers {
			continue
		}
		for i, v := range res.r.list("values") {
			if i == maxValuesPerReply || len(peers) == maxPeersFound {
				break
			}
			if ap, ok := parsePeer(v); ok && !found[ap] && netaddr.Usable(res.c.addr.Addr(), ap.Addr()) {
				found[ap] = true
				peers = append(peers, ap)
			}
		}
	}
	var nearest []*candidate
	for _, c := range cands {
		if c.state == replied && len(nearest) < k {
			nearest = append(nearest, c)
		}
	}
	return peers, nearest
}

// nextCandidate is the nearest unasked candidate among the k nearest that
// have not failed; nil when those have all been asked.
func nextCandidate(cands []*candidate) *candidate {
	live := 0
	for _, c := range cands {
		if c.state == failedState {
			continue
		}
		if live++; live > k {
			return nil
		}
		if c.state == unasked {
			return c
		}
	}
	return nil
}

// lookupBoth runs a lookup in each address family we have a socket for,
// at once, and merges what they found.
func (s *Server) lookupBoth(ctx context.Context, target ID, getPeers bool, seeds []node) (peers []netip.AddrPort, nearest []*candidate) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, v6 := range []bool{false, true} {
		if v6 && s.conn6 == nil {
			continue
		}
		wg.Go(func() {
			p, n := s.lookup(ctx, target, getPeers, seeds, v6)
			mu.Lock()
			peers, nearest = append(peers, p...), append(nearest, n...)
			mu.Unlock()
		})
	}
	wg.Wait()
	return peers, nearest
}

// Peers looks up peers for the info-hash ih, once the node has joined the
// DHT, adding those announced to this node itself: when we are among the
// nodes nearest ih, peers announce to us, and the lookup never asks us.
// With port not 0 it also announces us to the nearest nodes
// (announce_peer), so others find us: on TCP port to IPv4 nodes and port6
// to IPv6 ones (0 means port), as a NAT may map only the IPv4 one.
// announced reports whether any of them took it.
func (s *Server) Peers(ctx context.Context, ih ID, port, port6 uint16) (peers []netip.AddrPort, announced bool) {
	select {
	case <-s.ready:
	case <-ctx.Done():
		return nil, false
	case <-s.closed:
		return nil, false
	}
	peers, nearest := s.lookupBoth(ctx, ih, true, nil)
	s.mu.Lock()
	peers = append(append(peers, s.store.get(ih, false, maxValues)...), s.store.get(ih, true, maxValues6)...)
	s.mu.Unlock()
	if port == 0 {
		return peers, false
	}
	var ok atomic.Bool
	var wg sync.WaitGroup
	for _, c := range nearest {
		if c.token == "" {
			continue
		}
		p := port
		if c.addr.Addr().Is6() && port6 != 0 {
			p = port6
		}
		wg.Go(func() {
			a := map[string]any{"info_hash": string(ih[:]), "port": int64(p), "token": c.token}
			if _, err := s.query(ctx, c.addr, "announce_peer", a); err == nil {
				ok.Store(true)
			}
		})
	}
	wg.Wait()
	return peers, ok.Load()
}
