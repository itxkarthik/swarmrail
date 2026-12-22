package session

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
)

// Connection limits (#19): dials in flight at once, and open peer
// connections in total, inbound included.
const (
	maxDials = 32
	maxPeers = piece.MaxPeers
)

// DialFunc opens one outbound peer connection.
type DialFunc func(context.Context, netip.AddrPort) (*peer.PeerConnection, error)

// Swarm dials addresses from an AddrBook, at most maxDials at once and up
// to maxPeers open connections, and hands each connection to the manager
// as soon as its handshake completes.
type Swarm struct {
	book *AddrBook
	m    *piece.Manager
	dial DialFunc
	tick time.Duration // also re-checks the book on this interval

	wake chan struct{} // buffered 1: coalesces wake-ups

	mu       sync.Mutex
	inflight int
	watchers sync.WaitGroup
}

// NewSwarm returns a Swarm that is idle until Run.
func NewSwarm(book *AddrBook, m *piece.Manager, dial DialFunc) *Swarm {
	return &Swarm{book: book, m: m, dial: dial, tick: 5 * time.Second, wake: make(chan struct{}, 1)}
}

// Add records addresses heard from src and wakes the loop.
func (s *Swarm) Add(addrs []netip.AddrPort, src Source) {
	s.book.Add(addrs, src)
	s.signal()
}

func (s *Swarm) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Run dials until ctx ends, then returns once every dial in flight has
// returned. Connections already handed to the manager stay open; their
// addresses, and those of dials cut short, go back to the book due at
// once, so a later Run dials them again.
func (s *Swarm) Run(ctx context.Context) {
	var g errgroup.Group
	g.SetLimit(maxDials)
	defer func() { _ = g.Wait(); s.watchers.Wait() }()
	ticker := time.NewTicker(s.tick)
	defer ticker.Stop()
	for {
		s.fill(ctx, &g)
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-ticker.C:
		}
	}
}

// fill starts as many dials as both limits allow.
func (s *Swarm) fill(ctx context.Context, g *errgroup.Group) {
	s.mu.Lock()
	room := min(maxPeers-s.m.PeerCount()-s.inflight, maxDials-s.inflight)
	if room <= 0 {
		s.mu.Unlock()
		return
	}
	candidates := s.book.Candidates(room)
	s.inflight += len(candidates)
	s.mu.Unlock()
	for _, ap := range candidates {
		g.Go(func() error {
			s.dialOne(ctx, ap)
			return nil
		})
	}
}

func (s *Swarm) dialOne(ctx context.Context, ap netip.AddrPort) {
	defer func() {
		s.mu.Lock()
		s.inflight--
		s.mu.Unlock()
		s.signal() // a dial slot is free
	}()
	pc, err := s.dial(ctx, ap)
	switch {
	case ctx.Err() != nil: // our stop, not the peer's fault
		if pc != nil {
			pc.Close()
		}
		s.book.Release(ap)
	case errors.Is(err, peer.ErrSelfConnection):
		s.book.Ban(ap)
	case err != nil:
		s.book.Failed(ap)
	case s.m.AddPeers([]*peer.PeerConnection{pc}) == 1:
		s.book.Connected(ap)
		s.watchers.Go(func() { s.watch(ctx, ap, pc) })
	case s.m.PeerCount() >= maxPeers: // the cap filled during our dial
		s.book.Release(ap)
	default: // already connected another way: back off
		s.book.Failed(ap)
	}
}

// watch returns ap to the book when its connection closes.
func (s *Swarm) watch(ctx context.Context, ap netip.AddrPort, pc *peer.PeerConnection) {
	select {
	case <-pc.Done():
		s.book.Disconnected(ap)
		s.signal()
	case <-ctx.Done():
		s.book.Release(ap)
	}
}
