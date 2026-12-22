package session

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

func swarmTorrent() *torrent.TorrentFile {
	return &torrent.TorrentFile{Name: "s", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
}

func addrN(i int) netip.AddrPort {
	return netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 1, byte(i >> 8), byte(i)}), 6881)
}

func addrList(n int) []netip.AddrPort {
	out := make([]netip.AddrPort, n)
	for i := range out {
		out[i] = addrN(i)
	}
	return out
}

// pipeConn returns a live connection whose peer ID is unique per address.
func pipeConn(t *testing.T, ap netip.AddrPort) *peer.PeerConnection {
	t.Helper()
	client, server := net.Pipe()
	var id [20]byte
	copy(id[:], ap.String())
	pc := peer.NewPeerConnection(client, id)
	t.Cleanup(func() { pc.Close(); server.Close() })
	return pc
}

func newTestSwarm(t *testing.T, dial DialFunc) (*Swarm, *piece.Manager, *fakeClock) {
	t.Helper()
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	m := piece.NewManager(swarmTorrent(), nil)
	s := NewSwarm(NewAddrBook(clock.now), m, dial)
	s.tick = 10 * time.Millisecond
	return s, m, clock
}

// runSwarm starts s.Run and returns a function that cancels it and waits.
func runSwarm(t *testing.T, s *Swarm) (cancel func()) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	var once atomic.Bool
	cancel = func() {
		if once.CompareAndSwap(false, true) {
			stop()
			<-done
		}
	}
	t.Cleanup(cancel)
	return cancel
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestSwarmCapsConcurrentDials(t *testing.T) {
	var current, peak atomic.Int32
	release := make(chan struct{})
	s, _, _ := newTestSwarm(t, func(ctx context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		n := current.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
		current.Add(-1)
		return nil, errors.New("refused")
	})
	s.Add(addrList(200), SourceTracker)
	runSwarm(t, s)
	eventually(t, "32 dials in flight", func() bool { return peak.Load() == maxDials })
	time.Sleep(50 * time.Millisecond) // several ticks: still capped
	if p := peak.Load(); p != maxDials {
		t.Fatalf("peak in-flight dials = %d, want %d", p, maxDials)
	}
	close(release)
}

func TestSwarmHandsOffConnectionsAsTheyComplete(t *testing.T) {
	s, m, _ := newTestSwarm(t, func(ctx context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		if ap == addrN(0) {
			return pipeConn(t, ap), nil
		}
		<-ctx.Done() // the slow majority
		return nil, ctx.Err()
	})
	s.Add(addrList(200), SourceTracker)
	runSwarm(t, s)
	eventually(t, "the fast peer to reach the manager", func() bool { return m.PeerCount() == 1 })
}

func TestSwarmBansSelfConnection(t *testing.T) {
	var dials atomic.Int32
	self := netip.MustParseAddrPort("203.0.113.5:6881")
	s, _, clock := newTestSwarm(t, func(context.Context, netip.AddrPort) (*peer.PeerConnection, error) {
		dials.Add(1)
		return nil, peer.ErrSelfConnection
	})
	s.Add([]netip.AddrPort{self}, SourceTracker)
	runSwarm(t, s)
	eventually(t, "the first dial", func() bool { return dials.Load() == 1 })
	clock.advance(time.Hour)
	s.Add([]netip.AddrPort{self}, SourceTracker)
	time.Sleep(50 * time.Millisecond)
	if n := dials.Load(); n != 1 {
		t.Fatalf("own address dialled %d times, want 1", n)
	}
}

func TestSwarmRedialsAfterDisconnect(t *testing.T) {
	var dials atomic.Int32
	first := make(chan *peer.PeerConnection, 1)
	a := addrN(1)
	s, m, clock := newTestSwarm(t, func(_ context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		pc := pipeConn(t, ap)
		if dials.Add(1) == 1 {
			first <- pc
		}
		return pc, nil
	})
	s.Add([]netip.AddrPort{a}, SourceTracker)
	runSwarm(t, s)
	pc := <-first
	eventually(t, "the first connection", func() bool { return m.PeerCount() == 1 })
	pc.Close()
	eventually(t, "a redial after the retry delay", func() bool {
		clock.advance(disconnectRetry + time.Second)
		return dials.Load() == 2
	})
}

func TestSwarmStopsAtMaxPeers(t *testing.T) {
	var dials atomic.Int32
	s, m, _ := newTestSwarm(t, func(_ context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		dials.Add(1)
		return pipeConn(t, ap), nil
	})
	s.Add(addrList(100), SourceTracker)
	runSwarm(t, s)
	eventually(t, "the peer cap", func() bool { return m.PeerCount() == maxPeers })
	time.Sleep(50 * time.Millisecond)
	if p, d := m.PeerCount(), dials.Load(); p != maxPeers || d != maxPeers {
		t.Fatalf("peers = %d, dials = %d; want %d each", p, d, maxPeers)
	}
}

func TestSwarmRunWaitsForInFlightDials(t *testing.T) {
	var started, finished atomic.Bool
	s, _, _ := newTestSwarm(t, func(ctx context.Context, _ netip.AddrPort) (*peer.PeerConnection, error) {
		started.Store(true)
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond)
		finished.Store(true)
		return nil, ctx.Err()
	})
	s.Add([]netip.AddrPort{addrN(1)}, SourceTracker)
	stop := runSwarm(t, s)
	eventually(t, "the dial to start", started.Load)
	stop()
	if !finished.Load() {
		t.Fatal("Run returned while a dial was still in flight")
	}
}

func TestListenerRejectsAtMaxPeers(t *testing.T) {
	tf := swarmTorrent()
	m := piece.NewManager(tf, nil)
	for i := range maxPeers {
		m.AddPeers([]*peer.PeerConnection{pipeConn(t, addrN(i))})
	}
	listener, err := newTestListener("127.0.0.1:0", tf, [20]byte{2}, m)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- listener.Run(ctx) }()
	defer func() { cancel(); <-done }()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _, _ = peer.Handshake(conn, tf.InfoHash, [20]byte{3})
	eventually(t, "the inbound peer to be rejected", func() bool { return listener.Snapshot().Rejected == 1 })
	if n := m.PeerCount(); n != maxPeers {
		t.Fatalf("PeerCount = %d, want %d", n, maxPeers)
	}
}

// A peer already connected another way (inbound, or listed under a second
// address) is rejected by the manager; redials must back off, not repeat
// every 30 s.
func TestSwarmBacksOffDuplicatePeer(t *testing.T) {
	a := addrN(1)
	var dials atomic.Int32
	s, m, clock := newTestSwarm(t, func(_ context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		dials.Add(1)
		return pipeConn(t, ap), nil // same peer ID as the registered one
	})
	m.AddPeers([]*peer.PeerConnection{pipeConn(t, a)})
	s.Add([]netip.AddrPort{a}, SourceTracker)
	runSwarm(t, s)
	// Wait for the failure to be recorded, not just the dial: the retry
	// time is computed from the clock at that moment.
	eventually(t, "the first failure", func() bool { return failuresOf(s, a) == 1 })
	clock.advance(31 * time.Second)
	eventually(t, "the second failure", func() bool { return dials.Load() == 2 && failuresOf(s, a) == 2 })
	clock.advance(31 * time.Second)
	time.Sleep(50 * time.Millisecond)
	if n := dials.Load(); n != 2 {
		t.Fatalf("dials = %d after 62 s, want 2 (second retry waits 60 s)", n)
	}
}

// A dial that completes just as inbound peers fill the cap is not the
// peer's fault: it is retried as soon as there is room, without backoff.
func TestSwarmRetriesAtCapWithoutBackoff(t *testing.T) {
	a := addrN(1)
	var dials atomic.Int32
	var fillers []*peer.PeerConnection
	var m *piece.Manager
	s, m, _ := newTestSwarm(t, func(_ context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		if dials.Add(1) == 1 { // inbound peers fill the cap during our dial
			for i := range maxPeers {
				fillers = append(fillers, pipeConn(t, addrN(1000+i)))
			}
			m.AddPeers(fillers)
		}
		return pipeConn(t, ap), nil
	})
	s.Add([]netip.AddrPort{a}, SourceTracker)
	runSwarm(t, s)
	eventually(t, "the rejected first dial", func() bool { return dials.Load() == 1 && m.PeerCount() == maxPeers })
	time.Sleep(50 * time.Millisecond)
	fillers[0].Close() // room again; the clock does not move
	eventually(t, "a redial without backoff", func() bool { return dials.Load() == 2 })
}

func failuresOf(s *Swarm, ap netip.AddrPort) int {
	s.book.mu.Lock()
	defer s.book.mu.Unlock()
	if e := s.book.entries[ap]; e != nil {
		return e.failures
	}
	return 0
}

// A swarm stopped with a peer connected and a dial in flight leaves both
// addresses dialable at once: the next run of the same torrent must not
// find them "connected" or backed off for our own stop.
func TestSwarmStopReleasesAddresses(t *testing.T) {
	m := piece.NewManager(swarmTorrent(), nil)
	book := NewAddrBook(time.Now)
	s := NewSwarm(book, m, func(ctx context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		if ap == addrN(1) { // still dialling when the run stops
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return pipeConn(t, ap), nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	s.Add([]netip.AddrPort{addrN(0), addrN(1)}, SourceTracker)
	eventually(t, "a connection", func() bool { return m.PeerCount() == 1 })
	cancel()
	<-done
	m.ClosePeers()
	got := book.Candidates(10)
	slices.SortFunc(got, netip.AddrPort.Compare)
	if want := []netip.AddrPort{addrN(0), addrN(1)}; !slices.Equal(got, want) {
		t.Fatalf("dialable after the stop: %v, want %v", got, want)
	}
}
