package session

import (
	"context"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tracker"
)

func TestReannounceIntervalHonorsLongestTrackerInterval(t *testing.T) {
	results := []tracker.AnnounceResult{
		{URL: "udp://one", Interval: 10 * time.Minute},
		{URL: "udp://two", Interval: 30 * time.Minute},
		{URL: "udp://failed", Interval: time.Hour, Err: context.DeadlineExceeded},
	}
	if got, want := reannounceInterval(results), 30*time.Minute; got != want {
		t.Fatalf("reannounceInterval() = %s, want %s", got, want)
	}
}

func TestReannounceIntervalAppliesSafetyFloor(t *testing.T) {
	results := []tracker.AnnounceResult{{URL: "http://tracker", Interval: 5 * time.Second}}
	if got := reannounceInterval(results); got != minimumReannounceInterval {
		t.Fatalf("reannounceInterval() = %s, want floor %s", got, minimumReannounceInterval)
	}
}

// Every reply goes to the swarm; the address book decides what is new, so
// an address that dropped earlier can be dialled again.
func TestReannounceFeedsEveryReplyToSwarm(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "test", Length: 100, PieceLength: 100, PieceHashes: make([][20]byte, 1)}
	m := piece.NewManager(tf, nil)
	m.AddPeers([]*peer.PeerConnection{pipeConn(t, addrN(9))}) // not starved: normal intervals
	a := netip.MustParseAddrPort("10.0.0.1:6881")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waits := 0
	var fed [][]netip.AddrPort
	config := Config{
		Torrent:        tf,
		Port:           6881,
		Manager:        m,
		InitialResults: []tracker.AnnounceResult{{URL: "udp://tracker", Interval: time.Minute}},
		Announce: func(_ context.Context, request tracker.AnnounceRequest) (tracker.DiscoveryResult, error) {
			if request.Event != tracker.EventNone || request.Downloaded != 0 || request.Left != 100 {
				t.Fatalf("announce request = %#v", request)
			}
			return tracker.DiscoveryResult{
				Peers:   []netip.AddrPort{a},
				Results: []tracker.AnnounceResult{{URL: "udp://tracker", Interval: 2 * time.Minute}},
			}, nil
		},
		AddPeers: func(addrs []netip.AddrPort) { fed = append(fed, addrs) },
	}
	runPeriodicReannounceWith(ctx, config, func(_ context.Context, interval time.Duration, _ <-chan struct{}) reannounceWake {
		waits++
		want := 2 * time.Minute
		if waits == 1 {
			want = time.Minute
		}
		if interval != want {
			t.Fatalf("wait %d interval = %s, want %s", waits, interval, want)
		}
		if waits == 3 {
			return wakeStopped
		}
		return wakePeriodic
	})

	if !slices.EqualFunc(fed, [][]netip.AddrPort{{a}, {a}}, slices.Equal) {
		t.Fatalf("AddPeers calls = %v, want [[%v] [%v]]", fed, a, a)
	}
}

func TestManualReannounceWakesPeriodicLoopImmediately(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "test", Length: 100, PieceLength: 100, PieceHashes: make([][20]byte, 1)}
	m := piece.NewManager(tf, nil)
	m.AddPeers([]*peer.PeerConnection{pipeConn(t, addrN(9))}) // not starved: normal intervals
	controller := NewReannounceController(time.Minute)
	announceCalls := 0
	waits := 0
	ctx := context.Background()
	runPeriodicReannounceWith(ctx, Config{
		Torrent: tf, Manager: m, Controller: controller,
		InitialResults: []tracker.AnnounceResult{{URL: "udp://tracker", Interval: time.Hour}},
		Announce: func(context.Context, tracker.AnnounceRequest) (tracker.DiscoveryResult, error) {
			announceCalls++
			return tracker.DiscoveryResult{}, nil
		},
	}, func(_ context.Context, interval time.Duration, requests <-chan struct{}) reannounceWake {
		waits++
		if waits == 1 {
			if interval != time.Hour || requests == nil {
				t.Fatalf("wait interval=%s requests=%v, want 1h and manual channel", interval, requests)
			}
			return wakeManual
		}
		return wakeStopped
	})
	if announceCalls != 1 {
		t.Fatalf("manual announce calls = %d, want 1", announceCalls)
	}
}

func TestReannounceControllerEnforcesCooldown(t *testing.T) {
	now := time.Unix(100, 0)
	controller := NewReannounceController(time.Minute)
	controller.now = func() time.Time { return now }
	controller.MarkAttempt()
	controller.FinishAttempt()

	result := controller.Request()
	if result.Accepted || result.RetryAfter != time.Minute {
		t.Fatalf("Request() = %+v, want rejected with 1m retry", result)
	}
	now = now.Add(61 * time.Second)
	result = controller.Request()
	if !result.Accepted || result.RetryAfter != 0 {
		t.Fatalf("Request() = %+v, want accepted", result)
	}
	select {
	case <-controller.Requests():
	default:
		t.Fatal("accepted request was not queued")
	}
}

func TestReannounceControllerRejectsWhileAttemptActive(t *testing.T) {
	controller := NewReannounceController(0)
	if result := controller.Request(); !result.Accepted {
		t.Fatalf("first Request() = %+v, want accepted", result)
	}
	if result := controller.Request(); result.Accepted {
		t.Fatalf("second Request() = %+v, want rejected while active", result)
	}
	<-controller.Requests()
	controller.FinishAttempt()
	if result := controller.Request(); !result.Accepted {
		t.Fatalf("Request() after FinishAttempt = %+v, want accepted", result)
	}
}

// With no peers and no webseeds, a slow tracker that missed the first
// announce is asked again after the floor, not after its full interval.
func TestReannounceRetriesSoonWhenStarved(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "test", Length: 100, PieceLength: 100, PieceHashes: make([][20]byte, 1)}
	var first time.Duration
	runPeriodicReannounceWith(context.Background(), Config{
		Torrent: tf, Manager: piece.NewManager(tf, nil),
		InitialResults: []tracker.AnnounceResult{{URL: "udp://tracker", Interval: 30 * time.Minute}},
		Announce: func(context.Context, tracker.AnnounceRequest) (tracker.DiscoveryResult, error) {
			return tracker.DiscoveryResult{}, nil
		},
	}, func(_ context.Context, interval time.Duration, _ <-chan struct{}) reannounceWake {
		first = interval
		return wakeStopped
	})
	if first != minimumReannounceInterval {
		t.Fatalf("starved wait = %s, want %s", first, minimumReannounceInterval)
	}
}

// Even when starved, the early announce never comes sooner than a tracker's
// "min interval".
func TestReannounceStarvedRespectsMinInterval(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "test", Length: 100, PieceLength: 100, PieceHashes: make([][20]byte, 1)}
	var first time.Duration
	runPeriodicReannounceWith(context.Background(), Config{
		Torrent: tf, Manager: piece.NewManager(tf, nil),
		InitialResults: []tracker.AnnounceResult{{URL: "http://tracker", Interval: 30 * time.Minute, MinInterval: 15 * time.Minute}},
		Announce: func(context.Context, tracker.AnnounceRequest) (tracker.DiscoveryResult, error) {
			return tracker.DiscoveryResult{}, nil
		},
	}, func(_ context.Context, interval time.Duration, _ <-chan struct{}) reannounceWake {
		first = interval
		return wakeStopped
	})
	if first != 15*time.Minute {
		t.Fatalf("starved wait = %s, want the tracker's 15m min interval", first)
	}
}
