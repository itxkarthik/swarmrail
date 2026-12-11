package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tracker"
)

func TestDiscoverPeersRetriesWhenFirstAnnounceFindsNone(t *testing.T) {
	want := netip.MustParseAddrPort("127.0.0.2:6002")
	announceCalls := 0
	peers, err := discoverPeers(context.Background(), true, func(ctx context.Context) ([]netip.AddrPort, error) {
		announceCalls++
		remaining := time.Until(deadline(t, ctx))
		if announceCalls == 1 {
			if remaining > 4*time.Second {
				t.Fatalf("first deadline = %s, want about 3s", remaining)
			}
			return nil, errors.New("timeout")
		}
		if remaining < 8*time.Second {
			t.Fatalf("fallback deadline = %s, want about 10s", remaining)
		}
		return []netip.AddrPort{want}, nil
	}, func(string) {})

	if err != nil || announceCalls != 2 || len(peers) != 1 || peers[0] != want {
		t.Fatalf("peers = %v, err = %v, announce calls = %d; want [%v], nil, 2", peers, err, announceCalls, want)
	}
}

func TestDiscoverPeersStopsAfterFirstAnnounceFindsPeers(t *testing.T) {
	announceCalls := 0
	peers, err := discoverPeers(context.Background(), true, func(context.Context) ([]netip.AddrPort, error) {
		announceCalls++
		return []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:6001")}, nil
	}, func(string) {})

	if err != nil || announceCalls != 1 || len(peers) != 1 {
		t.Fatalf("peers = %v, err = %v, announce calls = %d; want 1 peer, nil, 1", peers, err, announceCalls)
	}
}

func TestDiscoverPeersSkipsFallbackWhenWebseedAvailable(t *testing.T) {
	announceCalls := 0
	peers, _ := discoverPeers(context.Background(), false, func(context.Context) ([]netip.AddrPort, error) {
		announceCalls++
		return nil, nil
	}, func(string) {})

	if announceCalls != 1 || len(peers) != 0 {
		t.Fatalf("announce calls = %d, peers = %d; want 1, 0", announceCalls, len(peers))
	}
}

func deadline(t *testing.T, ctx context.Context) time.Time {
	t.Helper()
	value, ok := ctx.Deadline()
	if !ok {
		t.Fatal("announce context has no deadline")
	}
	return value
}

func eventTracker(t *testing.T) (*httptest.Server, <-chan url.Values) {
	t.Helper()
	got := make(chan url.Values, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.URL.Query()
		_, _ = w.Write([]byte("d8:intervali60e5:peers0:e"))
	}))
	t.Cleanup(server.Close)
	return server, got
}

func TestSendTrackerEventStoppedSurvivesCancelledContext(t *testing.T) {
	server, got := eventTracker(t)
	tf := &torrent.TorrentFile{Name: "x", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), AnnounceList: []string{server.URL}}
	m := piece.NewManager(tf, nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // shutdown has already begun
	sendTrackerEvent(ctx, tf, m, [20]byte{1}, 6881, tracker.EventStopped, true)

	select {
	case q := <-got:
		if q.Get("event") != "stopped" {
			t.Fatalf("event = %q, want stopped", q.Get("event"))
		}
	default:
		t.Fatal("tracker did not receive the stopped event")
	}
}

func TestSendTrackerEventCompletedReportsNothingLeft(t *testing.T) {
	server, got := eventTracker(t)
	tf := &torrent.TorrentFile{Name: "x", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), AnnounceList: []string{server.URL}}
	m := piece.NewManager(tf, nil)
	m.SetCompleted([]bool{true})

	sendTrackerEvent(context.Background(), tf, m, [20]byte{1}, 6881, tracker.EventCompleted, true)
	q := <-got
	if q.Get("event") != "completed" || q.Get("left") != "0" {
		t.Fatalf("event=%q left=%q, want completed and 0", q.Get("event"), q.Get("left"))
	}
}

func TestSendTrackerEventIsBounded(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	defer close(release)
	tf := &torrent.TorrentFile{Name: "x", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), AnnounceList: []string{server.URL}}

	start := time.Now()
	sendTrackerEvent(context.Background(), tf, piece.NewManager(tf, nil), [20]byte{1}, 6881, tracker.EventStopped, true)
	if elapsed := time.Since(start); elapsed > trackerEventTimeout+time.Second {
		t.Fatalf("stopped announce took %s, want at most about %s", elapsed, trackerEventTimeout)
	}
}

// Test helpers (httptest servers, *testing.T) must not ship in the binary.
func TestBinaryDoesNotLinkTestingPackages(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for _, dep := range strings.Fields(string(out)) {
		if dep == "testing" || dep == "net/http/httptest" {
			t.Errorf("swarmrail links %s", dep)
		}
	}
}
