package client

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/udpmux"
	"github.com/itxkarthik/swarmrail/internal/utp"
)

// utpConfig is cfg on its own UDP port running uTP, TCP listening on the
// same port number, as swarmrail runs them; TCP dials are off.
func utpConfig(t *testing.T, cfg Config) Config {
	t.Helper()
	ep, err := udpmux.Open(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := utp.NewSocket(ep, ep.Port())
	ep.Route(utp.Valid, s.Handle)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { ep.Run(ctx); close(done) }()
	t.Cleanup(func() { s.Close(); cancel(); <-done })
	cfg.Port, cfg.UDP, cfg.UTP, cfg.UTPOnly = int(ep.Port()), ep, s, true
	return cfg
}

func TestDownloadOverUTP(t *testing.T) {
	ft, url := newFakeTracker(t)
	tf, payload := sizedTorrent(t, url, 16, 256<<10)
	seeder := newSeeder(t, tf, payload, utpConfig(t, Config{}))
	defer seeder.Close()
	seeder.Start(t.Context())
	waitUntil(t, "seeder announce", func() bool { return len(ft.events(int(seeder.Stats().Port))) > 0 })

	store := piece.NewMemStorage(tf.Length)
	leecher, err := New(t.Context(), tf, utpConfig(t, Config{OutputDir: t.TempDir(), Storage: store, NoSeed: true, MaxDown: 2e6})) // ~2 s to watch
	if err != nil {
		t.Fatal(err)
	}
	defer leecher.Close()
	var mu sync.Mutex
	seen := map[string]int{}
	stop := make(chan struct{})
	watched := make(chan struct{})
	go func() { // what carries the leecher's sources while it downloads
		defer close(watched)
		for {
			for _, s := range leecher.Stats().Sources {
				if s.Kind == piece.SourcePeer {
					mu.Lock()
					seen[s.Transport]++
					mu.Unlock()
				}
			}
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	leecher.Start(t.Context())
	err = waitDone(t, leecher, 20*time.Second)
	close(stop)
	<-watched
	if err != nil {
		t.Fatalf("leecher: %v", err)
	}
	got := make([]byte, len(payload))
	store.ReadAt(got, 0)
	if !bytes.Equal(got, payload) {
		t.Fatal("leecher payload differs")
	}
	if seen["utp"] == 0 || len(seen) != 1 {
		t.Fatalf("sources by transport %v, want utp only", seen)
	}
}
