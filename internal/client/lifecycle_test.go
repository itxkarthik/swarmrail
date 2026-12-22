package client

import (
	"bytes"
	"net/netip"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/session"
)

// A paused torrent lets go of every peer before Stop returns, refuses
// inbound peers, and resumes to finish the same download.
func TestStopDrainsThenResume(t *testing.T) {
	ft, url := newFakeTracker(t)
	tf, payload := sizedTorrent(t, url, 32, 256<<10) // 8 MiB at 2 MB/s: running when stopped
	seeder := newSeeder(t, tf, payload, Config{MaxUp: 2_000_000})
	defer seeder.Close()
	seeder.Start(t.Context())
	waitUntil(t, "seeder announce", func() bool { return len(ft.events(int(seeder.Stats().Port))) > 0 })

	store := piece.NewMemStorage(tf.Length)
	leecher, err := New(t.Context(), tf, Config{OutputDir: t.TempDir(), Storage: store, NoSeed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer leecher.Close()
	leecher.Start(t.Context())
	waitUntil(t, "a block from the seeder", func() bool { return leecher.m.TransferredBytes() > 0 && leecher.m.PeerCount() > 0 })
	seederSide := seeder.m.Peers()

	leecher.Stop()
	if n := leecher.m.PeerCount(); n != 0 {
		t.Fatalf("%d peers still registered after Stop", n)
	}
	if leecher.Running() {
		t.Fatal("Running after Stop")
	}
	if _, ok := leecher.Inbound(); ok {
		t.Fatal("Inbound offered for a stopped torrent")
	}
	for _, pc := range seederSide { // the old connection's far end speaks late
		pc.SendHave(0)
	}
	if leecher.m.CompletedBytes() == leecher.m.TotalLength() {
		t.Fatal("download finished before Stop: the test proves nothing")
	}

	leecher.Start(t.Context())
	if err := waitDone(t, leecher, 15*time.Second); err != nil {
		t.Fatalf("resumed download: %v", err)
	}
	got := make([]byte, len(payload))
	store.ReadAt(got, 0)
	if !bytes.Equal(got, payload) {
		t.Fatal("resumed download differs from the payload")
	}
}

func TestStopIdempotent(t *testing.T) {
	_, url := newFakeTracker(t)
	tf, payload := testTorrent(t, url)
	tor := newSeeder(t, tf, payload, Config{})
	defer tor.Close()
	stopped := func() {
		t.Helper()
		start := time.Now()
		tor.Stop()
		if d := time.Since(start); d > 100*time.Millisecond {
			t.Fatalf("Stop on a stopped torrent took %v", d)
		}
	}
	stopped() // never started
	tor.Start(t.Context())
	tor.Stop()
	stopped()
}

// A callback a stopped run installed (here: the one PEX, DHT, LSD and the
// announcer feed peers through) must not act on the next run.
func TestRapidStopStartIgnoresOldCallbacks(t *testing.T) {
	_, url := newFakeTracker(t)
	tf, payload := testTorrent(t, url)
	tor := newSeeder(t, tf, payload, Config{})
	defer tor.Close()
	tor.Start(t.Context())
	old := tor.current().add
	tor.Stop()
	tor.Start(t.Context())
	before := tor.book.Len()
	old([]netip.AddrPort{netip.MustParseAddrPort("10.9.9.9:6881")}, session.SourcePEX)
	if n := tor.book.Len(); n != before {
		t.Fatalf("a stopped run's callback reached the new run: book %d -> %d", before, n)
	}
}

// Trackers hear each run's upload from its started event on, never bytes
// an earlier run or an earlier program already reported.
func TestAnnounceCountsPerRun(t *testing.T) {
	ft, url := newFakeTracker(t)
	tf, _ := testTorrent(t, url)
	tor, err := New(t.Context(), tf, Config{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length)})
	if err != nil {
		t.Fatal(err)
	}
	defer tor.Close()
	tor.SetSeedProgress(5000, time.Minute)
	if st := tor.Stats(); st.Uploaded != 5000 || st.Seeded != time.Minute {
		t.Fatalf("before the first run: uploaded %d, seeded %v", st.Uploaded, st.Seeded)
	}
	tor.Start(t.Context())
	port := int(tor.Stats().Port)
	waitUntil(t, "the started announce", func() bool { return len(ft.events(port)) > 0 })
	if got := ft.events(port)[0]; got.event != "started" || got.uploaded != "0" {
		t.Fatalf("first announce: %+v, want started with uploaded 0", got)
	}
}
