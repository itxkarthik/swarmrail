package client

import (
	"bytes"
	"crypto/rand"
	"crypto/sha1"
	"encoding/binary"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// announce is one request the fake tracker saw.
type announce struct {
	port  int
	event string
	left  string
}

// fakeTracker answers every announce with the loopback ports that announced
// before, so torrents in one test find each other.
type fakeTracker struct {
	mu   sync.Mutex
	seen []announce
}

func newFakeTracker(t *testing.T) (*fakeTracker, string) {
	ft := &fakeTracker{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		port, _ := strconv.Atoi(q.Get("port"))
		ft.mu.Lock()
		var compact []byte
		for _, a := range ft.seen {
			if a.port != port {
				compact = append(compact, 127, 0, 0, 1)
				compact = binary.BigEndian.AppendUint16(compact, uint16(a.port))
			}
		}
		ft.seen = append(ft.seen, announce{port: port, event: q.Get("event"), left: q.Get("left")})
		ft.mu.Unlock()
		body, _ := bencode.Marshal(map[string]any{"interval": int64(1800), "peers": string(compact)})
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return ft, srv.URL + "/announce"
}

// events returns the announces made from port, in order.
func (ft *fakeTracker) events(port int) []announce {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	var out []announce
	for _, a := range ft.seen {
		if a.port == port {
			out = append(out, a)
		}
	}
	return out
}

func eventNames(as []announce) []string {
	var out []string
	for _, a := range as {
		if a.event != "" {
			out = append(out, a.event)
		}
	}
	return out
}

// testTorrent is a 4-piece torrent announced to trackerURL.
func testTorrent(t *testing.T, trackerURL string) (*torrent.TorrentFile, []byte) {
	t.Helper()
	const pieceLen = 16 << 10
	payload := make([]byte, 4*pieceLen)
	rand.Read(payload)
	tf := &torrent.TorrentFile{Name: "test.bin", Length: int64(len(payload)), PieceLength: pieceLen,
		Announce: trackerURL, AnnounceList: []string{trackerURL}, AnnounceTiers: [][]string{{trackerURL}}}
	rand.Read(tf.InfoHash[:])
	for i := 0; i < len(payload); i += pieceLen {
		tf.PieceHashes = append(tf.PieceHashes, sha1.Sum(payload[i:i+pieceLen]))
	}
	return tf, payload
}

// newSeeder returns a Torrent that already has every piece.
func newSeeder(t *testing.T, tf *torrent.TorrentFile, payload []byte, cfg Config) *Torrent {
	t.Helper()
	store := piece.NewMemStorage(tf.Length)
	store.WriteAt(payload, 0)
	cfg.OutputDir, cfg.Storage = t.TempDir(), store
	all := slices.Repeat([]bool{true}, len(tf.PieceHashes))
	if err := piece.SaveResume(piece.StateFilePath(cfg.OutputDir, tf.Name, tf.InfoHash), tf.InfoHash, all); err != nil {
		t.Fatal(err)
	}
	tor, err := New(tf, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return tor
}

func waitDone(t *testing.T, tor *Torrent, within time.Duration) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- tor.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(within):
		t.Fatal("torrent did not finish in time")
		return nil
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// #31, #32: a leecher downloads from a seeder and, with NoSeed, stops at
// completion; the seeder stops once it has uploaded the torrent once.
func TestTorrentDownloadsThenSeedsUntilRatio(t *testing.T) {
	ft, url := newFakeTracker(t)
	tf, payload := testTorrent(t, url)
	seeder := newSeeder(t, tf, payload, Config{SeedRatio: 1})
	defer seeder.Close()
	seeder.Start(t.Context())
	seedPort := int(seeder.Stats().Port)
	waitUntil(t, "seeder announce", func() bool { return len(ft.events(seedPort)) > 0 })

	store := piece.NewMemStorage(tf.Length)
	leecher, err := New(tf, Config{OutputDir: t.TempDir(), Storage: store, NoSeed: true})
	if err != nil {
		t.Fatal(err)
	}
	defer leecher.Close()
	leechPort := int(leecher.Stats().Port)
	leecher.Start(t.Context())
	if err := waitDone(t, leecher, 10*time.Second); err != nil {
		t.Fatalf("leecher: %v", err)
	}
	got := make([]byte, len(payload))
	store.ReadAt(got, 0)
	if !bytes.Equal(got, payload) {
		t.Fatal("leecher payload differs")
	}
	if err := waitDone(t, seeder, 10*time.Second); err != nil {
		t.Fatalf("seeder: %v", err)
	}
	if s := seeder.Stats(); s.Uploaded < uint64(tf.Length) || s.State != StateDone {
		t.Fatalf("seeder stats: uploaded %d, state %v", s.Uploaded, s.State)
	}
	if got := eventNames(ft.events(leechPort)); !slices.Equal(got, []string{"started", "completed", "stopped"}) {
		t.Fatalf("leecher events = %v", got)
	}
}

// A torrent complete at start seeds at once, announces left=0, never sends
// "completed", and stops after SeedTime.
func TestTorrentSeedTimeLimitWithoutCompletedEvent(t *testing.T) {
	ft, url := newFakeTracker(t)
	tf, payload := testTorrent(t, url)
	seeder := newSeeder(t, tf, payload, Config{SeedTime: 200 * time.Millisecond})
	defer seeder.Close()
	port := int(seeder.Stats().Port)
	seeder.Start(t.Context())
	if err := waitDone(t, seeder, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	as := ft.events(port)
	if got := eventNames(as); !slices.Equal(got, []string{"started", "stopped"}) {
		t.Fatalf("events = %v, want [started stopped]", got)
	}
	if as[0].left != "0" {
		t.Fatalf("started announced left=%s, want 0", as[0].left)
	}
}

func TestTorrentCloseSendsStoppedOnce(t *testing.T) {
	ft, url := newFakeTracker(t)
	tf, payload := testTorrent(t, url)
	seeder := newSeeder(t, tf, payload, Config{})
	port := int(seeder.Stats().Port)
	seeder.Start(t.Context())
	waitUntil(t, "started", func() bool { return len(ft.events(port)) > 0 })
	start := time.Now()
	if err := seeder.Close(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Close took %v", d)
	}
	seeder.Close() // second Close is a no-op
	if got := eventNames(ft.events(port)); !slices.Equal(got, []string{"started", "stopped"}) {
		t.Fatalf("events = %v, want one stopped", got)
	}
}

// With no state file, New must not truncate a payload already on disk.
func TestNewNeverTruncatesExistingPayload(t *testing.T) {
	tf, payload := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	path := filepath.Join(dir, tf.Name)
	if err := os.WriteFile(path, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	tor, err := New(tf, Config{OutputDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	tor.Close()
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("payload changed (err=%v, %d bytes)", err, len(got))
	}
}

// Stats is a snapshot readers take without locks, safe from any goroutine.
func TestTorrentStatsSnapshotIsLockFree(t *testing.T) {
	_, url := newFakeTracker(t)
	tf, payload := testTorrent(t, url)
	seeder := newSeeder(t, tf, payload, Config{})
	defer seeder.Close()
	if seeder.Stats() == nil {
		t.Fatal("no stats before Start")
	}
	seeder.Start(t.Context())
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 50 {
				s := seeder.Stats()
				_ = s.Completed + uint64(len(s.Trackers)) + uint64(len(s.Pieces))
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
	wg.Wait()
	if s := seeder.Stats(); s.State != StateSeeding || s.PiecesDone != 4 {
		t.Fatalf("state %v, pieces %d", s.State, s.PiecesDone)
	}
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A failing tracker must be visible in the log, not only in Stats.
func TestTrackerErrorsAreLogged(t *testing.T) {
	const url = "http://127.0.0.1:1/announce" // nothing listens on port 1
	tf, _ := testTorrent(t, url)
	var logs syncBuffer
	tor, err := New(tf, Config{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length),
		Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	defer tor.Close()
	tor.Start(t.Context())
	waitUntil(t, "tracker warning", func() bool { return strings.Contains(logs.String(), url) })
	if !strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("logs = %s", logs.String())
	}
}
