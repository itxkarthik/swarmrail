package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/binary"
	"errors"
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
	"github.com/itxkarthik/swarmrail/internal/portmap"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"net/netip"
)

// announce is one request the fake tracker saw.
type announce struct {
	port     int
	event    string
	left     string
	peerID   string
	uploaded string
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
		ft.seen = append(ft.seen, announce{port: port, event: q.Get("event"), left: q.Get("left"), peerID: q.Get("peer_id"), uploaded: q.Get("uploaded")})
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
	return sizedTorrent(t, trackerURL, 4, 16<<10)
}

func sizedTorrent(t *testing.T, trackerURL string, pieces, pieceLen int) (*torrent.TorrentFile, []byte) {
	t.Helper()
	payload := make([]byte, pieces*pieceLen)
	rand.Read(payload)
	tf := &torrent.TorrentFile{Name: "test.bin", Length: int64(len(payload)), PieceLength: int64(pieceLen),
		Announce: trackerURL, AnnounceTiers: [][]string{{trackerURL}}}
	rand.Read(tf.InfoHash[:])
	for i := 0; i < len(payload); i += pieceLen {
		tf.PieceHashes = append(tf.PieceHashes, sha1.Sum(payload[i:i+pieceLen]))
	}
	return tf, payload
}

// #41: a download limit on the leecher, or an upload limit on the
// seeder, holds within 5% over a two-second window.
func TestRateLimitsHold(t *testing.T) {
	const limit = 1_000_000
	for _, dir := range []string{"down", "up"} {
		t.Run(dir, func(t *testing.T) {
			ft, url := newFakeTracker(t)
			tf, payload := sizedTorrent(t, url, 32, 256<<10) // 8 MiB: 8 s at the limit
			seedCfg := Config{}
			leechCfg := Config{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length)}
			if dir == "up" {
				seedCfg.MaxUp = limit
			} else {
				leechCfg.MaxDown = limit
			}
			seeder := newSeeder(t, tf, payload, seedCfg)
			defer seeder.Close()
			seeder.Start(t.Context())
			waitUntil(t, "seeder announce", func() bool { return len(ft.events(int(seeder.Stats().Port))) > 0 })
			leecher, err := New(t.Context(), tf, leechCfg)
			if err != nil {
				t.Fatal(err)
			}
			defer leecher.Close()
			leecher.Start(t.Context())
			waitUntil(t, "first block", func() bool { return leecher.m.TransferredBytes() > 0 })
			time.Sleep(500 * time.Millisecond)
			b0, t0 := leecher.m.TransferredBytes(), time.Now()
			time.Sleep(2 * time.Second)
			got := float64(leecher.m.TransferredBytes()-b0) / time.Since(t0).Seconds()
			if got > limit*1.05 || got < limit*0.95 {
				t.Fatalf("%s limit %d bytes/s: moved %.0f bytes/s", dir, limit, got)
			}
		})
	}
}

// newSeeder returns a Torrent that already has every piece.
func newSeeder(t *testing.T, tf *torrent.TorrentFile, payload []byte, cfg Config) *Torrent {
	t.Helper()
	store := piece.NewMemStorage(tf.Length)
	store.WriteAt(payload, 0)
	cfg.OutputDir, cfg.Storage = t.TempDir(), store
	all := slices.Repeat([]bool{true}, len(tf.PieceHashes))
	if err := piece.SaveResume(piece.StateFilePath(cfg.OutputDir, tf.Name, tf.InfoHash), tf.InfoHash, all, nil); err != nil {
		t.Fatal(err)
	}
	tor, err := New(t.Context(), tf, cfg)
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
	leecher, err := New(t.Context(), tf, Config{OutputDir: t.TempDir(), Storage: store, NoSeed: true})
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
	tor, err := New(t.Context(), tf, Config{OutputDir: dir})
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

// A failing tracker must be visible in the log, by host only: the path and
// query can hold a private passkey and our peer id.
func TestTrackerErrorsAreLogged(t *testing.T) {
	const url = "http://127.0.0.1:1/announce" // nothing listens on port 1
	tf, _ := testTorrent(t, url)
	var logs syncBuffer
	tor, err := New(t.Context(), tf, Config{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length),
		Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	defer tor.Close()
	tor.Start(t.Context())
	waitUntil(t, "tracker warning", func() bool { return strings.Contains(logs.String(), "tracker=127.0.0.1:1") })
	if got := logs.String(); !strings.Contains(got, "level=WARN") || strings.Contains(got, "/announce") || strings.Contains(got, "peer_id") {
		t.Fatalf("want a WARN naming only the host, got: %s", got)
	}
}

// A seed with no peers is normal; only an incomplete torrent is starved.
// (A starved seed re-announced to every tracker every minute.)
func TestSeedIsNeverStarved(t *testing.T) {
	tf, payload := testTorrent(t, "http://127.0.0.1:1/announce")
	seeder := newSeeder(t, tf, payload, Config{})
	defer seeder.Close()
	if seeder.starved() {
		t.Fatal("a seed with no peers counts as starved")
	}
	leecher, err := New(t.Context(), tf, Config{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length)})
	if err != nil {
		t.Fatal(err)
	}
	defer leecher.Close()
	if !leecher.starved() {
		t.Fatal("a leecher with no peers is not starved")
	}
}

// Older versions deleted the state file after a download. A payload already
// on disk without one is checked piece by piece and seeded, not downloaded
// again.
func TestNewRechecksPayloadWithoutStateFile(t *testing.T) {
	tf, payload := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, tf.Name), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	tor, err := New(t.Context(), tf, Config{OutputDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer tor.Close()
	if s := tor.Stats(); s.PiecesDone != s.PiecesTotal || !tor.complete {
		t.Fatalf("pieces %d/%d, complete %v; want the payload recognised", s.PiecesDone, s.PiecesTotal, tor.complete)
	}
}

// Checking a big payload at startup can take minutes: Ctrl-C must stop it.
func TestNewStopsCheckWhenCancelled(t *testing.T) {
	tf, payload := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, tf.Name), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if tor, err := New(ctx, tf, Config{OutputDir: dir}); !errors.Is(err, context.Canceled) {
		if tor != nil {
			tor.Close()
		}
		t.Fatalf("New with a cancelled context = %v, want context.Canceled", err)
	}
}

// A damaged state file next to a full payload: check the payload instead of
// downloading it all again.
func TestNewRechecksPayloadWithBrokenStateFile(t *testing.T) {
	tf, payload := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, tf.Name), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(piece.StateFilePath(dir, tf.Name, tf.InfoHash), []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	tor, err := New(t.Context(), tf, Config{OutputDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer tor.Close()
	if s := tor.Stats(); s.PiecesDone != s.PiecesTotal {
		t.Fatalf("pieces %d/%d; want the payload recognised despite the broken state file", s.PiecesDone, s.PiecesTotal)
	}
}

// A file with the torrent's name but no state file, which matches none of
// the torrent's pieces, is someone else's: refuse rather than overwrite it.
func TestNewRefusesUnrelatedFile(t *testing.T) {
	tf, payload := testTorrent(t, "http://127.0.0.1:1/announce")
	for name, data := range map[string][]byte{
		"same size": bytes.Repeat([]byte{'x'}, len(payload)),
		"smaller":   []byte("my own notes"),
	} {
		dir := t.TempDir()
		path := filepath.Join(dir, tf.Name)
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		if tor, err := New(t.Context(), tf, Config{OutputDir: dir}); err == nil {
			tor.Close()
			t.Fatalf("%s: opened an unrelated file as the payload", name)
		}
		if got, _ := os.ReadFile(path); !bytes.Equal(got, data) {
			t.Fatalf("%s: the unrelated file was changed", name)
		}
	}
}

// Opening and quitting before any piece arrives must not make the next
// start take our own empty files for someone else's.
func TestNewReopensOwnUnstartedPayload(t *testing.T) {
	tf, _ := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	for range 2 {
		tor, err := New(t.Context(), tf, Config{OutputDir: dir, Preallocate: true})
		if err != nil {
			t.Fatal(err)
		}
		tor.Close()
	}
}

// An unrelated folder with the torrent's name is refused before anything in
// it is created or resized.
func TestNewRefusesUnrelatedFolderUntouched(t *testing.T) {
	tf, _ := testTorrent(t, "http://127.0.0.1:1/announce")
	tf.Name = "folder"
	tf.Files = []torrent.FileEntry{{Length: tf.Length / 2, Path: []string{"a"}}, {Length: tf.Length / 2, Path: []string{"b"}}}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "folder"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "folder", "a"), []byte("short"), 0o644); err != nil {
		t.Fatal(err)
	}
	if tor, err := New(t.Context(), tf, Config{OutputDir: dir}); err == nil {
		tor.Close()
		t.Fatal("opened an unrelated folder as the payload")
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "folder", "a")); string(got) != "short" {
		t.Fatalf("a was changed to %d bytes", len(got))
	}
	if _, err := os.Stat(filepath.Join(dir, "folder", "b")); !os.IsNotExist(err) {
		t.Fatalf("b was created (err %v)", err)
	}
}

// Ctrl-C while a fresh download is being opened must not make the next
// start refuse our own files.
func TestNewAfterCancelledFreshStart(t *testing.T) {
	tf, _ := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if tor, err := New(ctx, tf, Config{OutputDir: dir, Preallocate: true}); err == nil {
		tor.Close()
	}
	// Nor the files it created: the next start would have to read them all.
	if _, err := os.Stat(filepath.Join(dir, tf.Name)); !os.IsNotExist(err) {
		t.Fatalf("payload file left by a failed start (err %v)", err)
	}
	// A failed start leaves no state file: it would vouch for whatever is
	// at the payload path on the next start.
	if _, err := os.Stat(piece.StateFilePath(dir, tf.Name, tf.InfoHash)); !os.IsNotExist(err) {
		t.Fatalf("state file left by a failed start (err %v)", err)
	}
	tor, err := New(t.Context(), tf, Config{OutputDir: dir, Preallocate: true})
	if err != nil {
		t.Fatalf("restart after a cancelled first start: %v", err)
	}
	tor.Close()
}

// An older build that quit before its first piece left a zero-filled file
// and no state file. Nothing in it can be lost, so it is used, not refused.
func TestNewUsesZeroFilledLeftover(t *testing.T) {
	tf, _ := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, tf.Name), make([]byte, tf.Length), 0o644); err != nil {
		t.Fatal(err)
	}
	tor, err := New(t.Context(), tf, Config{OutputDir: dir})
	if err != nil {
		t.Fatalf("zero-filled leftover refused: %v", err)
	}
	tor.Close()
}

// An old-style state file (no info hash in its name) left by another torrent
// with the same name does not make that torrent's files ours.
func TestNewIgnoresOtherTorrentsLegacyState(t *testing.T) {
	tf, _ := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	path := filepath.Join(dir, tf.Name)
	if err := os.WriteFile(path, []byte("someone else's"), 0o644); err != nil {
		t.Fatal(err)
	}
	other := tf.InfoHash
	other[0]++
	if err := piece.SaveResume(piece.LegacyStateFilePath(dir, tf.Name), other, make([]bool, len(tf.PieceHashes)), nil); err != nil {
		t.Fatal(err)
	}
	if tor, err := New(t.Context(), tf, Config{OutputDir: dir}); err == nil {
		tor.Close()
		t.Fatal("opened another torrent's file as the payload")
	}
	if got, _ := os.ReadFile(path); string(got) != "someone else's" {
		t.Fatalf("the other torrent's file was changed to %d bytes", len(got))
	}
}

// multiFile splits tf into two files, a and b, under folder name.
func multiFile(tf *torrent.TorrentFile, name string) {
	tf.Name = name
	tf.Files = []torrent.FileEntry{{Length: tf.Length / 2, Path: []string{"a"}}, {Length: tf.Length / 2, Path: []string{"b"}}}
}

// A finished old download with one file deleted is still recognised: the
// other file's pieces are kept and the missing one is downloaded again.
func TestNewRechecksPayloadWithMissingFile(t *testing.T) {
	tf, payload := testTorrent(t, "http://127.0.0.1:1/announce")
	multiFile(tf, "kept")
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "kept"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "kept", "a"), payload[:len(payload)/2], 0o644); err != nil {
		t.Fatal(err)
	}
	tor, err := New(t.Context(), tf, Config{OutputDir: dir})
	if err != nil {
		t.Fatalf("finished download with a deleted file refused: %v", err)
	}
	defer tor.Close()
	if s := tor.Stats(); s.PiecesDone != s.PiecesTotal/2 {
		t.Fatalf("pieces %d/%d, want the first half kept", s.PiecesDone, s.PiecesTotal)
	}
}

// When nothing matches after all, files created for the check are removed
// again: the refused folder is left as it was found.
func TestNewRefusalRemovesFilesItCreated(t *testing.T) {
	tf, payload := testTorrent(t, "http://127.0.0.1:1/announce")
	multiFile(tf, "theirs")
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "theirs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "theirs", "a"), bytes.Repeat([]byte{'x'}, len(payload)/2), 0o644); err != nil {
		t.Fatal(err)
	}
	if tor, err := New(t.Context(), tf, Config{OutputDir: dir}); err == nil {
		tor.Close()
		t.Fatal("opened an unrelated folder as the payload")
	}
	if _, err := os.Stat(filepath.Join(dir, "theirs", "b")); !os.IsNotExist(err) {
		t.Fatalf("b was left behind (err %v)", err)
	}
}

// With the caller's own storage, files on disk are not ours to judge: an
// unrelated file at the payload path must not stop New.
func TestNewWithCallerStorageIgnoresDisk(t *testing.T) {
	tf, _ := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, tf.Name), []byte("unrelated"), 0o644); err != nil {
		t.Fatal(err)
	}
	tor, err := New(t.Context(), tf, Config{OutputDir: dir, Storage: piece.NewMemStorage(tf.Length)})
	if err != nil {
		t.Fatalf("New with caller storage: %v", err)
	}
	tor.Close()
}

// One matching piece is not enough: a non-matching piece that holds data
// would be overwritten. Only zeros or correct bytes may be written over.
func TestNewRefusesFileWithOneMatchingPiece(t *testing.T) {
	tf, payload := testTorrent(t, "http://127.0.0.1:1/announce")
	dir := t.TempDir()
	data := bytes.Repeat([]byte{'x'}, len(payload))
	copy(data, payload[:tf.PieceLength]) // first piece matches by chance
	path := filepath.Join(dir, tf.Name)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if tor, err := New(t.Context(), tf, Config{OutputDir: dir}); err == nil {
		tor.Close()
		t.Fatal("opened a file whose other pieces hold unrelated data")
	}
	if got, _ := os.ReadFile(path); !bytes.Equal(got, data) {
		t.Fatal("the file was changed")
	}
}

// Peers on the internet over IPv4 get the router's ports; LAN and IPv6
// peers get ours, as a router may not loop back and IPv6 has no NAT.
func TestPublicPorts(t *testing.T) {
	mapped := portmap.Status{State: portmap.StateMapped, External: netip.MustParseAddrPort("203.0.113.5:51413"), UDPPort: 51414}
	for _, tc := range []struct {
		ip       string
		s        portmap.Status
		tcp, udp uint16
	}{
		{"198.51.100.7", mapped, 51413, 51414},
		{"::ffff:198.51.100.7", mapped, 51413, 51414},
		{"192.168.1.20", mapped, 6881, 6881},
		{"127.0.0.1", mapped, 6881, 6881},
		{"2001:db8::7", mapped, 6881, 6881},
		{"198.51.100.7", portmap.Status{}, 6881, 6881},
	} {
		if tcp, udp := publicPorts(netip.MustParseAddr(tc.ip), 6881, 6881, tc.s); tcp != tc.tcp || udp != tc.udp {
			t.Errorf("%s: ports %d/%d, want %d/%d", tc.ip, tcp, udp, tc.tcp, tc.udp)
		}
	}
}
