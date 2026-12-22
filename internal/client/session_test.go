package client

import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/lockfile"
	"github.com/itxkarthik/swarmrail/internal/magnet"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// testSession is a session on a free port with nothing that reaches past
// the machine, closed when the test ends.
func testSession(t *testing.T, cfg SessionConfig) *Session {
	t.Helper()
	s, err := NewSession(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// Every torrent of a session announces the session's one peer ID.
func TestSessionSharedPeerID(t *testing.T) {
	s := testSession(t, SessionConfig{})
	var trackers []*fakeTracker
	for range 2 {
		ft, url := newFakeTracker(t)
		tf, _ := testTorrent(t, url)
		if _, err := s.AddTorrent(t.Context(), tf, TorrentConfig{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length)}); err != nil {
			t.Fatal(err)
		}
		trackers = append(trackers, ft)
	}
	port := int(s.sh.Port)
	for i, ft := range trackers {
		waitUntil(t, "an announce", func() bool { return len(ft.events(port)) > 0 })
		if got := ft.events(port)[0].peerID; got != string(s.sh.PeerID[:]) {
			t.Fatalf("torrent %d announced peer ID %q, want the session's %q", i, got, s.sh.PeerID[:])
		}
	}
}

// The session's download limit holds across its torrents together.
func TestSessionGlobalLimit(t *testing.T) {
	const limit = 2_000_000
	s := testSession(t, SessionConfig{MaxDown: limit})
	var ids []ID
	for range 3 {
		ft, url := newFakeTracker(t)
		tf, payload := sizedTorrent(t, url, 32, 256<<10) // 8 MiB each: downloading all through the window
		// 4.5 MB/s offered together: only the session's limit holds them to 2.
		seeder := newSeeder(t, tf, payload, Config{MaxUp: 1_500_000})
		t.Cleanup(func() { seeder.Close() })
		seeder.Start(t.Context())
		waitUntil(t, "seeder announce", func() bool { return len(ft.events(int(seeder.Stats().Port))) > 0 })
		id, err := s.AddTorrent(t.Context(), tf, TorrentConfig{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length)})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	moved := func() (n uint64) {
		for _, id := range ids {
			n += s.get(id).m.TransferredBytes()
		}
		return n
	}
	waitUntil(t, "all three downloading", func() bool {
		for _, id := range ids {
			if s.get(id).m.TransferredBytes() == 0 {
				return false
			}
		}
		return true
	})
	time.Sleep(500 * time.Millisecond)
	b0, t0 := moved(), time.Now()
	time.Sleep(3 * time.Second)
	if got := float64(moved()-b0) / time.Since(t0).Seconds(); got > limit*1.1 {
		t.Fatalf("three torrents moved %.0f bytes/s together, want at most %d", got, limit*11/10)
	}
}

// The session opens UDP only for the DHT or uTP, and a uTP socket only
// for uTP.
func TestSessionUDPFollowsConfig(t *testing.T) {
	for _, c := range []struct {
		cfg          SessionConfig
		udp, utpSock bool
	}{
		{SessionConfig{UTP: true}, true, true},
		{SessionConfig{DHT: true, DHTBootstrap: []string{}}, true, false},
		{SessionConfig{}, false, false},
	} {
		s := testSession(t, c.cfg)
		if (s.ep != nil) != c.udp || (s.sh.UTP != nil) != c.utpSock {
			t.Errorf("%+v: UDP endpoint %v, uTP socket %v", c.cfg, s.ep != nil, s.sh.UTP != nil)
		}
	}
}

// -port 0 gives the listener and the DHT one port number, so the router
// can map both.
func TestFreePortServesTCPAndUDP(t *testing.T) {
	port, err := freePort()
	if err != nil {
		t.Fatal(err)
	}
	addr := net.JoinHostPort("", strconv.Itoa(port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("TCP %d: %v", port, err)
	}
	defer ln.Close()
	pc, err := net.ListenPacket("udp", addr)
	if err != nil {
		t.Fatalf("UDP %d: %v", port, err)
	}
	pc.Close()
}

const deadTracker = "http://127.0.0.1:1/announce"

// diskTorrent writes a .torrent for name (a single file, or a folder of
// paths) of 1000-byte files and returns its path. With write, the payload
// is in saveDir too, complete.
func diskTorrent(t *testing.T, saveDir, name string, write bool, paths ...string) (string, *torrent.TorrentFile) {
	t.Helper()
	info := map[string]any{"name": name, "piece length": 16384}
	var payload []byte
	files := map[string][]byte{}
	if len(paths) == 0 {
		files[filepath.Join(saveDir, name)] = make([]byte, 1000)
		info["length"] = 1000
	} else {
		var list []any
		for _, p := range paths {
			files[filepath.Join(saveDir, name, p)] = make([]byte, 1000)
			list = append(list, map[string]any{"length": 1000, "path": []any{p}})
		}
		info["files"] = list
	}
	for _, p := range sortedKeys(files) {
		rand.Read(files[p])
		payload = append(payload, files[p]...)
	}
	var hashes []byte
	for i := 0; i < len(payload); i += 16384 {
		h := sha1.Sum(payload[i:min(i+16384, len(payload))])
		hashes = append(hashes, h[:]...)
	}
	info["pieces"] = string(hashes)
	raw, err := bencode.Marshal(map[string]any{"announce": deadTracker, "info": info})
	if err != nil {
		t.Fatal(err)
	}
	tf, err := torrent.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if write {
		for p, b := range files {
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	path := filepath.Join(t.TempDir(), name+".torrent")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return path, tf
}

// sortedKeys is files in the order the torrent lists them: diskTorrent's
// paths are single names, so sorted order is the torrent's only if the
// caller lists them sorted, which the tests do.
func sortedKeys(m map[string][]byte) []string { return slices.Sorted(maps.Keys(m)) }

func stateSession(t *testing.T, dir string) *Session {
	t.Helper()
	return testSession(t, SessionConfig{StateDir: dir})
}

func entryOf(t *testing.T, s *Session, id ID) Entry {
	t.Helper()
	for _, e := range s.List() {
		if e.ID == id {
			return e
		}
	}
	t.Fatalf("torrent %s not in the session", id)
	return Entry{}
}

func dirFiles(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			out = append(out, p)
		}
		return nil
	})
	return out
}

func TestAddDuplicate(t *testing.T) {
	save := t.TempDir()
	src, _ := diskTorrent(t, save, "a.bin", true)
	s := stateSession(t, t.TempDir())
	id, err := s.Add(t.Context(), src, TorrentConfig{OutputDir: save})
	if err != nil {
		t.Fatal(err)
	}
	if id2, err := s.Add(t.Context(), src, TorrentConfig{OutputDir: save}); !errors.Is(err, ErrExists) || id2 != id {
		t.Fatalf("second Add: %s, %v; want %s, ErrExists", id2, err, id)
	}
	if n := len(s.List()); n != 1 {
		t.Fatalf("%d torrents listed, want 1", n)
	}
}

func TestAddOverlappingFiles(t *testing.T) {
	save := t.TempDir()
	a, _ := diskTorrent(t, save, "same", false) // nothing on disk yet: Open alone cannot tell
	b, _ := diskTorrent(t, save, "same", false) // another torrent, same file name
	s := stateSession(t, t.TempDir())
	if _, err := s.Add(t.Context(), a, TorrentConfig{OutputDir: save}); err != nil {
		t.Fatal(err)
	}
	before := dirFiles(t, save)
	if _, err := s.Add(t.Context(), b, TorrentConfig{OutputDir: save}); err == nil {
		t.Fatal("added a torrent whose files overlap another's")
	}
	if after := dirFiles(t, save); !slices.Equal(before, after) {
		t.Fatalf("files %v became %v", before, after)
	}
}

func TestAddNestedOverlap(t *testing.T) {
	for _, singleFirst := range []bool{true, false} {
		save := t.TempDir()
		single, _ := diskTorrent(t, filepath.Join(save, "x"), "y", false) // x/y as a single file
		folder, _ := diskTorrent(t, save, "x", false, "y")                // x/ holding y
		first, firstDir, second, secondDir := single, filepath.Join(save, "x"), folder, save
		if !singleFirst {
			first, firstDir, second, secondDir = folder, save, single, filepath.Join(save, "x")
		}
		s := stateSession(t, t.TempDir())
		if _, err := s.Add(t.Context(), first, TorrentConfig{OutputDir: firstDir}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Add(t.Context(), second, TorrentConfig{OutputDir: secondDir + "/."}); err == nil {
			t.Fatalf("single first %v: added a torrent at the same path", singleFirst)
		}
	}
}

func TestInterruptedAddRemove(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	_, orphan := diskTorrent(t, save, "orphan.bin", false)
	if err := saveMetainfo(state, orphan); err != nil {
		t.Fatal(err)
	}
	_, lost := diskTorrent(t, save, "lost.bin", false)
	mag := strings.Repeat("ef", 20)
	if err := saveSession(state, sessionFile{Version: sessionVersion, Torrents: []entry{
		{InfoHash: lost.InfoHash.String(), Source: "/gone/lost.torrent", SaveDir: save},
		{InfoHash: mag, Source: "magnet:?xt=urn:btih:" + mag, SaveDir: save},
	}}); err != nil {
		t.Fatal(err)
	}
	s := stateSession(t, state)
	if _, err := os.Stat(metainfoPath(state, orphan.InfoHash)); !os.IsNotExist(err) {
		t.Fatalf("orphan metainfo still there (err %v)", err)
	}
	if e := entryOf(t, s, lost.InfoHash); e.State != StateError || e.Err == nil || !strings.Contains(e.Err.Error(), "metainfo missing") {
		t.Fatalf("entry without metainfo: %v, %v", e.State, e.Err)
	}
	var magID ID
	hex.Decode(magID[:], []byte(mag))
	if e := entryOf(t, s, magID); e.State != StateFetching || e.Stats != nil {
		t.Fatalf("magnet without metainfo: %v, stats %v", e.State, e.Stats)
	}
}

func TestRemoveSparesOtherTorrent(t *testing.T) {
	save := t.TempDir()
	a, _ := diskTorrent(t, save, "A", true, "1", "2")
	b, _ := diskTorrent(t, save, "B", true, "1", "2")
	s := stateSession(t, t.TempDir())
	ida, err := s.Add(t.Context(), a, TorrentConfig{OutputDir: save})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(t.Context(), b, TorrentConfig{OutputDir: save}); err != nil {
		t.Fatal(err)
	}
	bFiles := dirFiles(t, filepath.Join(save, "B"))
	if err := s.Remove(ida, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(save, "A")); !os.IsNotExist(err) {
		t.Fatalf("A's folder still there (err %v)", err)
	}
	if got := dirFiles(t, filepath.Join(save, "B")); !slices.Equal(got, bFiles) || len(got) != 2 {
		t.Fatalf("B's files %v became %v", bFiles, got)
	}
}

func TestRemoveDeletesOnlyItsFiles(t *testing.T) {
	for _, del := range []bool{false, true} {
		state, save := t.TempDir(), t.TempDir()
		src, tf := diskTorrent(t, save, "a.bin", true)
		sibling := filepath.Join(save, "sibling.txt")
		os.WriteFile(sibling, []byte("mine"), 0o644)
		s := stateSession(t, state)
		id, err := s.Add(t.Context(), src, TorrentConfig{OutputDir: save})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Remove(id, del); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(sibling); err != nil {
			t.Fatalf("delete %v: sibling gone: %v", del, err)
		}
		_, err = os.Stat(filepath.Join(save, "a.bin"))
		if del != os.IsNotExist(err) {
			t.Fatalf("delete %v: payload stat err %v", del, err)
		}
		if _, err := os.Stat(metainfoPath(state, tf.InfoHash)); !os.IsNotExist(err) {
			t.Fatalf("delete %v: metainfo kept (err %v)", del, err)
		}
		if len(s.List()) != 0 {
			t.Fatalf("delete %v: still listed", del)
		}
		if f, _ := loadSession(state); len(f.Torrents) != 0 {
			t.Fatalf("delete %v: still in session.json", del)
		}
	}
}

// A torrent added from a file stays in the session after that file is
// deleted.
func TestSurvivesDeletedSource(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	src, tf := diskTorrent(t, save, "a.bin", true)
	s, err := NewSession(t.Context(), SessionConfig{StateDir: state})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(t.Context(), src, TorrentConfig{OutputDir: save}); err != nil {
		t.Fatal(err)
	}
	os.Remove(src)
	s.Close()
	s = stateSession(t, state)
	e := entryOf(t, s, tf.InfoHash)
	if e.Err != nil || e.Stats == nil || e.Name != "a.bin" || e.Stats.PiecesDone != e.Stats.PiecesTotal {
		t.Fatalf("reopened entry: %+v", e)
	}
}

func TestSecondSessionLocked(t *testing.T) {
	state := t.TempDir()
	stateSession(t, state)
	s, err := NewSession(t.Context(), SessionConfig{StateDir: state})
	if !errors.Is(err, lockfile.ErrLocked) {
		if s != nil {
			s.Close()
		}
		t.Fatalf("second session: %v, want lockfile.ErrLocked", err)
	}
}

func TestBadEntryDoesNotStopSession(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	a, tfa := diskTorrent(t, save, "a.bin", true)
	b, tfb := diskTorrent(t, save, "b.bin", true)
	s, err := NewSession(t.Context(), SessionConfig{StateDir: state})
	if err != nil {
		t.Fatal(err)
	}
	for _, src := range []string{a, b} {
		if _, err := s.Add(t.Context(), src, TorrentConfig{OutputDir: save}); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	os.Remove(metainfoPath(state, tfa.InfoHash))
	s = stateSession(t, state)
	if e := entryOf(t, s, tfa.InfoHash); e.State != StateError {
		t.Fatalf("bad entry: %v", e.State)
	}
	if e := entryOf(t, s, tfb.InfoHash); e.Err != nil || e.Stats == nil {
		t.Fatalf("good entry: %+v", e)
	}
	if l := s.List(); l[0].ID != tfa.InfoHash || l[1].Position != 1 {
		t.Fatalf("queue order lost: %+v", l)
	}
}

// clockSession is a session whose clock the test moves.
func clockSession(t *testing.T, cfg SessionConfig, clock *atomic.Int64) *Session {
	t.Helper()
	clock.Store(time.Now().UnixNano())
	s, err := newSession(t.Context(), cfg, hooks{now: func() time.Time { return time.Unix(0, clock.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// leech downloads tf whole from s and returns the leecher, still running.
func leech(t *testing.T, s *Session, tf *torrent.TorrentFile, maxDown int64) *Torrent {
	t.Helper()
	l, err := New(t.Context(), tf, Config{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length), MaxDown: maxDown,
		Peers: []netip.AddrPort{netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), s.sh.Port)}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	l.Start(t.Context())
	return l
}

func TestPauseReleasesAtOnce(t *testing.T) {
	save := t.TempDir()
	s := testSession(t, SessionConfig{MaxDownloads: 1})
	_, a := diskTorrent(t, save, "a.bin", false)
	_, b := diskTorrent(t, save, "b.bin", false)
	for _, tf := range []*torrent.TorrentFile{a, b} {
		if _, err := s.AddTorrent(t.Context(), tf, TorrentConfig{OutputDir: save}); err != nil {
			t.Fatal(err)
		}
	}
	if ea, eb := entryOf(t, s, a.InfoHash), entryOf(t, s, b.InfoHash); ea.State != StateDownloading || eb.State != StateQueued {
		t.Fatalf("before: a %v, b %v", ea.State, eb.State)
	}
	if err := s.Pause(a.InfoHash); err != nil {
		t.Fatal(err)
	}
	if ea, eb := entryOf(t, s, a.InfoHash), entryOf(t, s, b.InfoHash); ea.State != StatePaused || eb.State != StateDownloading {
		t.Fatalf("right after Pause: a %v, b %v", ea.State, eb.State)
	}
	if s.get(a.InfoHash).Running() || !s.get(b.InfoHash).Running() {
		t.Fatal("paused torrent still running, or the next one not started")
	}
}

func TestCompleteMovesToSeedQueue(t *testing.T) {
	ft, url := newFakeTracker(t)
	tf, payload := sizedTorrent(t, url, 4, 16<<10)
	seeder := newSeeder(t, tf, payload, Config{})
	defer seeder.Close()
	seeder.Start(t.Context())
	waitUntil(t, "seeder announce", func() bool { return len(ft.events(int(seeder.Stats().Port))) > 0 })

	save := t.TempDir()
	s := testSession(t, SessionConfig{MaxSeeds: 1})
	_, other := diskTorrent(t, save, "s.bin", true)
	if _, err := s.AddTorrent(t.Context(), other, TorrentConfig{OutputDir: save}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddTorrent(t.Context(), tf, TorrentConfig{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length)}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "completed, queued", func() bool {
		e := entryOf(t, s, tf.InfoHash)
		return e.State == StateQueued && e.Stats.PiecesDone == e.Stats.PiecesTotal
	})
	if s.get(tf.InfoHash).Running() {
		t.Fatal("completed torrent still running with the seed slots full")
	}
	if err := s.Pause(other.InfoHash); err != nil {
		t.Fatal(err)
	}
	if e := entryOf(t, s, tf.InfoHash); e.State != StateSeeding || e.Stats.PiecesDone != e.Stats.PiecesTotal {
		t.Fatalf("once a seed slot freed: %v, %d/%d pieces", e.State, e.Stats.PiecesDone, e.Stats.PiecesTotal)
	}
}

func TestPauseDuringFetch(t *testing.T) {
	s := testSession(t, SessionConfig{MaxDownloads: 1})
	fetches := make(chan context.Context, 4)
	s.hooks.fetch = func(ctx context.Context, _ magnet.Link, _ TorrentConfig) (*torrent.TorrentFile, error) {
		fetches <- ctx
		<-ctx.Done()
		return nil, ctx.Err()
	}
	next := func() context.Context {
		select {
		case ctx := <-fetches:
			return ctx
		case <-time.After(5 * time.Second):
			t.Fatal("no metadata fetch started")
			return nil
		}
	}
	id, err := s.Add(t.Context(), "magnet:?xt=urn:btih:"+strings.Repeat("ab", 20)+"&tr=http://127.0.0.1:1/announce", TorrentConfig{OutputDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	fetch := next()
	save := t.TempDir()
	_, q := diskTorrent(t, save, "q.bin", false)
	if _, err := s.AddTorrent(t.Context(), q, TorrentConfig{OutputDir: save}); err != nil {
		t.Fatal(err)
	}
	if e := entryOf(t, s, id); e.State != StateFetching || entryOf(t, s, q.InfoHash).State != StateQueued {
		t.Fatalf("before: magnet %v, queued %v", e.State, entryOf(t, s, q.InfoHash).State)
	}
	if err := s.Pause(id); err != nil {
		t.Fatal(err)
	}
	if fetch.Err() == nil {
		t.Fatal("Pause returned with the fetch still going")
	}
	if e, eq := entryOf(t, s, id), entryOf(t, s, q.InfoHash); e.State != StatePaused || eq.State != StateDownloading {
		t.Fatalf("after Pause: magnet %v, queued %v", e.State, eq.State)
	}
	if err := s.Resume(id); err != nil {
		t.Fatal(err)
	}
	if e := entryOf(t, s, id); e.State != StateQueued {
		t.Fatalf("resumed behind a full slot: %v", e.State)
	}
	if err := s.Pause(q.InfoHash); err != nil {
		t.Fatal(err)
	}
	next()
	if e := entryOf(t, s, id); e.State != StateFetching {
		t.Fatalf("slot free again: magnet %v", e.State)
	}
}

// A ratio limit reached across two runs stops the torrent, and it stays
// finished.
func TestSeedProgressAcrossRestart(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	src, tf := diskTorrent(t, save, "a.bin", true)
	open := func() *Session {
		s, err := NewSession(t.Context(), SessionConfig{StateDir: state})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	id, err := s.Add(t.Context(), src, TorrentConfig{OutputDir: save, SeedRatio: 1.5})
	if err != nil {
		t.Fatal(err)
	}
	leech(t, s, tf, 0)
	waitUntil(t, "a full upload", func() bool { return entryOf(t, s, id).Stats.Uploaded >= uint64(tf.Length) })
	s.Close()
	if f, _ := loadSession(state); f.Torrents[0].Uploaded < uint64(tf.Length) || f.Torrents[0].Finished {
		t.Fatalf("saved after run 1: %+v", f.Torrents[0])
	}
	s = open()
	if e := entryOf(t, s, id); e.State != StateSeeding || e.Stats.Uploaded < uint64(tf.Length) {
		t.Fatalf("reopened: %v, uploaded %d", e.State, e.Stats.Uploaded)
	}
	leech(t, s, tf, 0)
	waitUntil(t, "finished", func() bool { return entryOf(t, s, id).State == StateFinished })
	s.Close()
	s = stateSession(t, state)
	if e := entryOf(t, s, id); e.State != StateFinished || s.get(id).Running() {
		t.Fatalf("reopened again: %v, running %v", e.State, s.get(id).Running())
	}
}

func TestQueueAndForcePersist(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	s, err := NewSession(t.Context(), SessionConfig{StateDir: state, MaxDownloads: 1})
	if err != nil {
		t.Fatal(err)
	}
	var ids []ID
	for _, name := range []string{"a", "b", "c"} {
		src, tf := diskTorrent(t, save, name, false)
		if _, err := s.Add(t.Context(), src, TorrentConfig{OutputDir: save}); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, tf.InfoHash)
	}
	if err := s.Move(ids[2], -5); err != nil { // clamped to the top
		t.Fatal(err)
	}
	if err := s.ForceStart(ids[1], true); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = testSession(t, SessionConfig{StateDir: state, MaxDownloads: 1})
	var order []ID
	for _, e := range s.List() {
		order = append(order, e.ID)
	}
	if want := []ID{ids[2], ids[0], ids[1]}; !slices.Equal(order, want) {
		t.Fatalf("order %v, want %v", order, want)
	}
	if e := entryOf(t, s, ids[1]); !e.Force || e.State != StateDownloading {
		t.Fatalf("force-started entry after restart: force %v, %v", e.Force, e.State)
	}
	if e := entryOf(t, s, ids[0]); e.State != StateQueued {
		t.Fatalf("second in queue with one slot: %v", e.State)
	}
}

// An idle seed loses its slot but keeps serving the peer it has.
func TestIdleSeedKeepsServing(t *testing.T) {
	save := t.TempDir()
	var clock atomic.Int64
	s := clockSession(t, SessionConfig{MaxSeeds: 1}, &clock)
	var names []string
	for i := range 64 {
		names = append(names, fmt.Sprintf("%03d", i))
	}
	_, a := diskTorrent(t, save, "A", true, names...) // 64 KB: seconds at the leecher's limit
	_, b := diskTorrent(t, save, "b.bin", true)
	for _, tf := range []*torrent.TorrentFile{a, b} {
		if _, err := s.AddTorrent(t.Context(), tf, TorrentConfig{OutputDir: save}); err != nil {
			t.Fatal(err)
		}
	}
	l := leech(t, s, a, 8<<10)
	waitUntil(t, "the leecher receiving", func() bool { return l.Stats().Completed > 0 })
	s.reschedule()
	clock.Add(int64(idleWindow + time.Second))
	s.reschedule()
	if ea, eb := entryOf(t, s, a.InfoHash), entryOf(t, s, b.InfoHash); ea.State != StateSeedingIdle || eb.State != StateSeeding {
		t.Fatalf("after 5 quiet minutes: A %v, B %v", ea.State, eb.State)
	}
	got := l.Stats().Completed
	waitUntil(t, "more blocks from the idle seed", func() bool { return l.Stats().Completed > got })
	if !s.get(a.InfoHash).Running() || s.get(a.InfoHash).m.PeerCount() == 0 {
		t.Fatal("idle seed stopped serving")
	}
}

// Ctrl-C ends the session's context: a seed cut off by that has not
// reached its seed limit, and is not saved as finished.
func TestCancelledSessionNotFinished(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	src, tf := diskTorrent(t, save, "a.bin", true)
	ctx, cancel := context.WithCancel(t.Context())
	s, err := NewSession(ctx, SessionConfig{StateDir: state})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(t.Context(), src, TorrentConfig{OutputDir: save}); err != nil {
		t.Fatal(err)
	}
	cancel()
	waitUntil(t, "the run to end", func() bool { ended, _ := s.get(tf.InfoHash).ended(); return ended })
	s.reschedule()
	s.Close()
	if f, _ := loadSession(state); f.Torrents[0].Finished {
		t.Fatal("seed cut off by the session's end saved as finished")
	}
}

// Merge sees the saved settings, and what it returns is used and saved.
func TestSettingsMerge(t *testing.T) {
	state := t.TempDir()
	var sawOK []bool
	open := func(merge func(Settings) Settings) *Session {
		s, err := NewSession(t.Context(), SessionConfig{StateDir: state, Merge: func(saved Settings, ok bool) Settings {
			sawOK = append(sawOK, ok)
			return merge(saved)
		}})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open(func(Settings) Settings {
		return Settings{MaxDownloads: 2, MaxSeeds: 4, SaveDir: "/data", Encryption: "require", MaxUp: 1000}
	})
	if got := s.Settings(); got.MaxSeeds != 4 {
		t.Fatalf("settings %+v; want MaxSeeds 4", got)
	}
	if down, up := s.GlobalLimits(); down != 0 || up != 1000 {
		t.Fatalf("limits %d/%d, want 0/1000", down, up)
	}
	s.Close()
	s = open(func(saved Settings) Settings { saved.MaxSeeds = 7; return saved })
	defer s.Close()
	if got := s.Settings(); got.MaxSeeds != 7 || got.MaxDownloads != 2 || got.SaveDir != "/data" || got.Encryption != "require" {
		t.Fatalf("second run %+v", got)
	}
	if !slices.Equal(sawOK, []bool{false, true}) {
		t.Fatalf("Merge saw saved settings %v, want [false true]", sawOK)
	}
}

// A torrent nothing can find peers or data for is refused, not left
// waiting forever.
func TestAddRefusesSourceless(t *testing.T) {
	dir := t.TempDir()
	s := testSession(t, SessionConfig{}) // no DHT, no LSD
	raw, err := bencode.Marshal(map[string]any{"info": map[string]any{"length": 1, "name": "a", "piece length": 16384, "pieces": strings.Repeat("x", 20)}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "a.torrent")
	os.WriteFile(path, raw, 0o644)
	if _, err := s.Add(t.Context(), path, TorrentConfig{OutputDir: dir}); !errors.Is(err, ErrNoSources) {
		t.Fatalf("trackerless .torrent: %v", err)
	}
	if _, err := s.Add(t.Context(), "magnet:?xt=urn:btih:"+strings.Repeat("ab", 20), TorrentConfig{OutputDir: dir}); !errors.Is(err, ErrNoSources) {
		t.Fatalf("bare magnet: %v", err)
	}
	if _, err := s.Add(t.Context(), "magnet:?dn=x", TorrentConfig{OutputDir: dir}); err == nil || !strings.Contains(err.Error(), "info hash") {
		t.Fatalf("magnet without a hash: %v", err)
	}
	if _, err := s.Add(t.Context(), filepath.Join(dir, "missing.torrent"), TorrentConfig{OutputDir: dir}); err == nil || !strings.Contains(err.Error(), "reading torrent file") {
		t.Fatalf("missing file: %v", err)
	}
	tf, err := torrent.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeCache(CachePath(dir, tf.InfoHash), tf); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(t.Context(), "magnet:?xt=urn:btih:"+tf.InfoHash.String(), TorrentConfig{OutputDir: dir}); !errors.Is(err, ErrNoSources) {
		t.Fatalf("cached trackerless magnet: %v", err)
	}
	if len(s.List()) != 0 {
		t.Fatalf("refused torrents listed: %+v", s.List())
	}
}

// A magnet's x.pe peers are dialled for the download too.
func TestAddMagnetKeepsLinkPeers(t *testing.T) {
	save := t.TempDir()
	s := testSession(t, SessionConfig{})
	_, tf := diskTorrent(t, save, "a.bin", false)
	if err := writeCache(CachePath(save, tf.InfoHash), tf); err != nil {
		t.Fatal(err)
	}
	id, err := s.Add(t.Context(), "magnet:?xt=urn:btih:"+tf.InfoHash.String()+"&x.pe=127.0.0.1:1", TorrentConfig{OutputDir: save})
	if err != nil {
		t.Fatal(err)
	}
	if p := s.get(id).cfg.Peers; len(p) != 1 || p[0].String() != "127.0.0.1:1" {
		t.Fatalf("torrent peers %v", p)
	}
}

// Limits changed while running (from the TUI) are saved like the rest.
func TestGlobalLimitsSaved(t *testing.T) {
	state := t.TempDir()
	s, err := NewSession(t.Context(), SessionConfig{StateDir: state})
	if err != nil {
		t.Fatal(err)
	}
	s.SetGlobalLimits(2000, 3000)
	s.Close()
	s, err = NewSession(t.Context(), SessionConfig{StateDir: state, Merge: func(saved Settings, _ bool) Settings { return saved }})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if down, up := s.GlobalLimits(); down != 2000 || up != 3000 {
		t.Fatalf("limits after restart %d/%d, want 2000/3000", down, up)
	}
}

// countingStorage counts payload reads.
type countingStorage struct {
	piece.Storage
	n *atomic.Int64
}

func (c countingStorage) ReadAt(p []byte, off int64) (int, error) {
	c.n.Add(1)
	return c.Storage.ReadAt(p, off)
}

// countReads makes every torrent opened from now on count its payload
// reads; the result gives the count for a torrent name.
func countReads(t *testing.T) func(name string) int64 {
	var mu sync.Mutex
	reads := map[string]*atomic.Int64{}
	old := openStorage
	openStorage = func(dir string, tf *torrent.TorrentFile, resume, prealloc bool) (piece.Storage, error) {
		s, err := old(dir, tf, resume, prealloc)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		defer mu.Unlock()
		if reads[tf.Name] == nil {
			reads[tf.Name] = new(atomic.Int64)
		}
		return countingStorage{s, reads[tf.Name]}, nil
	}
	t.Cleanup(func() { openStorage = old })
	return func(name string) int64 {
		mu.Lock()
		defer mu.Unlock()
		if n := reads[name]; n != nil {
			return n.Load()
		}
		return 0
	}
}

// completeSession adds a finished torrent for each name, from data on
// disk, then closes the session.
func completeSession(t *testing.T, state, save string, names ...string) map[string]*torrent.TorrentFile {
	t.Helper()
	s, err := NewSession(t.Context(), SessionConfig{StateDir: state})
	if err != nil {
		t.Fatal(err)
	}
	tfs := map[string]*torrent.TorrentFile{}
	for _, n := range names {
		path, tf := diskTorrent(t, save, n, true)
		if _, err := s.Add(t.Context(), path, TorrentConfig{OutputDir: save}); err != nil {
			t.Fatal(err)
		}
		tfs[n] = tf
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return tfs
}

// complete reports whether the session's torrent named name has every
// piece.
func complete(t *testing.T, s *Session, name string) bool {
	t.Helper()
	for _, e := range s.List() {
		if e.Name == name {
			st, _ := s.Torrent(e.ID)
			return st != nil && st.PiecesDone == st.PiecesTotal
		}
	}
	t.Fatalf("%s is not in the session", name)
	return false
}

// corrupt flips the first byte of file.
func corrupt(t *testing.T, file string) {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if err := os.WriteFile(file, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestFastResumeSkipsHashing(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	completeSession(t, state, save, "a.bin", "b.bin", "c.bin")
	reads := countReads(t)
	s := testSession(t, SessionConfig{StateDir: state})
	for _, n := range []string{"a.bin", "b.bin", "c.bin"} {
		if got := reads(n); got != 0 {
			t.Errorf("%s: %d payload reads while opening", n, got)
		}
		if !complete(t, s, n) {
			t.Errorf("%s not complete after a fast resume", n)
		}
	}
}

func TestFastResumeMismatchRechecksOnlyThat(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	completeSession(t, state, save, "a.bin", "b.bin", "c.bin")
	b := filepath.Join(save, "b.bin")
	corrupt(t, b)
	if err := os.Chtimes(b, time.Now(), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	reads := countReads(t)
	s := testSession(t, SessionConfig{StateDir: state})
	if reads("a.bin") != 0 || reads("c.bin") != 0 || reads("b.bin") == 0 {
		t.Fatalf("reads: a %d, b %d, c %d; want only b's", reads("a.bin"), reads("b.bin"), reads("c.bin"))
	}
	if complete(t, s, "b.bin") || !complete(t, s, "a.bin") {
		t.Fatal("b's corrupted piece was kept, or a's lost")
	}
}

// A state file from before fast resume (no version, no file stamps) is
// verified in full, as before.
func TestFastResumeV1Fallback(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	tf := completeSession(t, state, save, "a.bin")["a.bin"]
	v1, err := json.Marshal(map[string]any{"info_hash": tf.InfoHash.String(), "bitfield": []byte{0x80}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(piece.StateFilePath(save, tf.Name, tf.InfoHash), v1, 0o644); err != nil {
		t.Fatal(err)
	}
	reads := countReads(t)
	s := testSession(t, SessionConfig{StateDir: state})
	if reads("a.bin") == 0 || !complete(t, s, "a.bin") {
		t.Fatalf("v1 state: %d reads, complete %v", reads("a.bin"), complete(t, s, "a.bin"))
	}
}

// Size and mtime are a heuristic: a byte changed in place with the mtime
// put back is trusted, until a recheck finds it.
func TestRecheckResetsBadPiece(t *testing.T) {
	state, save := t.TempDir(), t.TempDir()
	tf := completeSession(t, state, save, "a.bin")["a.bin"]
	a := filepath.Join(save, "a.bin")
	fi, err := os.Stat(a)
	if err != nil {
		t.Fatal(err)
	}
	corrupt(t, a)
	if err := os.Chtimes(a, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
	s := testSession(t, SessionConfig{StateDir: state})
	if !complete(t, s, "a.bin") {
		t.Fatal("fast resume did not trust the unchanged stamps")
	}
	if err := s.Recheck(s.List()[0].ID); err != nil {
		t.Fatal(err)
	}
	if complete(t, s, "a.bin") {
		t.Fatal("recheck kept the corrupted piece")
	}
	if got, ok := piece.LoadFastResume(save, tf); !ok || got[0] {
		t.Fatalf("saved after recheck: %v %v", got, ok)
	}
}
