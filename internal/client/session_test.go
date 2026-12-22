package client

import (
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"io/fs"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/lockfile"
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
