package client

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

func testSessionFile() sessionFile {
	return sessionFile{
		Version: sessionVersion,
		Settings: Settings{MaxDown: 1 << 20, MaxSeeds: 3, MaxDownloads: 2, SaveDir: "/data", Port: 6881,
			Encryption: "prefer", DHT: true, LSD: true, UTP: true},
		Torrents: []entry{
			{InfoHash: strings.Repeat("ab", 20), Source: "magnet:?xt=urn:btih:" + strings.Repeat("ab", 20), SaveDir: "/data",
				SeedRatio: 2, SeedTime: time.Hour, Paused: true, Uploaded: 12345, Seeded: 3 * time.Minute},
			{InfoHash: strings.Repeat("cd", 20), Source: "/tmp/x.torrent", SaveDir: "/other", Force: true, Finished: true,
				MaxDown: 100, MaxUp: 200, NoSeed: true, Preallocate: true},
		},
	}
}

func TestSessionRoundTrip(t *testing.T) {
	dir := t.TempDir()
	if f, err := loadSession(dir); err != nil || !reflect.DeepEqual(f, sessionFile{}) {
		t.Fatalf("missing file: %+v, %v; want the zero value and no error", f, err)
	}
	want := testSessionFile()
	if err := saveSession(dir, want); err != nil {
		t.Fatal(err)
	}
	got, err := loadSession(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("loaded %+v\nwant   %+v", got, want)
	}
}

// refused checks that loading content fails naming the file and leaves
// it as it was.
func refused(t *testing.T, content string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "session.json")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadSession(dir); err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("err = %v, want one naming %s", err, path)
	}
	if got, _ := os.ReadFile(path); string(got) != content {
		t.Fatalf("file changed to %q", got)
	}
}

func TestCorruptSessionRefused(t *testing.T) { refused(t, `{"version": 1, "torrents": [`) }

func TestNewerSessionRefused(t *testing.T) { refused(t, `{"version": 2, "torrents": []}`) }

func TestVersionlessSessionRefused(t *testing.T) { refused(t, `{}`) }

func TestFailedSaveKeepsSession(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes to read-only directories")
	}
	dir := t.TempDir()
	want := testSessionFile()
	if err := saveSession(dir, want); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o755) })
	if err := saveSession(dir, sessionFile{Version: sessionVersion}); err == nil {
		t.Fatal("save into a read-only directory succeeded")
	}
	if got, err := loadSession(dir); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("after a failed save: %+v, %v; want the earlier save", got, err)
	}
}

func TestMetainfoRoundTrip(t *testing.T) {
	dir := t.TempDir()
	raw, err := bencode.Marshal(map[string]any{"announce": "http://127.0.0.1:1/announce",
		"info": map[string]any{"length": 1, "name": "a", "piece length": 16384, "pieces": strings.Repeat("x", 20)}})
	if err != nil {
		t.Fatal(err)
	}
	tf, err := torrent.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := saveMetainfo(dir, tf); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "torrents", tf.InfoHash.String()+".torrent")); err != nil {
		t.Fatal(err)
	}
	got, err := loadMetainfo(dir, tf.InfoHash)
	if err != nil {
		t.Fatal(err)
	}
	if got.InfoHash != tf.InfoHash || got.Name != tf.Name || got.Announce != tf.Announce || got.Length != tf.Length {
		t.Fatalf("loaded %s %q %q %d, want %s %q %q %d", got.InfoHash, got.Name, got.Announce, got.Length,
			tf.InfoHash, tf.Name, tf.Announce, tf.Length)
	}
	var other ID
	other[0] = 1
	if _, err := loadMetainfo(dir, other); err == nil {
		t.Fatal("loaded metainfo that was never saved")
	}
}

// Linux folder names are bytes, not always UTF-8, which JSON cannot hold.
func TestSaveDirKeepsRawBytes(t *testing.T) {
	for _, save := range []string{"/dl/caf\xe9", "/dl/café", `"/dl"`, ""} {
		dir := t.TempDir()
		want := sessionFile{Version: sessionVersion, Settings: Settings{SaveDir: save}, Torrents: []entry{{SaveDir: save}}}
		if err := saveSession(dir, want); err != nil {
			t.Fatal(err)
		}
		if want.Torrents[0].SaveDir != save {
			t.Fatalf("saving changed the caller's entry to %q", want.Torrents[0].SaveDir)
		}
		if got, err := loadSession(dir); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: loaded %+v, %v", save, got, err)
		}
	}
}
