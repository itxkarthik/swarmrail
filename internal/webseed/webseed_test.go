package webseed

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/torrent"
)

func TestURLListSingleFileRange(t *testing.T) {
	file := []byte("0123456789")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/movie.bin" {
			t.Fatalf("path = %q, want /movie.bin", r.URL.Path)
		}
		if got, want := r.Header.Get("Range"), "bytes=4-7"; got != want {
			t.Fatalf("Range = %q, want %q", got, want)
		}
		w.WriteHeader(http.StatusPartialContent)
		w.Write(file[4:8])
	}))
	defer server.Close()

	tf := &torrent.TorrentFile{
		Name:        "movie.bin",
		Length:      int64(len(file)),
		PieceLength: 4,
		URLList:     []string{server.URL + "/"},
	}

	sources := NewSources(tf)
	if len(sources) != 1 {
		t.Fatalf("sources = %d, want 1", len(sources))
	}
	data, err := sources[0].FetchPiece(context.Background(), 1, 4)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "4567" {
		t.Fatalf("data = %q, want 4567", data)
	}
}

func TestBaseSourceSnapshotReportsRuntimeState(t *testing.T) {
	source := newBaseSource("https://seed.example/file")
	if got := source.Snapshot(); got.State != StateReady || got.Name != "https://seed.example/file" {
		t.Fatalf("initial snapshot = %+v, want ready", got)
	}
	source.mu.Lock()
	source.active = 1
	source.mu.Unlock()
	if got := source.Snapshot(); got.State != StateFetching {
		t.Fatalf("active snapshot = %+v, want fetching", got)
	}
	source.mu.Lock()
	source.active = 0
	source.backoffUntil = time.Now().Add(time.Minute)
	source.mu.Unlock()
	if got := source.Snapshot(); got.State != StateBackoff {
		t.Fatalf("backoff snapshot = %+v, want backoff", got)
	}
	source.Disable()
	if got := source.Snapshot(); got.State != StateDisabled {
		t.Fatalf("disabled snapshot = %+v, want disabled", got)
	}
}

func TestURLListMultiFileSpanningPiece(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/root/bundle/a.txt":
			if got, want := r.Header.Get("Range"), "bytes=0-2"; got != want {
				t.Fatalf("Range for a.txt = %q, want %q", got, want)
			}
			w.WriteHeader(http.StatusPartialContent)
			w.Write([]byte("abc"))
		case "/root/bundle/dir/b.txt":
			if got, want := r.Header.Get("Range"), "bytes=0-1"; got != want {
				t.Fatalf("Range for b.txt = %q, want %q", got, want)
			}
			w.WriteHeader(http.StatusPartialContent)
			w.Write([]byte("de"))
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
	}))
	defer server.Close()

	tf := &torrent.TorrentFile{
		Name:        "bundle",
		Length:      10,
		PieceLength: 5,
		Files: []torrent.FileEntry{
			{Length: 3, Path: []string{"a.txt"}},
			{Length: 7, Path: []string{"dir", "b.txt"}},
		},
		URLList: []string{server.URL + "/root/"},
	}

	data, err := NewSources(tf)[0].FetchPiece(context.Background(), 0, 5)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "abcde" {
		t.Fatalf("data = %q, want abcde", data)
	}
}

func TestHTTPSeedQuery(t *testing.T) {
	var infoHash [20]byte
	copy(infoHash[:], []byte("01234567890123456789"))

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got, want := r.URL.Query().Get("piece"), "2"; got != want {
			t.Fatalf("piece query = %q, want %q", got, want)
		}
		if got := r.URL.Query().Get("info_hash"); got != string(infoHash[:]) {
			t.Fatalf("info_hash query = %q", got)
		}
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "piece-two")
	}))
	defer server.Close()

	tf := &torrent.TorrentFile{
		InfoHash:    infoHash,
		Length:      27,
		PieceLength: 9,
		HTTPSeeds:   []string{server.URL + "/seed"},
	}

	data, err := NewSources(tf)[0].FetchPiece(context.Background(), 2, 9)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "piece-two" {
		t.Fatalf("data = %q, want piece-two", data)
	}
}

// Pad files hold zeros by definition (BEP 47); webseeds don't serve them.
func TestURLListSkipsPadFiles(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/root/bundle/a":
			w.WriteHeader(http.StatusPartialContent)
			w.Write([]byte("abc"))
		case "/root/bundle/b":
			w.WriteHeader(http.StatusPartialContent)
			w.Write([]byte("defg"))
		default:
			t.Errorf("requested %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	tf := &torrent.TorrentFile{
		Name: "bundle", Length: 8, PieceLength: 8,
		Files: []torrent.FileEntry{
			{Length: 3, Path: []string{"a"}},
			{Length: 1, Path: []string{".pad", "1"}, Pad: true},
			{Length: 4, Path: []string{"b"}},
		},
		URLList: []string{server.URL + "/root/"},
	}
	data, err := NewSources(tf)[0].FetchPiece(context.Background(), 0, 8)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "abc\x00defg" {
		t.Fatalf("data = %q", data)
	}
}

func TestSourceDisabledAfterThreeHashFailures(t *testing.T) {
	source := NewSources(&torrent.TorrentFile{Name: "f", Length: 1, PieceLength: 1, URLList: []string{"http://seed.example/"}})[0]
	for i := 1; i <= 2; i++ {
		if source.HashFailed() {
			t.Fatalf("disabled after %d hash failure(s), want 3", i)
		}
	}
	if !source.HashFailed() || source.Available() {
		t.Fatal("source still available after three hash failures")
	}
}
