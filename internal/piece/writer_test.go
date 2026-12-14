package piece

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// patterned returns n bytes where every 16 KiB block has a distinct value, so
// reading the wrong block is always detectable.
func patterned(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i/blockSize + 1)
	}
	return data
}

func newTestWriter(t *testing.T, tf *torrent.TorrentFile, payload []byte) *FileStorage {
	t.Helper()
	pw, err := OpenFileStorage(t.TempDir(), tf, false, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pw.Close() })
	if _, err := pw.WriteAt(payload, 0); err != nil {
		t.Fatal(err)
	}
	return pw
}

func TestReadBlockHonoursBeginOffset(t *testing.T) {
	const pieceLen = 2 * blockSize
	payload := patterned(2 * pieceLen)
	tf := &torrent.TorrentFile{Name: "single.bin", PieceLength: pieceLen, Length: int64(len(payload))}
	pw := newTestWriter(t, tf, payload)

	for _, tc := range []struct{ index, begin uint32 }{{0, 0}, {0, blockSize}, {1, 0}, {1, blockSize}, {1, 100}} {
		got := make([]byte, blockSize-100)
		if _, err := pw.ReadAt(got, int64(tc.index)*pieceLen+int64(tc.begin)); err != nil {
			t.Fatalf("ReadBlock(%d, %d): %v", tc.index, tc.begin, err)
		}
		off := int(tc.index)*pieceLen + int(tc.begin)
		if want := payload[off : off+len(got)]; !bytes.Equal(got, want) {
			t.Fatalf("ReadBlock(%d, %d) returned bytes from the wrong offset", tc.index, tc.begin)
		}
	}
}

func TestReadBlockAcrossFileBoundary(t *testing.T) {
	const pieceLen = 2 * blockSize
	// The first file ends 1000 bytes into the second block of piece 0.
	files := []torrent.FileEntry{
		{Path: []string{"a.bin"}, Length: blockSize + 1000},
		{Path: []string{"dir", "b.bin"}, Length: 3*blockSize - 1000},
	}
	payload := patterned(4 * blockSize)
	tf := &torrent.TorrentFile{Name: "multi", PieceLength: pieceLen, Length: int64(len(payload)), Files: files}
	pw := newTestWriter(t, tf, payload)

	got := make([]byte, blockSize)
	if _, err := pw.ReadAt(got, blockSize); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload[blockSize:2*blockSize]) {
		t.Fatal("block straddling two files returned the wrong bytes")
	}
}

func TestReadBlockPastEndFails(t *testing.T) {
	payload := patterned(blockSize)
	tf := &torrent.TorrentFile{Name: "short.bin", PieceLength: blockSize, Length: int64(len(payload))}
	pw := newTestWriter(t, tf, payload)

	if _, err := pw.ReadAt(make([]byte, blockSize), 100); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("error = %v, want io.ErrUnexpectedEOF", err)
	}
}

func TestReadUploadBlockServesRequestedOffset(t *testing.T) {
	const pieceLen = 2 * blockSize
	payload := patterned(pieceLen)
	tf := &torrent.TorrentFile{Name: "upload.bin", PieceLength: pieceLen, Length: pieceLen}
	pw := newTestWriter(t, tf, payload)

	m := &Manager{totalPieces: 1, pieceLength: pieceLen, totalLength: pieceLen, completed: []bool{true}, store: pw}
	data, ok := m.readUploadBlock(peer.PieceWork{Index: 0, Begin: blockSize, Length: blockSize})
	if !ok {
		t.Fatal("readUploadBlock rejected a valid request")
	}
	if !bytes.Equal(data, payload[blockSize:]) {
		t.Fatal("upload for begin=16384 returned the piece's first block")
	}
}

func TestFileSpans(t *testing.T) {
	lengths := []int64{10, 0, 5, 20}
	tests := []struct {
		name   string
		off, n int64
		want   []span
	}{
		{"inside first file", 2, 3, []span{{file: 0, fileOff: 2, bufOff: 0, length: 3}}},
		{"skips empty file", 8, 4, []span{{0, 8, 0, 2}, {2, 0, 2, 2}}},
		{"crosses three files", 9, 10, []span{{0, 9, 0, 1}, {2, 0, 1, 5}, {3, 0, 6, 4}}},
		{"past the end", 33, 5, []span{{3, 18, 0, 2}}},
		{"empty range", 4, 0, nil},
		{"negative offset", -1, 4, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := fileSpans(lengths, tt.off, tt.n); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("fileSpans(%d, %d) = %+v, want %+v", tt.off, tt.n, got, tt.want)
			}
		})
	}
}

// A file that cannot be sized (a full disk, or here a device) must fail at
// open time, not later as a confusing WriteAt error.
func TestOpenFileStorageReportsSizingError(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("relies on truncate(/dev/null) failing with EINVAL")
	}
	tf := &torrent.TorrentFile{Name: "null", Length: 10, PieceLength: 10}
	pw, err := OpenFileStorage("/dev", tf, true, false)
	if err == nil {
		pw.Close()
		t.Fatal("NewPieceWriter succeeded although the file could not be sized")
	}
	if !strings.Contains(err.Error(), "/dev/null") {
		t.Fatalf("error %q does not name the file", err)
	}
}

func TestOpenFileStoragePreallocates(t *testing.T) {
	dir := t.TempDir()
	tf := &torrent.TorrentFile{Name: "big.bin", Length: 1 << 20, PieceLength: 1 << 18}
	pw, err := OpenFileStorage(dir, tf, false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer pw.Close()
	info, err := os.Stat(filepath.Join(dir, "big.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != tf.Length {
		t.Fatalf("size = %d, want %d", info.Size(), tf.Length)
	}
}

// BEP 47: pad files are never created and always read as zeros.
func TestFileStorageSkipsPadFiles(t *testing.T) {
	dir := t.TempDir()
	tf := &torrent.TorrentFile{Name: "bundle", Length: 8, PieceLength: 8, Files: []torrent.FileEntry{
		{Length: 3, Path: []string{"a"}},
		{Length: 1, Path: []string{".pad", "1"}, Pad: true},
		{Length: 4, Path: []string{"b"}},
	}}
	pw, err := OpenFileStorage(dir, tf, false, false)
	if err != nil {
		t.Fatal(err)
	}
	defer pw.Close()
	payload := []byte("abc\x00defg")
	if _, err := pw.WriteAt(payload, 0); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"a": "abc", "b": "defg"} {
		got, err := os.ReadFile(filepath.Join(dir, "bundle", name))
		if err != nil || string(got) != want {
			t.Errorf("%s = %q, %v; want %q", name, got, err, want)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "bundle", ".pad")); !os.IsNotExist(err) {
		t.Errorf("pad directory exists (err=%v)", err)
	}
	got := make([]byte, 8)
	if _, err := pw.ReadAt(got, 0); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("ReadPiece = %q, %v; want %q", got, err, payload)
	}
}

// fallocate(2) rejects a zero length; empty files must still preallocate.
func TestOpenFileStoragePreallocatesEmptyFile(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "bundle", Length: 4, PieceLength: 4, Files: []torrent.FileEntry{
		{Length: 0, Path: []string{"empty.txt"}},
		{Length: 4, Path: []string{"data.bin"}},
	}}
	pw, err := OpenFileStorage(t.TempDir(), tf, false, true)
	if err != nil {
		t.Fatalf("preallocating a torrent with an empty file: %v", err)
	}
	pw.Close()
}

// A file larger than the torrent says is not this torrent's payload: it is
// someone else's data, so refuse rather than cut it (with or without
// preallocation).
func TestOpenFileStorageRefusesLargerFile(t *testing.T) {
	for _, preallocate := range []bool{false, true} {
		dir := t.TempDir()
		tf := &torrent.TorrentFile{Name: "out.bin", Length: 100, PieceLength: 100, PieceHashes: make([][20]byte, 1)}
		path := filepath.Join(dir, tf.Name)
		if err := os.WriteFile(path, make([]byte, 300), 0o644); err != nil {
			t.Fatal(err)
		}
		if store, err := OpenFileStorage(dir, tf, true, preallocate); err == nil {
			store.Close()
			t.Fatalf("preallocate=%v: opened a 300-byte file for a 100-byte payload", preallocate)
		}
		if fi, err := os.Stat(path); err != nil || fi.Size() != 300 {
			t.Fatalf("preallocate=%v: file changed (err %v)", preallocate, err)
		}
	}
}

// The size checks run before any file is created or grown: refusing on the
// last file must not leave the earlier ones behind.
func TestOpenFileStorageRefusesBeforeTouchingAnyFile(t *testing.T) {
	dir := t.TempDir()
	tf := &torrent.TorrentFile{Name: "multi", Length: 30, PieceLength: 30, PieceHashes: make([][20]byte, 1),
		Files: []torrent.FileEntry{{Length: 10, Path: []string{"a"}}, {Length: 10, Path: []string{"b"}}, {Length: 10, Path: []string{"c"}}}}
	if err := os.MkdirAll(filepath.Join(dir, "multi"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "multi", "c"), make([]byte, 50), 0o644); err != nil {
		t.Fatal(err)
	}
	if store, err := OpenFileStorage(dir, tf, true, false); err == nil {
		store.Close()
		t.Fatal("opened a payload whose last file is too large")
	}
	for _, name := range []string{"a", "b"} {
		if _, err := os.Stat(filepath.Join(dir, "multi", name)); !os.IsNotExist(err) {
			t.Fatalf("%s was created before the refusal (err %v)", name, err)
		}
	}
}
