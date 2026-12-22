package piece

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// A full-size file can still be sparse, left by an add without
// preallocation: preallocating reserves its space.
func TestPreallocatesSparseFile(t *testing.T) {
	dir := t.TempDir()
	tf := &torrent.TorrentFile{Name: "big.bin", Length: 1 << 20, PieceLength: 1 << 18}
	blocks := func(preallocate bool) int64 {
		t.Helper()
		pw, err := OpenFileStorage(dir, tf, true, preallocate)
		if err != nil {
			t.Fatal(err)
		}
		defer pw.Close()
		fi, err := os.Stat(filepath.Join(dir, tf.Name))
		if err != nil {
			t.Fatal(err)
		}
		return fi.Sys().(*syscall.Stat_t).Blocks * 512
	}
	blocks(false)
	if got := blocks(true); got < tf.Length {
		t.Fatalf("%d bytes reserved, want %d", got, tf.Length)
	}
}
