package piece

import (
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// sparse reports whether a file has less space reserved than its size.
func sparse(fi os.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && st.Blocks*512 < fi.Size()
}

// preallocateFile reserves size bytes for f so a full disk fails now, not
// mid-download. Filesystems without fallocate fall back to a sparse size.
func preallocateFile(f *os.File, size int64) error {
	if size == 0 {
		return nil // fallocate(2) rejects a zero length with EINVAL
	}
	err := unix.Fallocate(int(f.Fd()), 0, 0, size)
	if errors.Is(err, unix.EOPNOTSUPP) {
		return f.Truncate(size)
	}
	return err
}
