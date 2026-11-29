package piece

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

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
