//go:build !linux

package piece

import "os"

// preallocateFile sets f's size; without fallocate the space stays sparse.
func preallocateFile(f *os.File, size int64) error {
	return f.Truncate(size)
}
