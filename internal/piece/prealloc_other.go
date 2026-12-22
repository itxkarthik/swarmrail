//go:build !linux

package piece

import "os"

// sparse is false: preallocateFile could not reserve the space anyway.
func sparse(os.FileInfo) bool { return false }

// preallocateFile sets f's size; without fallocate the space stays sparse.
func preallocateFile(f *os.File, size int64) error {
	return f.Truncate(size)
}
