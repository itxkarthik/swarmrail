package piece

import (
	"fmt"
	"io"
)

// Storage holds a torrent's payload. Offsets are torrent-global: byte 0 is
// the first byte of the first file. FileStorage is the real one; MemStorage
// keeps everything in memory for tests.
type Storage interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	// Sync makes what was written durable: the resume file must never
	// vouch for a piece still only in the page cache.
	Sync() error
}

// MemStorage is a Storage backed by one byte slice.
type MemStorage struct{ b []byte }

// NewMemStorage returns an empty in-memory payload of size bytes.
func NewMemStorage(size int64) *MemStorage { return &MemStorage{b: make([]byte, size)} }

// Sync does nothing: memory is as durable as it gets.
func (s *MemStorage) Sync() error { return nil }

// ReadAt reads from off; a range past the end returns io.EOF.
func (s *MemStorage) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off > int64(len(s.b)) {
		return 0, io.EOF
	}
	n := copy(p, s.b[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// WriteAt writes p at off; a range past the end is an error.
func (s *MemStorage) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 || off+int64(len(p)) > int64(len(s.b)) {
		return 0, fmt.Errorf("range %d+%d is outside the payload", off, len(p))
	}
	return copy(s.b[off:], p), nil
}

// Close does nothing.
func (s *MemStorage) Close() error { return nil }
