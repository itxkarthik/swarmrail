package piece

import (
	"sync"
	"sync/atomic"
)

// bufList is a bounded free list of piece buffers. Unlike sync.Pool it
// keeps at most keep buffers and never drops them behind our back.
type bufList struct {
	size, keep int
	fresh      atomic.Int64 // buffers get had to allocate

	mu   sync.Mutex
	free [][]byte
}

func newBufList(size, keep int) *bufList {
	return &bufList{size: size, keep: keep}
}

// get returns a buffer of length n; n must not exceed size.
func (l *bufList) get(n int) []byte {
	l.mu.Lock()
	if k := len(l.free); k > 0 {
		b := l.free[k-1]
		l.free = l.free[:k-1]
		l.mu.Unlock()
		return b[:n]
	}
	l.mu.Unlock()
	l.fresh.Add(1)
	return make([]byte, n, l.size)
}

// put offers b back. It is dropped when the list is full or b was not
// allocated at size.
func (l *bufList) put(b []byte) {
	if cap(b) != l.size {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.free) < l.keep {
		l.free = append(l.free, b[:0])
	}
}
