package piece

import (
	"errors"
	"io"
	"testing"
)

var _ Storage = (*FileStorage)(nil)
var _ Storage = (*MemStorage)(nil)

func TestMemStorageRoundTrip(t *testing.T) {
	s := NewMemStorage(200)
	for _, off := range []int64{0, 100} {
		if _, err := s.WriteAt([]byte("hello"), off); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 5)
		if _, err := s.ReadAt(got, off); err != nil || string(got) != "hello" {
			t.Fatalf("ReadAt(%d) = %q, %v", off, got, err)
		}
	}
	if _, err := s.ReadAt(make([]byte, 10), 195); !errors.Is(err, io.EOF) {
		t.Fatalf("read past end: err = %v, want io.EOF", err)
	}
	if _, err := s.WriteAt(make([]byte, 10), 195); err == nil {
		t.Fatal("write past end succeeded")
	}
}
