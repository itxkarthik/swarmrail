package utp

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

// connect dials b from a and returns both ends.
func (p *pair) connect(t *testing.T) (ca, cb net.Conn) {
	t.Helper()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := p.b.Listener().Accept()
		if err == nil {
			accepted <- c
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ca, err := p.a.DialContext(ctx, p.addrB)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	select {
	case cb = <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("no inbound conn")
	}
	t.Cleanup(func() { ca.Close(); cb.Close() })
	return ca, cb
}

func random(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

// send writes data on w in the background; the channel gets Write's error.
func send(w net.Conn, data []byte) <-chan error {
	errc := make(chan error, 1)
	go func() { _, err := w.Write(data); errc <- err }()
	return errc
}

// expect reads len(data) bytes from r and checks they are data.
func expect(t *testing.T, r net.Conn, data []byte) {
	t.Helper()
	got := make([]byte, len(data))
	_ = r.SetReadDeadline(time.Now().Add(20 * time.Second))
	if _, err := io.ReadFull(r, got); err != nil {
		t.Fatalf("read: %v", err)
	}
	_ = r.SetReadDeadline(time.Time{})
	if !bytes.Equal(got, data) {
		t.Fatal("data differs")
	}
}

// transfer sends data from w to r and checks it arrives whole.
func transfer(t *testing.T, w, r net.Conn, data []byte) {
	t.Helper()
	errc := send(w, data)
	expect(t, r, data)
	if err := <-errc; err != nil {
		t.Fatalf("write: %v", err)
	}
}

func TestDialAcceptEcho(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	ab, ba := random(1<<20), random(1<<20)
	wa, wb := send(ca, ab), send(cb, ba)
	expect(t, cb, ab)
	expect(t, ca, ba)
	for _, errc := range []<-chan error{wa, wb} {
		if err := <-errc; err != nil {
			t.Fatalf("write: %v", err)
		}
	}
}

func TestCloseGivesEOF(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	if _, err := ca.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	ca.Close()
	_ = cb.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(cb)
	if err != nil || string(got) != "hello" {
		t.Fatalf("read %q, %v; want hello then EOF", got, err)
	}
	if _, err := ca.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("write after Close: %v", err)
	}
}

func conns(s *Socket) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func waitFor(t *testing.T, what string, f func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !f(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// Both ends close at once: each FIN is acked and both conns go away.
func TestSimultaneousClose(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	go ca.Close()
	cb.Close()
	waitFor(t, "both conns to be gone", func() bool { return conns(p.a) == 0 && conns(p.b) == 0 })
}

func TestDialNoAnswer(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.ab.set(func(int, packet) action { return action{drop: true} })
	start := time.Now()
	_, err := p.a.DialContext(t.Context(), p.addrB)
	if !errors.Is(err, ErrRefused) {
		t.Fatalf("dial: %v, want ErrRefused", err)
	}
	if d := time.Since(start); d < 6*time.Second || d > 8*time.Second {
		t.Fatalf("gave up after %v, want 7s (SYNs at 0, 1, 3s)", d)
	}
	if conns(p.a) != 0 {
		t.Fatal("failed dial left state")
	}
}

func TestDialContextCancel(t *testing.T) {
	p := newPair(t)
	p.ab.set(func(int, packet) action { return action{drop: true} })
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := p.a.DialContext(ctx, p.addrB); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("dial: %v", err)
	}
	if conns(p.a) != 0 {
		t.Fatal("cancelled dial left state")
	}
}

// MSE sets a deadline and clears it: an expired deadline, once cleared,
// must not spoil later reads.
func TestDeadlinesReusable(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	_ = cb.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	if _, err := cb.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read: %v, want a deadline error", err)
	}
	_ = cb.SetReadDeadline(time.Time{})
	transfer(t, ca, cb, []byte("after"))
}

// A Write blocked because the peer stopped acking returns once the conn
// is closed.
func TestCloseUnblocksWrite(t *testing.T) {
	p := newPair(t)
	ca, _ := p.connect(t)
	p.ba.set(func(int, packet) action { return action{drop: true} }) // no more acks
	errc := make(chan error, 1)
	go func() { _, err := ca.Write(make([]byte, 4<<20)); errc <- err }()
	time.Sleep(100 * time.Millisecond)
	ca.Close()
	select {
	case err := <-errc:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("write: %v, want net.ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Write still blocked after Close")
	}
}

// A dial whose random id is taken by a live conn to the same peer picks
// another.
func TestConnIDCollision(t *testing.T) {
	ids := []uint16{7, 7, 9}
	f := randID
	t.Cleanup(func() { randID = f })
	randID = func() uint16 { id := ids[0]; ids = ids[1:]; return id }
	p := newPair(t)
	first, _ := p.connect(t)
	second, _ := p.connect(t)
	if a, b := first.(*conn).recvID, second.(*conn).recvID; a != 7 || b != 9 {
		t.Fatalf("recv ids %d and %d, want 7 and 9", a, b)
	}
}

func TestRemoteAddrIsUDP(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	if ra, ok := ca.RemoteAddr().(*net.UDPAddr); !ok || ra.AddrPort() != p.addrB {
		t.Fatalf("dialer's remote %v", ca.RemoteAddr())
	}
	if ra, ok := cb.RemoteAddr().(*net.UDPAddr); !ok || ra.AddrPort() != p.addrA {
		t.Fatalf("acceptor's remote %v", cb.RemoteAddr())
	}
	if la, ok := cb.LocalAddr().(*net.UDPAddr); !ok || la.Port != 2000 {
		t.Fatalf("local %v", cb.LocalAddr())
	}
}
