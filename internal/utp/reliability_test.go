package utp

import (
	"errors"
	"net"
	"os"
	"testing"
	"time"
)

func resent(c net.Conn) int {
	cc := c.(*conn)
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.resent
}

func (l *link) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sent
}

func TestReorder(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	p.ab.set(func(n int, pk packet) action {
		if pk.h.typ == stData && n%7 == 0 && n < 700 {
			return action{hold: 3}
		}
		return action{}
	})
	transfer(t, ca, cb, random(1<<20))
}

// Ten DATA in a row lost: each is resent once, and nothing else is.
func TestBurstLoss(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	dropped := 0
	p.ab.set(func(n int, pk packet) action {
		if pk.h.typ == stData && n >= 200 && dropped < 10 {
			dropped++
			return action{drop: true}
		}
		return action{}
	})
	transfer(t, ca, cb, random(1<<20))
	if n := resent(ca); n != 10 {
		t.Fatalf("resent %d packets, want 10", n)
	}
}

func TestDuplicates(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	dup := func(int, packet) action { return action{dup: true} }
	p.ab.set(dup)
	p.ba.set(dup)
	transfer(t, ca, cb, random(1<<20))
	transfer(t, cb, ca, random(100<<10))
}

func TestSeqWraparound(t *testing.T) {
	f := randSeq
	t.Cleanup(func() { randSeq = f })
	randSeq = func() uint16 { return 0xfff0 }
	p := newPair(t)
	ca, cb := p.connect(t)
	transfer(t, ca, cb, random(1<<20))
	transfer(t, cb, ca, random(1<<20))
}

// One DATA lost among others held back a little: only the lost one is
// resent, not those the receiver acked selectively.
func TestSackNoSpuriousResend(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	p.ab.set(func(n int, pk packet) action {
		switch {
		case pk.h.typ != stData:
		case n == 100:
			return action{drop: true}
		case n%40 == 5 && n < 600:
			return action{hold: 1}
		}
		return action{}
	})
	transfer(t, ca, cb, random(1<<20))
	if n := resent(ca); n != 1 {
		t.Fatalf("resent %d packets, want 1", n)
	}
}

func TestFastRetransmitBeforeRTO(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	p.ab.set(func(n int, pk packet) action { return action{drop: pk.h.typ == stData && n == 50} })
	start := time.Now()
	transfer(t, ca, cb, random(300<<10))
	if d := time.Since(start); d >= minRTO {
		t.Fatalf("took %v: the loss waited for the retransmit timer", d)
	}
}

// A reader that stops shuts its window: the sender stalls, holding no more
// than its send buffer and probing rarely, and resumes once it reads.
func TestZeroWindow(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	data := random(3 << 20)
	errc := send(ca, data)
	time.Sleep(500 * time.Millisecond)
	before := p.ab.count()
	time.Sleep(1500 * time.Millisecond)
	if n := p.ab.count() - before; n > 4 {
		t.Fatalf("sent %d packets into a shut window in 1.5s", n)
	}
	select {
	case err := <-errc:
		t.Fatalf("Write returned while the reader was stopped: %v", err)
	default:
	}
	c := ca.(*conn)
	c.mu.Lock()
	held := c.pending.Len() + c.queued
	c.mu.Unlock()
	if held > maxSendBuf {
		t.Fatalf("sender holds %d bytes, over its %d cap", held, maxSendBuf)
	}
	expect(t, cb, data)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// A RESET drops what the reader had not read yet: Read and Write fail at
// once.
func TestResetMidStream(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	if _, err := ca.Write([]byte("unread")); err != nil {
		t.Fatal(err)
	}
	c := cb.(*conn)
	locked := func(f func() bool) func() bool {
		return func() bool { c.mu.Lock(); defer c.mu.Unlock(); return f() }
	}
	waitFor(t, "data at the reader", locked(func() bool { return c.rbuf.Len() > 0 }))
	p.a.Close() // resets its conns
	waitFor(t, "the reset", locked(func() bool { return c.err != nil }))
	if _, err := cb.Read(make([]byte, 10)); !errors.Is(err, ErrReset) {
		t.Fatalf("read: %v, want ErrReset", err)
	}
	if _, err := cb.Write([]byte("x")); !errors.Is(err, ErrReset) {
		t.Fatalf("write: %v, want ErrReset", err)
	}
}

// Six timeouts in a row with no answer end the conn.
func TestTimeoutsFailConn(t *testing.T) {
	d := minRTO
	t.Cleanup(func() { minRTO = d }) // after the pair's cleanup stops its timers
	minRTO = 10 * time.Millisecond
	p := newPair(t)
	ca, _ := p.connect(t)
	p.ba.set(func(int, packet) action { return action{drop: true} })
	if _, err := ca.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	_ = ca.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err := ca.Read(make([]byte, 1))
	if !errors.Is(err, errTimeout) || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read: %v, want the peer-timeout error", err)
	}
	if conns(p.a) != 0 {
		t.Fatal("failed conn still routed")
	}
}

// Probes into a shut window draw repeated ACKs with the window still shut:
// not duplicate ACKs, so they must not cut the congestion window.
func TestShutWindowProbesKeepWindow(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	data := random(3 << 20)
	errc := send(ca, data)
	c := ca.(*conn)
	snap := func() (float64, int) { c.mu.Lock(); defer c.mu.Unlock(); return c.cc.maxWindow, c.peerWnd }
	waitFor(t, "the shut window", func() bool { _, w := snap(); return w < maxPayload })
	before, _ := snap()
	time.Sleep(4 * time.Second) // several probes
	if after, _ := snap(); after < before {
		t.Fatalf("window %.0f -> %.0f while the peer's window was shut", before, after)
	}
	expect(t, cb, data)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}
