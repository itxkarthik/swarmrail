package utp

import (
	"bytes"
	"net/netip"
	"sync"
	"testing"
	"time"
)

// action is what a link does with one datagram.
type action struct {
	drop, dup bool
	hold      int // deliver after this many later datagrams have passed
}

// link carries datagrams one way to a Socket: in order unless a rule
// holds one back, after a fixed delay, through an optional bottleneck of
// rate bytes a second that drops what overflows a queue of limit bytes.
type link struct {
	dst  *Socket
	from netip.AddrPort

	mu       sync.Mutex
	n        int // datagrams seen, numbering them for rules
	rule     func(n int, p packet) action
	delay    time.Duration
	rate     float64
	limit    int
	lastOut  time.Time // when the bottleneck's last datagram leaves
	held     []heldDatagram
	q        chan delivery
	sent     int // datagrams that went through
	closed   bool
	stopOnce sync.Once
	drained  chan struct{} // closed once q's goroutine has returned
}

type heldDatagram struct {
	b     []byte
	after int
}

type delivery struct {
	b  []byte
	at time.Time
}

func newLink(dst *Socket, from netip.AddrPort) *link {
	l := &link{dst: dst, from: from, q: make(chan delivery, 1<<16), drained: make(chan struct{})}
	go func() {
		defer close(l.drained)
		for d := range l.q {
			time.Sleep(time.Until(d.at))
			l.dst.Handle(d.b, l.from)
		}
	}()
	return l
}

func (l *link) stop() {
	l.stopOnce.Do(func() { l.mu.Lock(); l.closed = true; close(l.q); l.mu.Unlock() })
	// A delivery left running would reach the next test's Socket code,
	// racing its swap of randSeq.
	<-l.drained
}

// set replaces the rule; nil passes everything.
func (l *link) set(rule func(n int, p packet) action) {
	l.mu.Lock()
	l.rule = rule
	l.mu.Unlock()
}

func (l *link) WriteTo(b []byte, _ netip.AddrPort) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	b = bytes.Clone(b)
	var a action
	if l.rule != nil {
		p, _ := parse(b)
		a = l.rule(l.n, p)
	}
	l.n++
	var out [][]byte
	for i := 0; i < len(l.held); i++ {
		if l.held[i].after--; l.held[i].after < 0 {
			out = append(out, l.held[i].b)
			l.held = append(l.held[:i], l.held[i+1:]...)
			i--
		}
	}
	switch {
	case a.drop:
	case a.hold > 0:
		l.held = append(l.held, heldDatagram{b, a.hold})
	default:
		out = append([][]byte{b}, out...)
		if a.dup {
			out = append(out, b)
		}
	}
	for _, d := range out {
		l.enqueue(d)
	}
	return nil
}

func (l *link) enqueue(b []byte) {
	now := time.Now()
	at := now
	if l.rate > 0 {
		start := now
		if l.lastOut.After(now) {
			start = l.lastOut
		}
		if l.limit > 0 && float64(start.Sub(now))*l.rate/1e9+float64(len(b)) > float64(l.limit) {
			return // the queue is full: tail drop
		}
		l.lastOut = start.Add(time.Duration(float64(len(b)) / l.rate * 1e9))
		at = l.lastOut
	}
	l.sent++
	l.q <- delivery{b, at.Add(l.delay)}
}

// queueDelay is how long a datagram sent now waits in the bottleneck.
func (l *link) queueDelay() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return max(time.Until(l.lastOut), 0)
}

type pair struct {
	a, b         *Socket
	addrA, addrB netip.AddrPort
	ab, ba       *link // a→b and b→a
}

// newPair is two Sockets joined by a lossless, instant network.
func newPair(t *testing.T) *pair {
	t.Helper()
	p := &pair{addrA: netip.MustParseAddrPort("10.0.0.1:1000"), addrB: netip.MustParseAddrPort("10.0.0.2:2000")}
	var ab, ba linkWriter
	p.a, p.b = NewSocket(&ab, 1000), NewSocket(&ba, 2000)
	p.ab, p.ba = newLink(p.b, p.addrA), newLink(p.a, p.addrB)
	ab.l, ba.l = p.ab, p.ba
	t.Cleanup(func() { p.a.Close(); p.b.Close(); p.ab.stop(); p.ba.stop() })
	return p
}

// linkWriter lets a Socket be made before its link.
type linkWriter struct{ l *link }

func (w *linkWriter) WriteTo(b []byte, to netip.AddrPort) error { return w.l.WriteTo(b, to) }
