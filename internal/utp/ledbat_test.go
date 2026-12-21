package utp

import (
	"net"
	"net/netip"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

var t0 = time.Unix(1_000_000, 0)

func at(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

func TestLedbatGrowsBelowTarget(t *testing.T) {
	l := newLedbat()
	w := l.window()
	for i := range 100 {
		l.onAck(maxSend, 10*time.Millisecond, at(i)) // on the base delay: no queue
	}
	if l.window() <= w {
		t.Fatalf("window %d, was %d: should grow with no queueing delay", l.window(), w)
	}
}

func TestLedbatShrinksAboveTarget(t *testing.T) {
	l := newLedbat()
	l.onAck(maxSend, 0, at(0)) // the base
	for i := range 50 {
		l.onAck(maxSend, 20*time.Millisecond, at(i+1))
	}
	w := l.window()
	for i := range 50 {
		l.onAck(maxSend, 300*time.Millisecond, at(i+100))
	}
	if l.window() >= w {
		t.Fatalf("window %d, was %d: should shrink 200 ms over target", l.window(), w)
	}
}

// The base is the minimum over the last two minutes: an old low sample
// ages out.
func TestLedbatBaseAgesOut(t *testing.T) {
	l := newLedbat()
	l.onAck(maxSend, 0, at(0))
	for i := range 200 { // 150 ms of delay, for three minutes
		l.onAck(maxSend, 150*time.Millisecond, at(i*1000))
	}
	w := l.window()
	for i := range 50 { // still 150 ms: by now that is the base, so no queue
		l.onAck(maxSend, 150*time.Millisecond, at(200_000+i))
	}
	if l.window() <= w {
		t.Fatalf("window %d, was %d: the old base should have aged out", l.window(), w)
	}
}

func TestLedbatHalvesOncePerRTT(t *testing.T) {
	l := newLedbat()
	l.rtt = 100 * time.Millisecond
	l.maxWindow = 100_000
	l.onLoss(at(0))
	if l.window() != 50_000 {
		t.Fatalf("after a loss: %d, want 50000", l.window())
	}
	l.onLoss(at(10))
	if l.window() != 50_000 {
		t.Fatalf("second loss within an RTT: %d, want 50000", l.window())
	}
	l.onLoss(at(150))
	if l.window() != 25_000 {
		t.Fatalf("loss an RTT later: %d, want 25000", l.window())
	}
}

func TestLedbatFloor(t *testing.T) {
	l := newLedbat()
	for i := range 40 {
		l.onLoss(at(i * 1000))
	}
	l.onAck(maxSend, 0, at(50_000))
	for i := range 100 {
		l.onAck(maxSend, 5*time.Second, at(50_001+i))
	}
	l.onTimeout()
	if l.window() != minWindow {
		t.Fatalf("window %d, want the %d floor", l.window(), minWindow)
	}
}

// stream writes on w until the test ends; drain reads r, counting bytes.
func stream(t *testing.T, w, r net.Conn) *atomic.Int64 {
	var n atomic.Int64
	buf := make([]byte, 64<<10)
	go func() {
		for {
			if _, err := w.Write(buf); err != nil {
				return
			}
		}
	}()
	go func() {
		b := make([]byte, 64<<10)
		for {
			k, err := r.Read(b)
			n.Add(int64(k))
			if err != nil {
				return
			}
		}
	}()
	return &n
}

func (l *link) bottleneck(rate float64, limit int) {
	l.mu.Lock()
	l.rate, l.limit = rate, limit
	l.mu.Unlock()
}

// On a 1.5 MB/s link with a 1.5 MB queue, LEDBAT keeps about 100 ms
// queued (a fixed 64 KiB window would queue 43 ms).
func TestLedbatHoldsTarget(t *testing.T) {
	p := newPair(t)
	p.ab.bottleneck(1.5e6, 1.5e6)
	ca, cb := p.connect(t)
	stream(t, ca, cb)
	time.Sleep(3 * time.Second)
	var delays []time.Duration
	for range 20 {
		delays = append(delays, p.ab.queueDelay())
		time.Sleep(100 * time.Millisecond)
	}
	slices.Sort(delays)
	if d := delays[len(delays)/2]; d < 60*time.Millisecond || d > 160*time.Millisecond {
		t.Fatalf("median queueing delay %v, want 60-160ms (all: %v)", d, delays)
	}
}

// rate is the bytes a second n counts over d.
func rate(n *atomic.Int64, d time.Duration) float64 {
	start := n.Load()
	time.Sleep(d)
	return float64(n.Load()-start) / d.Seconds()
}

// A flow that does not yield takes 90% of the link: uTP gives way, and
// takes the link back when it stops.
func TestLedbatYields(t *testing.T) {
	const link = 1e6
	p := newPair(t)
	p.ab.bottleneck(link, 1e6)
	ca, cb := p.connect(t)
	got := stream(t, ca, cb)
	time.Sleep(2 * time.Second)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { // 9 junk datagrams of 1000 bytes every 10 ms: 0.9 MB/s
		defer close(done)
		junk := make([]byte, 1000) // version 0: B drops it
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				for range 9 {
					_ = p.ab.WriteTo(junk, p.addrB)
				}
			}
		}
	}()
	time.Sleep(time.Second)
	if r := rate(got, 2*time.Second); r > 0.3*link {
		t.Errorf("uTP kept %.0f B/s beside the other flow, want under 30%% of the link", r)
	}
	close(stop)
	<-done
	time.Sleep(2 * time.Second)
	if r := rate(got, time.Second); r < 0.7*link {
		t.Errorf("uTP at %.0f B/s 3s after the other flow stopped, want over 70%% of the link", r)
	}
}

// In steady state the receiver acks every second DATA packet.
func TestDelayedAcks(t *testing.T) {
	p := newPair(t)
	ca, cb := p.connect(t)
	var data, acks atomic.Int64
	p.ab.set(func(_ int, pk packet) action {
		if pk.h.typ == stData {
			data.Add(1)
		}
		return action{}
	})
	p.ba.set(func(_ int, pk packet) action {
		if pk.h.typ == stState {
			acks.Add(1)
		}
		return action{}
	})
	transfer(t, ca, cb, random(1<<20))
	if r := float64(acks.Load()) / float64(data.Load()); r < 0.4 || r > 0.65 {
		t.Fatalf("%d acks for %d DATA (%.2f), want about one per two", acks.Load(), data.Load(), r)
	}
}

// A connected peer that goes quiet, as libtorrent does on an idle conn
// (it sends no keepalives), keeps its conn: like libutp and TCP, only
// unacked data times a conn out.
func TestIdleConnStaysOpen(t *testing.T) {
	i, k := halfOpenTimeout, keepAlive
	t.Cleanup(func() { halfOpenTimeout, keepAlive = i, k }) // after the pair's cleanup stops its timers
	halfOpenTimeout, keepAlive = 300*time.Millisecond, 100*time.Millisecond
	p := newPair(t)
	p.connect(t)
	p.ba.set(func(int, packet) action { return action{drop: true} })
	time.Sleep(3 * halfOpenTimeout)
	if conns(p.a) != 1 {
		t.Fatal("a quiet connected conn timed out")
	}
}

// ackWindow acks one window's worth of bytes at delay, as one RTT would.
func ackWindow(l *ledbat, delay time.Duration, start int) {
	for i, left := 0, l.window(); left > 0; i, left = i+1, left-maxSend {
		l.onAck(min(left, maxSend), delay, at(start+i))
	}
}

// Slow start: with no queue, a window's worth of acks doubles the window.
func TestSlowStartDoublesPerRTT(t *testing.T) {
	l := newLedbat()
	w := l.window()
	ackWindow(l, 10*time.Millisecond, 0)
	if l.window() < 2*w-maxSend {
		t.Fatalf("window %d after one RTT from %d, want about double", l.window(), w)
	}
}

// grows reports how much one RTT of acks at no queueing delay grows l.
func grows(l *ledbat, start int) int {
	w := l.window()
	ackWindow(l, 0, start)
	return l.window() - w
}

// Queueing delay at half the target ends slow start for good: later RTTs
// grow by LEDBAT's gain at most, even once the delay falls back.
func TestSlowStartExitsAtHalfTarget(t *testing.T) {
	l := newLedbat()
	l.onAck(maxSend, 0, at(0)) // the base
	for i := range 3 {
		ackWindow(l, 0, 1000*(i+1))
	}
	l.onAck(maxSend, target/2, at(10_000))
	if g := grows(l, 20_000); g > gainPerRTT+1 {
		t.Fatalf("grew %d in an RTT after the delay reached %v, want at most %d", g, target/2, gainPerRTT)
	}
}

// A loss in slow start halves the window and ends slow start.
func TestSlowStartExitsOnLoss(t *testing.T) {
	l := newLedbat()
	l.rtt = 100 * time.Millisecond
	ackWindow(l, 0, 0)
	ackWindow(l, 0, 1000)
	w := l.window()
	l.onLoss(at(5000))
	if l.window() != w/2 {
		t.Fatalf("window %d after a loss from %d, want half", l.window(), w)
	}
	if g := grows(l, 10_000); g > gainPerRTT+1 {
		t.Fatalf("grew %d in an RTT after a loss, want at most %d", g, gainPerRTT)
	}
}

// A timeout ends slow start too, and nothing restarts it: a long-lived conn
// does not ramp aggressively again after a stall.
func TestSlowStartNoReentry(t *testing.T) {
	l := newLedbat()
	ackWindow(l, 0, 0)
	l.onTimeout()
	for i := range 5 {
		if g := grows(l, 10_000*(i+1)); g > gainPerRTT+1 {
			t.Fatalf("RTT %d after a timeout grew %d, want at most %d", i, g, gainPerRTT)
		}
	}
}

// setDelay gives both directions of p a one-way delay of rtt/2.
func setDelay(p *pair, rtt time.Duration) {
	for _, l := range []*link{p.ab, p.ba} {
		l.mu.Lock()
		l.delay = rtt / 2
		l.mu.Unlock()
	}
}

// On a 300 ms path slow start reaches 90% of the reachable rate (the
// 5 MB/s link, or 1 MiB of send buffer a round trip if less) within 5 s;
// LEDBAT's 3000 B/RTT alone took over 30 s.
func TestSlowStartHighRTT(t *testing.T) {
	const linkRate, rtt = 5e6, 300 * time.Millisecond
	p := newPair(t)
	p.ab.bottleneck(linkRate, 1e6)
	setDelay(p, rtt)
	ca, cb := p.connect(t)
	got := stream(t, ca, cb)
	want := 0.9 * min(linkRate, maxSendBuf/rtt.Seconds())
	start := time.Now()
	for best := 0.0; best < want; {
		if time.Since(start) > 5*time.Second {
			t.Fatalf("best %.2f MB/s after 5 s, want %.2f MB/s", best/1e6, want/1e6)
		}
		best = max(best, rate(got, 500*time.Millisecond))
	}
}

// flood sends bytesPerSec of junk (version 0: dropped by the receiver)
// over l until stop closes: a flow that never backs off.
func flood(l *link, to netip.AddrPort, bytesPerSec float64, stop <-chan struct{}) {
	junk := make([]byte, 1000)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
			for range int(bytesPerSec / 100 / 1000) {
				_ = l.WriteTo(junk, to)
			}
		}
	}
}

// After slow start a 100 ms conn holds LEDBAT's queue: slow start has
// ended once the link is full, and beside a flow that never backs off the
// queue settles under twice the target although the link buffers 400 ms.
func TestSlowStartThenYields(t *testing.T) {
	const linkRate = 5e6
	p := newPair(t)
	p.ab.bottleneck(linkRate, 2e6) // 400 ms of queue
	setDelay(p, 100*time.Millisecond)
	ca, cb := p.connect(t)
	stream(t, ca, cb)
	time.Sleep(4 * time.Second)
	c := ca.(*conn)
	c.mu.Lock()
	ss := c.cc.slowStart
	c.mu.Unlock()
	if ss {
		t.Fatal("still in slow start with the link full")
	}
	stop := make(chan struct{})
	defer close(stop)
	go flood(p.ab, p.addrB, 0.6*linkRate, stop)
	time.Sleep(5 * time.Second)
	var sum time.Duration
	for range 20 {
		sum += p.ab.queueDelay()
		time.Sleep(100 * time.Millisecond)
	}
	if avg := sum / 20; avg > 2*target {
		t.Fatalf("queue %v beside a flow that never backs off, want under %v", avg, 2*target)
	}
}
