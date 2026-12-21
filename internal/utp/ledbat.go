package utp

import "time"

// LEDBAT (BEP 29): grow the window while the queueing delay we add is
// under target, shrink it above, so bulk transfers yield to other traffic.
// A conn starts in slow start, doubling the window each RTT, until the
// queueing delay reaches half the target or a packet is lost or times
// out; it never goes back, so a long-lived conn ramps aggressively once.
const (
	target        = 100 * time.Millisecond
	gainPerRTT    = 3000 // bytes the window may grow per RTT at most
	minWindow     = maxSend
	initialWindow = 10 * maxSend
	baseSpan      = time.Minute // the base delay is the least of this minute and the last
)

type ledbat struct {
	maxWindow float64
	slowStart bool
	rtt       time.Duration // the conn's estimate, set by it
	lastCut   time.Time
	cur, prev struct {
		start time.Time
		min   time.Duration
	}
}

func newLedbat() *ledbat { return &ledbat{maxWindow: initialWindow, slowStart: true} }

func (l *ledbat) window() int { return int(l.maxWindow) }

// onAck grows or shrinks the window for acked bytes, given the one-way
// delay the ack reports (offset by an unknown constant: only differences
// count).
func (l *ledbat) onAck(acked int, delay time.Duration, now time.Time) {
	if l.cur.start.IsZero() || now.Sub(l.cur.start) >= baseSpan {
		l.prev = l.cur
		l.cur.start, l.cur.min = now, delay
	}
	l.cur.min = min(l.cur.min, delay)
	base := l.cur.min
	if !l.prev.start.IsZero() {
		base = min(base, l.prev.min)
	}
	queued := delay - base
	if queued >= target/2 {
		l.slowStart = false
	}
	if l.slowStart {
		l.maxWindow += float64(acked) // a window of acks, one RTT, doubles it
	} else {
		offTarget := float64(target-queued) / float64(target)
		l.maxWindow += gainPerRTT * offTarget * float64(acked) / l.maxWindow
	}
	l.maxWindow = min(max(l.maxWindow, minWindow), maxSendBuf)
}

// onLoss halves the window, at most once per RTT, and ends slow start.
func (l *ledbat) onLoss(now time.Time) {
	l.slowStart = false
	if !l.lastCut.IsZero() && now.Sub(l.lastCut) < l.rtt {
		return
	}
	l.lastCut = now
	l.maxWindow = max(l.maxWindow/2, minWindow)
}

// onTimeout drops the window to one packet and ends slow start.
func (l *ledbat) onTimeout() { l.maxWindow, l.slowStart = minWindow, false }
