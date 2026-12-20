// Package ratelimit caps transfer rates with a token bucket counted in
// bytes. Only piece payload is charged: protocol messages are small and
// must never wait behind a limit.
package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

// minBurst lets the bucket hold two 16 KiB blocks however low the limit,
// so a block request can always be sent.
const minBurst = 32 << 10

// Limiter is a token bucket refilled at its rate in bytes per second. It
// starts empty, holds a quarter second of tokens at most, and may go into
// debt: a large take is allowed at once and later takers wait it out. A
// nil Limiter, or a rate of 0, is unlimited. It is safe for concurrent use.
type Limiter struct {
	mu      sync.Mutex
	now     func() time.Time
	rate    float64 // bytes/s; 0 = unlimited
	tokens  float64 // negative while in debt
	paid    float64 // all tokens ever refilled: a waiter's debt is paid at a fixed total
	last    time.Time
	changed chan struct{} // closed and replaced by SetRate, to wake waiters
}

// New returns a Limiter at rate bytes per second; 0 is unlimited.
func New(rate int64) *Limiter {
	l := &Limiter{now: time.Now, rate: float64(max(rate, 0)), changed: make(chan struct{})}
	l.last = l.now()
	return l
}

// SetRate changes the limit; waiters recompute their wait at once. Going
// unlimited forgives any debt.
func (l *Limiter) SetRate(rate int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refill()
	l.rate = float64(max(rate, 0))
	if l.rate == 0 {
		l.tokens = 0
	}
	l.tokens = min(l.tokens, l.burst())
	close(l.changed)
	l.changed = make(chan struct{})
}

// Rate is the limit in bytes per second; 0 is unlimited.
func (l *Limiter) Rate() int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return int64(l.rate)
}

// Available is how many bytes may be taken now without debt.
func (l *Limiter) Available() int {
	if l == nil {
		return math.MaxInt
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.rate == 0 {
		return math.MaxInt
	}
	l.refill()
	return int(max(l.tokens, 0))
}

// Take charges n bytes now, going into debt if need be.
func (l *Limiter) Take(n int) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.rate > 0 {
		l.refill()
		l.tokens -= float64(n)
	}
}

// Delay is how long until n bytes are available.
func (l *Limiter) Delay(n int) time.Duration {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.delay(float64(n))
}

// Wait charges n bytes and returns once the debt up to this charge is paid
// off, or when ctx ends: charges made after it do not hold it back.
func (l *Limiter) Wait(ctx context.Context, n int) error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	if l.rate == 0 { // unlimited: nothing to charge, as in Take
		l.mu.Unlock()
		return nil
	}
	l.refill()
	l.tokens -= float64(n)
	// Paid once refills cover the debt up to this charge; later charges
	// queue behind it and do not move it.
	target := l.paid + max(-l.tokens, 0)
	l.mu.Unlock()
	for {
		l.mu.Lock()
		l.refill()
		var d time.Duration
		if l.rate > 0 && l.paid < target {
			d = time.Duration(math.Ceil((target - l.paid) * 1e9 / l.rate))
		}
		changed := l.changed
		l.mu.Unlock()
		if d == 0 {
			return nil
		}
		timer := time.NewTimer(d)
		select {
		case <-timer.C:
		case <-changed:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

// delay is how long until the bucket holds n bytes; l.mu is held.
func (l *Limiter) delay(n float64) time.Duration {
	if l.rate == 0 {
		return 0
	}
	l.refill()
	need := n - l.tokens
	if need <= 0 {
		return 0
	}
	return time.Duration(math.Ceil(need * 1e9 / l.rate))
}

// refill adds the tokens earned since the last call; l.mu is held.
func (l *Limiter) refill() {
	now := l.now()
	if l.rate > 0 {
		add := float64(now.Sub(l.last)) * l.rate / 1e9
		l.paid += add
		l.tokens = min(l.tokens+add, l.burst())
	}
	l.last = now
}

func (l *Limiter) burst() float64 { return max(l.rate/4, minBurst) }
