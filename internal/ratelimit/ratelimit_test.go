package ratelimit

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time      { return c.t }
func (c *clock) add(d time.Duration) { c.t = c.t.Add(d) }

func fakeLimiter(rate int64) (*Limiter, *clock) {
	c := &clock{t: time.Unix(1e9, 0)}
	l := New(rate)
	l.now = c.now
	l.last = c.t
	return l, c
}

// The bucket starts empty, so a fresh limit never begins with a burst,
// and holds at most a quarter second of tokens.
func TestRefillAndBurst(t *testing.T) {
	l, c := fakeLimiter(1_000_000)
	if got := l.Available(); got != 0 {
		t.Fatalf("fresh limiter has %d bytes", got)
	}
	c.add(100 * time.Millisecond)
	if got := l.Available(); got != 100_000 {
		t.Fatalf("after 100ms: %d bytes, want 100000", got)
	}
	c.add(time.Hour)
	if got := l.Available(); got != 250_000 {
		t.Fatalf("after an hour: %d bytes, want the 250000 burst", got)
	}
	slow, c := fakeLimiter(1000)
	c.add(time.Hour)
	if got := slow.Available(); got != minBurst {
		t.Fatalf("slow limit burst %d, want %d: at least two blocks", got, minBurst)
	}
}

func TestTakeGoesIntoDebt(t *testing.T) {
	l, c := fakeLimiter(1_000_000)
	l.Take(400_000)
	if got := l.Available(); got != 0 {
		t.Fatalf("in debt: %d available", got)
	}
	if got := l.Delay(16_000); got != 416*time.Millisecond {
		t.Fatalf("delay %s, want 416ms", got)
	}
	c.add(416 * time.Millisecond)
	if got := l.Available(); got != 16_000 {
		t.Fatalf("debt paid: %d available, want 16000", got)
	}
}

func TestUnlimited(t *testing.T) {
	for name, l := range map[string]*Limiter{"nil": nil, "zero": New(0)} {
		l.Take(1 << 30)
		if l.Available() != math.MaxInt || l.Delay(1<<30) != 0 || l.Rate() != 0 {
			t.Errorf("%s: limits", name)
		}
		if err := l.Wait(context.Background(), 1<<30); err != nil {
			t.Errorf("%s: wait: %v", name, err)
		}
	}
}

// Changing the limit applies to waiters at once: lifting a slow limit
// must not leave an uploader asleep for minutes.
func TestSetRateWakesWaiters(t *testing.T) {
	l := New(1000)
	done := make(chan error, 1)
	go func() { done <- l.Wait(context.Background(), 1<<20) }()
	time.Sleep(20 * time.Millisecond)
	l.SetRate(0)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter still asleep after the limit was lifted")
	}
	if l.Rate() != 0 {
		t.Fatalf("rate %d", l.Rate())
	}
}

func TestWaitEndsWithContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := New(1000).Wait(ctx, 1<<20); err == nil {
		t.Fatal("wait outlived its context")
	}
}

// Takers that wait for every block move bytes at the limit, within 5%.
func TestWaitHoldsTheRate(t *testing.T) {
	const rate, block = 2_000_000, 16 << 10
	l := New(rate)
	start := time.Now()
	moved := 0
	for time.Since(start) < 500*time.Millisecond {
		if err := l.Wait(context.Background(), block); err != nil {
			t.Fatal(err)
		}
		moved += block
	}
	got := float64(moved) / time.Since(start).Seconds()
	if got > rate*1.05 || got < rate*0.95 {
		t.Fatalf("moved %.0f bytes/s, want %d within 5%%", got, rate)
	}
}

// A waiter pays only its own debt: one that queues behind it must not push
// it back, or uploads bunch up and leave together.
func TestWaitIsNotDelayedByLaterWaiters(t *testing.T) {
	const rate, n = 1_000_000, 100_000 // each waits 100 ms of refill
	l := New(rate)
	start := time.Now()
	first := make(chan time.Duration)
	go func() {
		l.Wait(context.Background(), n)
		first <- time.Since(start)
	}()
	time.Sleep(10 * time.Millisecond)
	if err := l.Wait(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	if got := time.Since(start); got < 180*time.Millisecond {
		t.Errorf("second waiter done after %v, want about 200ms", got)
	}
	if got := <-first; got > 160*time.Millisecond {
		t.Errorf("first waiter done after %v, want about 100ms", got)
	}
}

// Bytes sent while unlimited are free: capping later must not make new
// sends pay for them.
func TestWaitUnlimitedLeavesNoDebt(t *testing.T) {
	l := New(0)
	if err := l.Wait(context.Background(), 100<<20); err != nil {
		t.Fatal(err)
	}
	l.SetRate(1_000_000)
	time.Sleep(20 * time.Millisecond)
	if got := l.Available(); got == 0 {
		t.Fatal("no allowance 20ms after capping: unlimited sends left a debt")
	}
}

// A child is never allowed more than its parent: the parent is the
// session-wide ceiling.
func TestChildCappedByParent(t *testing.T) {
	parent, c := fakeLimiter(100_000)
	child := NewChild(parent, 0)
	child.now, child.last = c.now, c.t
	c.add(time.Second)
	if got, max := child.Available(), parent.Available(); got > max {
		t.Fatalf("child may take %d, parent only %d", got, max)
	}
	before := parent.Available()
	child.Take(20_000)
	if got := parent.Available(); got != before-20_000 {
		t.Fatalf("parent has %d after the child took 20000, want %d", got, before-20_000)
	}
	if d := child.Delay(25_000); d != parent.Delay(25_000) {
		t.Fatalf("child delay %v, parent %v: the slower must win", d, parent.Delay(25_000))
	}
}

// rateThrough moves blocks through lims, each waiting on its own limiter,
// for d, and returns the combined bytes per second.
func rateThrough(t *testing.T, d time.Duration, lims ...*Limiter) float64 {
	t.Helper()
	const block = 16 << 10
	start := time.Now()
	var moved atomic.Int64
	var wg sync.WaitGroup
	for _, l := range lims {
		wg.Go(func() {
			for time.Since(start) < d {
				if err := l.Wait(context.Background(), block); err != nil {
					t.Error(err)
					return
				}
				moved.Add(block)
			}
		})
	}
	wg.Wait()
	return float64(moved.Load()) / time.Since(start).Seconds()
}

func TestChildOwnLimit(t *testing.T) {
	const rate = 1_000_000
	if got := rateThrough(t, 500*time.Millisecond, NewChild(New(0), rate)); got > rate*1.05 || got < rate*0.95 {
		t.Fatalf("moved %.0f bytes/s, want %d within 5%%", got, rate)
	}
}

func TestSiblingsShareParent(t *testing.T) {
	const rate = 1_000_000
	parent := New(rate)
	if got := rateThrough(t, 500*time.Millisecond, NewChild(parent, 0), NewChild(parent, 0)); got > rate*1.1 {
		t.Fatalf("two children moved %.0f bytes/s, want at most their parent's %d", got, rate)
	}
}
