package session

import (
	"net/netip"
	"slices"
	"sync"
	"time"
)

// Retry delays for the address book. A dropped connection is retried after
// disconnectRetry; the n-th consecutive dial failure waits
// firstFailRetry × 2^(n-1), at most maxRetry.
const (
	disconnectRetry = 30 * time.Second
	firstFailRetry  = 30 * time.Second
	maxRetry        = 30 * time.Minute
	// stableConnection is how long a connection must last before its drop
	// counts as a normal disconnect rather than a failure. It cannot tell
	// who closed the connection, so our own early closes count too.
	stableConnection = time.Minute
)

type addrState uint8

const (
	stateIdle addrState = iota
	stateDialling
	stateConnected
	stateBanned
)

type addrEntry struct {
	state    addrState
	failures int
	due      time.Time // earliest next dial while idle
	lastTry  time.Time // zero if never dialled
	since    time.Time // when the current connection started
}

// AddrBook remembers every peer address we have heard of and decides which
// to dial next. It is safe for concurrent use.
type AddrBook struct {
	now     func() time.Time
	mu      sync.Mutex
	entries map[netip.AddrPort]*addrEntry
	banned  map[netip.Addr]bool // whole IPs, from BanIP
}

// NewAddrBook returns an empty book that reads time from now.
func NewAddrBook(now func() time.Time) *AddrBook {
	return &AddrBook{now: now, entries: make(map[netip.AddrPort]*addrEntry)}
}

// Add records addresses and returns how many were new. Invalid, port-0,
// unspecified and banned addresses are ignored; known ones keep their state.
func (b *AddrBook) Add(addrs []netip.AddrPort) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	added := 0
	for _, ap := range addrs {
		if !ap.IsValid() || ap.Port() == 0 || ap.Addr().IsUnspecified() {
			continue
		}
		ap = netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
		if b.banned[ap.Addr()] {
			continue
		}
		if _, known := b.entries[ap]; known {
			continue
		}
		b.entries[ap] = &addrEntry{}
		added++
	}
	return added
}

// Candidates returns up to limit idle addresses that are due, never-tried
// and least recently tried first, and marks them as dialling.
func (b *AddrBook) Candidates(limit int) []netip.AddrPort {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	var due []netip.AddrPort
	for ap, e := range b.entries {
		if e.state == stateIdle && !now.Before(e.due) {
			due = append(due, ap)
		}
	}
	slices.SortFunc(due, func(x, y netip.AddrPort) int {
		if c := b.entries[x].lastTry.Compare(b.entries[y].lastTry); c != 0 {
			return c
		}
		return x.Compare(y) // stable order for equal times
	})
	if len(due) > limit {
		due = due[:limit]
	}
	for _, ap := range due {
		e := b.entries[ap]
		e.state = stateDialling
		e.lastTry = now
	}
	return due
}

// Connected records a successful dial.
func (b *AddrBook) Connected(ap netip.AddrPort) {
	b.update(ap, func(e *addrEntry, now time.Time) {
		e.state = stateConnected
		e.since = now
	})
}

// Disconnected records that a connection ended. One that lasted
// stableConnection is retried after disconnectRetry; a shorter one (a full
// peer hanging up on us) backs off like a failed dial.
func (b *AddrBook) Disconnected(ap netip.AddrPort) {
	b.update(ap, func(e *addrEntry, now time.Time) {
		if now.Sub(e.since) < stableConnection {
			e.backOff(now)
			return
		}
		e.failures = 0
		e.state = stateIdle
		e.due = now.Add(disconnectRetry)
	})
}

// Release returns a dialled address to the pool, due at once and without a
// failure, for a rejection that was not the peer's fault.
func (b *AddrBook) Release(ap netip.AddrPort) {
	b.update(ap, func(e *addrEntry, now time.Time) {
		e.state = stateIdle
		e.due = now
	})
}

// Failed records a failed dial and backs the address off.
func (b *AddrBook) Failed(ap netip.AddrPort) {
	b.update(ap, (*addrEntry).backOff)
}

func (e *addrEntry) backOff(now time.Time) {
	e.failures++
	wait := maxRetry
	if shift := e.failures - 1; shift < 16 { // 30 s << 16 is far past the cap
		wait = min(firstFailRetry<<shift, maxRetry)
	}
	e.state = stateIdle
	e.due = now.Add(wait)
}

// Ban stops an address from ever being dialled again, e.g. our own.
func (b *AddrBook) Ban(ap netip.AddrPort) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ap = netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
	b.entries[ap] = &addrEntry{state: stateBanned}
}

// BanIP stops every port of ip from being dialled, now and when it is
// announced again: a peer that keeps sending bad pieces.
func (b *AddrBook) BanIP(ip netip.Addr) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ip = ip.Unmap()
	if b.banned == nil {
		b.banned = map[netip.Addr]bool{}
	}
	b.banned[ip] = true
	for ap, e := range b.entries {
		if ap.Addr() == ip {
			e.state = stateBanned
		}
	}
}

// Len returns how many addresses the book holds, banned ones included.
func (b *AddrBook) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.entries)
}

func (b *AddrBook) update(ap netip.AddrPort, change func(*addrEntry, time.Time)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ap = netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
	if e, ok := b.entries[ap]; ok && e.state != stateBanned {
		change(e, b.now())
	}
}
