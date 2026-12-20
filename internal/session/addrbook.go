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
	// maxUnverified caps addresses known only through PEX or the DHT: any
	// peer or node can make them up, and the book never forgets an address.
	maxUnverified = 2000
)

type addrState uint8

const (
	stateIdle addrState = iota
	stateDialling
	stateConnected
	stateBanned
)

// Source says where an address came from; an entry keeps every source it
// was added from.
type Source uint8

const (
	SourceTracker Source = 1 << iota
	SourceLink           // a magnet link's x.pe
	SourcePEX
	SourceDHT
	SourceLSD // a neighbour on the local network (BEP 14)

	// unverified are the sources anyone can fill with made-up addresses.
	unverified = SourcePEX | SourceDHT | SourceLSD
)

// rank orders equally overdue addresses: ones a tracker or link vouched
// for before ones only other peers told us about.
func (s Source) rank() int {
	if s&(SourceTracker|SourceLink) != 0 {
		return 0
	}
	return 1
}

type addrEntry struct {
	sources  Source
	state    addrState
	failures int
	due      time.Time // earliest next dial while idle
	lastTry  time.Time // zero if never dialled
	since    time.Time // when the current connection started
}

// AddrBook remembers every peer address we have heard of and decides which
// to dial next. It is safe for concurrent use.
type AddrBook struct {
	now            func() time.Time
	mu             sync.Mutex
	entries        map[netip.AddrPort]*addrEntry
	unverifiedOnly int                 // entries with no source but unverified ones
	banned         map[netip.Addr]bool // whole IPs, from BanIP
}

// NewAddrBook returns an empty book that reads time from now.
func NewAddrBook(now func() time.Time) *AddrBook {
	return &AddrBook{now: now, entries: make(map[netip.AddrPort]*addrEntry)}
}

// Add records addresses heard from src and returns how many were new.
// Invalid, port-0, unspecified and banned addresses are ignored; known ones
// keep their state and gain src.
func (b *AddrBook) Add(addrs []netip.AddrPort, src Source) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	added, noRoom := 0, false
	for _, ap := range addrs {
		if !ap.IsValid() || ap.Port() == 0 || ap.Addr().IsUnspecified() {
			continue
		}
		ap = netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
		if b.banned[ap.Addr()] {
			continue
		}
		if e, known := b.entries[ap]; known {
			if e.sources&^unverified == 0 && src&^unverified != 0 {
				b.unverifiedOnly--
			}
			e.sources |= src
			continue
		}
		if src&^unverified == 0 {
			if b.unverifiedOnly >= maxUnverified && (noRoom || !b.evictUnverified()) {
				noRoom = true // nothing dies during this call: scan once, not per address
				continue
			}
			b.unverifiedOnly++
		}
		b.entries[ap] = &addrEntry{sources: src}
		added++
	}
	return added
}

// evictUnverified forgets one unverified-only address that is dead: idle after a failed
// dial, or banned by IP (BanIP still refuses it if it comes back). It
// reports whether it found one. Called with b.mu held.
// shortcut: a failed address forgets its backoff, so if PEX or the DHT names it again
// it is dialled as new; wasted dials only once the cap is full. Keep a
// small evicted-address record if that dial churn shows up.
func (b *AddrBook) evictUnverified() bool {
	for ap, e := range b.entries {
		if e.sources&^unverified != 0 {
			continue
		}
		if (e.state == stateIdle && e.failures > 0) || (e.state == stateBanned && b.banned[ap.Addr()]) {
			delete(b.entries, ap)
			b.unverifiedOnly--
			return true
		}
	}
	return false
}

// Candidates returns up to limit idle addresses that are due, never-tried
// and least recently tried first, tracker and link addresses before PEX and DHT
// ones on a tie, and marks them as dialling.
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
		ex, ey := b.entries[x], b.entries[y]
		if c := ex.lastTry.Compare(ey.lastTry); c != 0 {
			return c
		}
		if c := ex.sources.rank() - ey.sources.rank(); c != 0 {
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
	e := &addrEntry{state: stateBanned}
	if old, ok := b.entries[ap]; ok {
		e.sources = old.sources // keeps the unverifiedOnly count right
	}
	b.entries[ap] = e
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
