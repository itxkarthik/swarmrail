package session

import (
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"
)

// fakeClock is safe to advance while a Swarm reads it from another goroutine.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func newTestBook() (*AddrBook, *fakeClock) {
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	return NewAddrBook(clock.now), clock
}

var addrA = netip.MustParseAddrPort("10.0.0.1:6881")

func TestAddrBookCandidateNotRepeatedWhileDialling(t *testing.T) {
	book, _ := newTestBook()
	book.Add([]netip.AddrPort{addrA}, SourceTracker)
	if got := book.Candidates(5); !slices.Equal(got, []netip.AddrPort{addrA}) {
		t.Fatalf("first Candidates = %v, want [A]", got)
	}
	if got := book.Candidates(5); len(got) != 0 {
		t.Fatalf("second Candidates = %v, want none while A is dialling", got)
	}
}

// dueAfter checks that A becomes a candidate exactly d from now and not one
// second before.
func dueAfter(t *testing.T, book *AddrBook, clock *fakeClock, d time.Duration) {
	t.Helper()
	clock.advance(d - time.Second)
	if got := book.Candidates(1); len(got) != 0 {
		t.Fatal("due one second early")
	}
	clock.advance(time.Second)
	if got := book.Candidates(1); !slices.Equal(got, []netip.AddrPort{addrA}) {
		t.Fatalf("not due after %v", d)
	}
}

func TestAddrBookFailureBackoffDoubles(t *testing.T) {
	book, clock := newTestBook()
	book.Add([]netip.AddrPort{addrA}, SourceTracker)
	book.Candidates(1)
	for _, wait := range []time.Duration{30 * time.Second, 60 * time.Second, 120 * time.Second} {
		book.Failed(addrA)
		dueAfter(t, book, clock, wait)
	}
}

func TestAddrBookBackoffCapsAt30Minutes(t *testing.T) {
	book, clock := newTestBook()
	book.Add([]netip.AddrPort{addrA}, SourceTracker)
	for range 20 {
		book.Candidates(1)
		book.Failed(addrA)
		clock.advance(time.Hour) // always due again
	}
	book.Candidates(1)
	book.Failed(addrA)
	dueAfter(t, book, clock, 30*time.Minute)
}

func TestAddrBookDisconnectedRetriesAfter30s(t *testing.T) {
	book, clock := newTestBook()
	book.Add([]netip.AddrPort{addrA}, SourceTracker)
	book.Candidates(1)
	book.Connected(addrA)
	if got := book.Candidates(1); len(got) != 0 {
		t.Fatal("connected address offered as a candidate")
	}
	book.Disconnected(addrA)
	dueAfter(t, book, clock, 30*time.Second)
}

func TestAddrBookConnectionResetsFailures(t *testing.T) {
	book, clock := newTestBook()
	book.Add([]netip.AddrPort{addrA}, SourceTracker)
	for range 3 {
		book.Candidates(1)
		book.Failed(addrA)
		clock.advance(time.Hour)
	}
	book.Candidates(1)
	book.Connected(addrA)
	clock.advance(stableConnection)
	book.Disconnected(addrA)
	clock.advance(30 * time.Second)
	book.Candidates(1)
	book.Failed(addrA) // first failure since the connection
	dueAfter(t, book, clock, 30*time.Second)
}

func TestAddrBookBannedNeverReturned(t *testing.T) {
	book, clock := newTestBook()
	book.Add([]netip.AddrPort{addrA}, SourceTracker)
	book.Candidates(1)
	book.Ban(addrA)
	if n := book.Add([]netip.AddrPort{addrA}, SourceTracker); n != 0 {
		t.Fatalf("Add of banned address = %d, want 0", n)
	}
	clock.advance(24 * time.Hour)
	if got := book.Candidates(5); len(got) != 0 {
		t.Fatalf("banned address offered: %v", got)
	}
}

func TestAddrBookSkipsInvalid(t *testing.T) {
	book, _ := newTestBook()
	bad := []netip.AddrPort{
		{},
		netip.MustParseAddrPort("10.0.0.1:0"),
		netip.MustParseAddrPort("0.0.0.0:6881"),
		netip.MustParseAddrPort("[::]:6881"),
	}
	if n := book.Add(bad, SourceTracker); n != 0 || book.Len() != 0 {
		t.Fatalf("Add(invalid) = %d, Len = %d; want 0, 0", n, book.Len())
	}
}

func TestAddrBookReAddKeepsBackoff(t *testing.T) {
	book, clock := newTestBook()
	book.Add([]netip.AddrPort{addrA}, SourceTracker)
	book.Candidates(1)
	book.Failed(addrA)
	if n := book.Add([]netip.AddrPort{addrA}, SourceTracker); n != 0 {
		t.Fatalf("re-Add counted %d new entries", n)
	}
	dueAfter(t, book, clock, 30*time.Second)
}

func TestAddrBookCandidatesLeastRecentlyTriedFirst(t *testing.T) {
	book, clock := newTestBook()
	b := netip.MustParseAddrPort("10.0.0.2:6881")
	book.Add([]netip.AddrPort{addrA}, SourceTracker)
	book.Candidates(1)
	book.Failed(addrA) // A tried at t0
	clock.advance(time.Second)
	book.Add([]netip.AddrPort{b}, SourceTracker) // B never tried
	clock.advance(time.Hour)
	if got := book.Candidates(2); !slices.Equal(got, []netip.AddrPort{b, addrA}) {
		t.Fatalf("Candidates = %v, want [B A] (never-tried first)", got)
	}
}

// A peer that accepts us and then hangs up (often because it is full) must
// back off like a failed dial, not be retried every 30 s forever.
func TestAddrBookShortConnectionBacksOff(t *testing.T) {
	book, clock := newTestBook()
	book.Add([]netip.AddrPort{addrA}, SourceTracker)
	book.Candidates(1)
	for _, wait := range []time.Duration{30 * time.Second, 60 * time.Second, 120 * time.Second} {
		book.Connected(addrA)
		clock.advance(time.Second)
		book.Disconnected(addrA)
		dueAfter(t, book, clock, wait)
	}
}

func TestAddrBookBanIPStopsDialling(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	b := NewAddrBook(clock.now)
	a, other := netip.MustParseAddrPort("10.0.0.1:6881"), netip.MustParseAddrPort("10.0.0.2:6881")
	b.Add([]netip.AddrPort{a, other}, SourceTracker)
	b.BanIP(a.Addr())
	b.Add([]netip.AddrPort{netip.MustParseAddrPort("10.0.0.1:7000")}, SourceTracker) // same IP, new port
	clock.advance(time.Hour)
	if got := b.Candidates(10); len(got) != 1 || got[0] != other {
		t.Fatalf("Candidates = %v, want only %v", got, other)
	}
}

func TestCandidatesPreferTrackerOnTie(t *testing.T) {
	book, _ := newTestBook()
	pexA := netip.MustParseAddrPort("10.0.0.1:6881") // sorts first by address
	trackerB := netip.MustParseAddrPort("10.0.0.2:6881")
	book.Add([]netip.AddrPort{pexA}, SourcePEX)
	book.Add([]netip.AddrPort{trackerB}, SourceTracker)
	if got := book.Candidates(2); !slices.Equal(got, []netip.AddrPort{trackerB, pexA}) {
		t.Fatalf("Candidates = %v, want the tracker address first", got)
	}
}

func TestCandidatesLastTryFirst(t *testing.T) {
	book, clock := newTestBook()
	pexD := netip.MustParseAddrPort("10.0.0.4:6881")
	trackerC := netip.MustParseAddrPort("10.0.0.3:6881")
	book.Add([]netip.AddrPort{pexD}, SourcePEX)
	book.Add([]netip.AddrPort{trackerC}, SourceTracker)
	book.Candidates(1) // C, by rank
	book.Failed(trackerC)
	book.Candidates(1) // D
	book.Failed(pexD)
	clock.advance(time.Minute)
	book.Candidates(1) // both due and tried together: C again, by rank
	book.Failed(trackerC)
	clock.advance(2 * time.Minute) // both due; D waited longer
	if got := book.Candidates(2); !slices.Equal(got, []netip.AddrPort{pexD, trackerC}) {
		t.Fatalf("Candidates = %v, want the longer-untried PEX address first", got)
	}
}

func TestSourceNeverDowngrades(t *testing.T) {
	book, _ := newTestBook()
	pexA := netip.MustParseAddrPort("10.0.0.1:6881")
	trackerB := netip.MustParseAddrPort("10.0.0.2:6881")
	book.Add([]netip.AddrPort{trackerB}, SourceTracker)
	book.Add([]netip.AddrPort{trackerB}, SourcePEX)
	book.Add([]netip.AddrPort{pexA}, SourcePEX)
	if got := book.Candidates(2); !slices.Equal(got, []netip.AddrPort{trackerB, pexA}) {
		t.Fatalf("Candidates = %v: a PEX re-add downgraded the tracker address", got)
	}
}

// Peers can make up PEX addresses without end; only they are capped.
func TestPEXAddressesCapped(t *testing.T) {
	book, _ := newTestBook()
	pexAddrs := make([]netip.AddrPort, maxUnverified+10)
	for i := range pexAddrs {
		pexAddrs[i] = netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 1, byte(i >> 8), byte(i)}), 6881)
	}
	if n := book.Add(pexAddrs, SourcePEX); n != maxUnverified {
		t.Fatalf("added %d PEX addresses, want the cap %d", n, maxUnverified)
	}
	tracker := netip.MustParseAddrPort("10.2.0.1:6881")
	if n := book.Add([]netip.AddrPort{tracker}, SourceTracker); n != 1 {
		t.Fatal("a tracker address was refused at the PEX cap")
	}
}

// At the cap, a PEX address that keeps failing makes room for a new one,
// so PEX keeps finding live peers on a long run.
func TestPEXCapEvictsFailedAddress(t *testing.T) {
	book, _ := newTestBook()
	pexAddrs := make([]netip.AddrPort, maxUnverified)
	for i := range pexAddrs {
		pexAddrs[i] = netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 1, byte(i >> 8), byte(i)}), 6881)
	}
	book.Add(pexAddrs, SourcePEX)
	dead := book.Candidates(1)[0]
	book.Failed(dead)
	fresh := netip.MustParseAddrPort("10.3.0.1:6881")
	if n := book.Add([]netip.AddrPort{fresh}, SourcePEX); n != 1 {
		t.Fatal("new PEX address refused although a failed one could go")
	}
	if book.Len() != maxUnverified {
		t.Fatalf("book has %d entries, want %d", book.Len(), maxUnverified)
	}
	if n := book.Add([]netip.AddrPort{netip.MustParseAddrPort("10.3.0.2:6881")}, SourcePEX); n != 0 {
		t.Fatal("added past the cap with nothing to evict")
	}
}

// Anyone on the DHT can make up addresses too: DHT and PEX addresses
// share one cap, and a tracker vouching for one takes it off the count.
func TestDHTAddressesShareTheCap(t *testing.T) {
	book, _ := newTestBook()
	addrs := make([]netip.AddrPort, maxUnverified)
	for i := range addrs {
		addrs[i] = netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 1, byte(i >> 8), byte(i)}), 6881)
	}
	half := maxUnverified / 2
	book.Add(addrs[:half], SourcePEX)
	book.Add(addrs[half:], SourceDHT)
	extra := netip.MustParseAddrPort("10.3.0.1:6881")
	if n := book.Add([]netip.AddrPort{extra}, SourceDHT); n != 0 {
		t.Fatal("DHT address added past the shared cap")
	}
	book.Add(addrs[:1], SourceTracker) // now vouched for: frees a place
	if n := book.Add([]netip.AddrPort{extra}, SourceDHT); n != 1 {
		t.Fatal("no room after a tracker vouched for a capped address")
	}
	if n := book.Add(addrs[1:2], SourceDHT); n != 0 { // PEX and DHT: still unverified
		t.Fatal("re-adding a known address counted as new")
	}
}
