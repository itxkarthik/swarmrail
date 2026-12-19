package dht

import (
	"net/netip"
	"slices"
	"testing"
	"time"
)

// idWithPrefix is an ID sharing exactly bits leading bits with self.
func idWithPrefix(self ID, bits int, tail byte) ID {
	id := self
	id[bits/8] ^= 0x80 >> (bits % 8)
	id[19] ^= tail
	return id
}

func addr(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }

func TestTableOneNodePerIP(t *testing.T) {
	now := time.Now()
	tb := newTable(ID{})
	a := node{id: ID{1}, addr: addr("192.0.2.1:1000")}
	tb.seen(a, now)
	tb.seen(node{id: ID{2}, addr: addr("192.0.2.1:1001")}, now) // same IP, other node
	tb.seen(node{id: ID{1}, addr: addr("192.0.2.2:1000")}, now) // same ID, other IP
	if got := tb.closest(ID{}, 8); len(got) != 1 || got[0] != a {
		t.Fatalf("table holds %v, want only %v", got, a)
	}
}

func TestTableFullBucketKeepsSpares(t *testing.T) {
	now := time.Now()
	self := ID{}
	tb := newTable(self)
	var live []node
	for i := range k + 1 {
		n := node{id: idWithPrefix(self, 3, byte(i+1)), addr: netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, byte(i + 1)}), 1)}
		tb.seen(n, now)
		live = append(live, n)
	}
	spare := live[k]
	if tb.len() != k {
		t.Fatalf("bucket holds %d, want %d", tb.len(), k)
	}
	for range maxFails {
		tb.failed(live[0].addr)
	}
	got := tb.closest(spare.id, 1)
	if tb.len() != k || len(got) != 1 || got[0] != spare {
		t.Fatalf("after a node went bad: %d nodes, closest to the spare %v", tb.len(), got)
	}
}

func TestTableClosestInXOROrder(t *testing.T) {
	now := time.Now()
	tb := newTable(ID{0xff})
	for i := 1; i <= 20; i++ {
		tb.seen(node{id: ID{byte(i)}, addr: netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, byte(i)}), 1)}, now)
	}
	got := tb.closest(ID{0x05}, 3)
	if len(got) != 3 || got[0].id != (ID{0x05}) || got[1].id != (ID{0x04}) || got[2].id != (ID{0x07}) {
		t.Fatalf("closest to 05: %v", got)
	}
}

func TestRandomIDInBucket(t *testing.T) {
	self := ID{0x5a, 0x5a}
	for i := range 160 {
		if got := commonPrefix(self, randomIDIn(self, i)); got != i {
			t.Fatalf("bucket %d: random ID shares %d bits", i, got)
		}
	}
}

// A bucket short of k nodes, empty ones up to the deepest in use included,
// is refreshed every minute until it fills; a full one every goodFor.
func TestStaleRefreshesBucketsShortOfNodes(t *testing.T) {
	now := time.Now()
	self := ID{}
	tb := newTable(self)
	for i := range k {
		tb.seen(node{id: idWithPrefix(self, 0, byte(i+1)), addr: netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, byte(i + 1)}), 1)}, now)
	}
	tb.seen(node{id: idWithPrefix(self, 3, 1), addr: addr("192.0.2.100:1")}, now)
	if got := tb.stale(now.Add(time.Minute), 160); !slices.Equal(got, []int{1, 2, 3}) {
		t.Fatalf("after a minute: refresh %v, want [1 2 3]", got)
	}
	if got := tb.stale(now.Add(time.Minute+time.Second), 160); len(got) != 0 {
		t.Fatalf("just refreshed, yet refresh %v", got)
	}
	if got := tb.stale(now.Add(goodFor), 160); !slices.Equal(got, []int{0, 1, 2, 3}) {
		t.Fatalf("after goodFor: refresh %v, want [0 1 2 3]", got)
	}
}

// Bad nodes are not pinged again, so the questionable ones behind them are.
func TestQuestionableSkipsBadNodes(t *testing.T) {
	now := time.Now()
	tb := newTable(ID{})
	bad, quiet := node{id: ID{2}, addr: addr("192.0.2.1:1")}, node{id: ID{1}, addr: addr("192.0.2.2:1")} // bad in the nearer bucket, listed first
	tb.seen(bad, now)
	tb.seen(quiet, now)
	for range maxFails {
		tb.failed(bad.addr)
	}
	if got := tb.questionable(now.Add(goodFor), 1); len(got) != 1 || got[0] != quiet {
		t.Fatalf("questionable = %v, want %v", got, quiet)
	}
}

// A node that went bad gives up its IP and ID, so the same host back on a
// new port (a NAT rebinding) can join again.
func TestBadNodeFreesItsIPAndID(t *testing.T) {
	now := time.Now()
	tb := newTable(ID{})
	old := node{id: ID{1}, addr: addr("192.0.2.1:6881")}
	tb.seen(old, now)
	for range maxFails {
		tb.failed(old.addr)
	}
	moved := node{id: ID{1}, addr: addr("192.0.2.1:40000")}
	if !tb.wouldAdd(moved) {
		t.Fatal("wouldAdd refuses the node on its new port")
	}
	tb.seen(moved, now)
	if got := tb.closest(ID{}, 8); len(got) != 1 || got[0] != moved || tb.len() != 1 {
		t.Fatalf("table holds %v (%d nodes), want only %v", got, tb.len(), moved)
	}
}
