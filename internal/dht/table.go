package dht

import (
	"crypto/rand"
	"net/netip"
	"slices"
	"time"
)

const (
	k        = 8                // nodes per bucket (BEP 5)
	maxFails = 2                // unanswered queries in a row that make a node bad
	goodFor  = 15 * time.Minute // a node that answered this recently is good
)

type entry struct {
	node
	lastReply time.Time
	fails     int
}

// table is the routing table of one address family. Bucket i holds the
// nodes whose ID shares exactly i leading bits with ours: the bucket
// splitting of BEP 5 laid out flat, since only the bucket holding our own
// ID ever splits. Each bucket keeps up to k nodes and k spares, which take
// the place of nodes that go bad.
//
// Only nodes that answered us get in, one per IP address and one per ID,
// so a single host cannot fill the table, and an ID once seen cannot be
// taken over from another address.
type table struct {
	self      ID
	buckets   [160][]*entry
	spares    [160][]*entry
	byIP      map[netip.Addr]*entry
	byID      map[ID]*entry
	refreshed [160]time.Time // last time a bucket gained a node or was looked up
}

func newTable(self ID) *table {
	return &table{self: self, byIP: map[netip.Addr]*entry{}, byID: map[ID]*entry{}}
}

func (t *table) bucket(id ID) int { return min(commonPrefix(t.self, id), 159) }

// seen records that n answered a query at now.
func (t *table) seen(n node, now time.Time) {
	if n.id == t.self {
		return
	}
	if e := t.byIP[n.addr.Addr()]; e != nil && e.node == n {
		e.lastReply, e.fails = now, 0
		return
	}
	for _, e := range []*entry{t.byIP[n.addr.Addr()], t.byID[n.id]} {
		if e == nil {
			continue
		}
		if e.fails < maxFails {
			return // the IP or ID is taken by a node still in good standing
		}
		t.drop(e) // bad: its host may be back on a new port, or its ID at a new IP
	}
	i := t.bucket(n.id)
	e := &entry{node: n, lastReply: now}
	switch {
	case len(t.buckets[i]) < k:
		t.buckets[i] = append(t.buckets[i], e)
		t.refreshed[i] = now
	default:
		if j := slices.IndexFunc(t.buckets[i], func(e *entry) bool { return e.fails >= maxFails }); j >= 0 {
			t.forget(t.buckets[i][j])
			t.buckets[i][j] = e
			t.refreshed[i] = now
			break
		}
		if len(t.spares[i]) >= k {
			t.forget(t.spares[i][0])
			t.spares[i] = t.spares[i][1:]
		}
		t.spares[i] = append(t.spares[i], e)
	}
	t.byIP[n.addr.Addr()], t.byID[n.id] = e, e
}

// drop takes e out of the table.
func (t *table) drop(e *entry) {
	i := t.bucket(e.id)
	t.buckets[i] = slices.DeleteFunc(t.buckets[i], func(x *entry) bool { return x == e })
	t.spares[i] = slices.DeleteFunc(t.spares[i], func(x *entry) bool { return x == e })
	t.forget(e)
}

func (t *table) forget(e *entry) {
	delete(t.byIP, e.addr.Addr())
	delete(t.byID, e.id)
}

// wouldAdd reports whether n is new and has a place, so it is worth a
// ping to find out if it answers.
func (t *table) wouldAdd(n node) bool {
	taken := func(e *entry) bool { return e != nil && e.fails < maxFails }
	if n.id == t.self || taken(t.byIP[n.addr.Addr()]) || taken(t.byID[n.id]) {
		return false
	}
	b := t.buckets[t.bucket(n.id)]
	return len(b) < k || slices.ContainsFunc(b, func(e *entry) bool { return e.fails >= maxFails })
}

// failed records that the node at addr did not answer. A node that goes
// bad gives its place to the newest spare.
func (t *table) failed(addr netip.AddrPort) {
	e := t.byIP[addr.Addr()]
	if e == nil || e.addr != addr {
		return
	}
	e.fails++
	if e.fails < maxFails {
		return
	}
	i := t.bucket(e.id)
	if j := slices.Index(t.spares[i], e); j >= 0 {
		t.spares[i] = slices.Delete(t.spares[i], j, j+1)
		t.forget(e)
		return
	}
	if n := len(t.spares[i]); n > 0 {
		j := slices.Index(t.buckets[i], e)
		t.buckets[i][j] = t.spares[i][n-1]
		t.spares[i] = t.spares[i][:n-1]
		t.forget(e)
	}
}

// closest returns up to n good or questionable nodes nearest to target.
func (t *table) closest(target ID, n int) []node {
	var out []node
	for _, b := range t.buckets {
		for _, e := range b {
			if e.fails < maxFails {
				out = append(out, e.node)
			}
		}
	}
	slices.SortFunc(out, func(a, b node) int {
		switch {
		case closer(target, a.id, b.id):
			return -1
		case closer(target, b.id, a.id):
			return 1
		}
		return 0
	})
	return out[:min(n, len(out))]
}

// len is the number of nodes in buckets, bad ones included.
func (t *table) len() int {
	n := 0
	for _, b := range t.buckets {
		n += len(b)
	}
	return n
}

// questionable returns up to n nodes that have not answered for goodFor
// and are not yet bad: a ping either brings one back or moves it on to
// bad, so each call reaches nodes the last one did not.
func (t *table) questionable(now time.Time, n int) []node {
	var out []node
	for _, b := range t.buckets {
		for _, e := range b {
			if len(out) < n && now.Sub(e.lastReply) >= goodFor && e.fails < maxFails {
				out = append(out, e.node)
			}
		}
	}
	return out
}

// stale returns up to n buckets to look up, and marks them refreshed: a
// full bucket that has not changed or been looked up for goodFor (BEP 5
// bucket refresh), and every minute one short of k nodes, so a new node
// fills its table. Buckets deeper than the deepest in use are left alone:
// few nodes, if any, share that many bits with us.
func (t *table) stale(now time.Time, n int) []int {
	deepest := -1
	for i, b := range t.buckets {
		if len(b) > 0 {
			deepest = i
		}
	}
	var out []int
	for i := range deepest + 1 {
		every := goodFor
		if len(t.buckets[i]) < k {
			every = time.Minute
		}
		if len(out) < n && now.Sub(t.refreshed[i]) >= every {
			out = append(out, i)
			t.refreshed[i] = now
		}
	}
	return out
}

// randomIDIn returns a random ID in bucket i: sharing exactly i leading
// bits with self.
func randomIDIn(self ID, i int) ID {
	var id ID
	_, _ = rand.Read(id[:])
	for b := range i {
		mask := byte(0x80 >> (b % 8))
		id[b/8] = id[b/8]&^mask | self[b/8]&mask
	}
	mask := byte(0x80 >> (i % 8))
	id[i/8] = id[i/8]&^mask | ^self[i/8]&mask
	return id
}
