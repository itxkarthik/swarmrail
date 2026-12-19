package dht

import (
	"net/netip"
	"testing"
	"time"
)

func TestTokens(t *testing.T) {
	now := time.Now()
	tk := newTokens(now)
	ip, other := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")
	tok := tk.make(ip)
	if !tk.valid(tok, ip) || tk.valid(tok, other) || tk.valid("", ip) {
		t.Fatal("a token must be good for its own IP only")
	}
	tk.rotate(now.Add(tokenRotation))
	if !tk.valid(tok, ip) {
		t.Fatal("a token from the last period was refused")
	}
	tk.rotate(now.Add(2 * tokenRotation))
	if tk.valid(tok, ip) {
		t.Fatal("a token two periods old was accepted")
	}
}

func TestPeerStore(t *testing.T) {
	now := time.Now()
	st := newPeerStore()
	ih := ID{1}
	st.add(ih, addr("192.0.2.1:1000"), now)
	st.add(ih, addr("192.0.2.1:2000"), now) // the same IP announces again: replaces
	st.add(ih, addr("[2001:db8::1]:1000"), now)
	if got := st.get(ih, false, 50); len(got) != 1 || got[0] != addr("192.0.2.1:2000") {
		t.Fatalf("IPv4 peers %v", got)
	}
	if got := st.get(ih, true, 50); len(got) != 1 {
		t.Fatalf("IPv6 peers %v", got)
	}
	for i := range maxPeersPerHash + 10 {
		st.add(ih, netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}), 1), now)
	}
	if n := len(st.byHash[ih]); n != maxPeersPerHash {
		t.Fatalf("%d peers for one hash, want the cap %d", n, maxPeersPerHash)
	}
	if got := st.get(ih, false, 50); len(got) != 50 {
		t.Fatalf("get returned %d, want 50", len(got))
	}
	for i := range maxHashes + 10 {
		st.add(ID{2, byte(i >> 8), byte(i)}, addr("192.0.2.9:1"), now)
	}
	if len(st.byHash) != maxHashes {
		t.Fatalf("%d hashes stored, want the cap %d", len(st.byHash), maxHashes)
	}
	st.expire(now.Add(peerTTL + time.Second))
	if len(st.byHash) != 0 || st.total != 0 {
		t.Fatalf("after expiry: %d hashes, %d peers", len(st.byHash), st.total)
	}
}

func TestCompactNodes(t *testing.T) {
	ns := []node{{id: ID{1}, addr: addr("192.0.2.1:6881")}, {id: ID{2}, addr: addr("198.51.100.2:1")}}
	if got := parseNodes(string(appendNodes(nil, ns, false)), false); len(got) != 2 || got[0] != ns[0] || got[1] != ns[1] {
		t.Fatalf("round trip: %v", got)
	}
	ns6 := []node{{id: ID{3}, addr: addr("[2001:db8::3]:6881")}}
	if got := parseNodes(string(appendNodes(nil, ns6, true)), true); len(got) != 1 || got[0] != ns6[0] {
		t.Fatalf("IPv6 round trip: %v", got)
	}
	if got := parseNodes(string(appendNodes(nil, ns, false))+"x", false); got != nil {
		t.Fatal("a ragged node list was read")
	}
	zero := []node{{id: ID{4}, addr: addr("192.0.2.4:0")}}
	if got := parseNodes(string(appendNodes(nil, zero, false)), false); len(got) != 0 {
		t.Fatal("a node with port 0 was kept")
	}
}
