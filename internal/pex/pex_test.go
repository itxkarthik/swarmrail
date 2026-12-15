package pex

import (
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

func v4(i int) netip.AddrPort {
	return netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}), 6881)
}

func v6(i int) netip.AddrPort {
	return netip.MustParseAddrPort(fmt.Sprintf("[2001:db8::%x]:6881", i+1))
}

func set(addrs ...netip.AddrPort) map[netip.AddrPort]byte {
	m := map[netip.AddrPort]byte{}
	for _, ap := range addrs {
		m[ap] = FlagConnectable
	}
	return m
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	added := map[netip.AddrPort]byte{v4(1): FlagSeed, v6(1): FlagConnectable, v4(2): 0}
	payload := Encode(added, []netip.AddrPort{v4(9), v6(9)})
	got, err := Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	want := slices.SortedFunc(maps.Keys(added), netip.AddrPort.Compare)
	slices.SortFunc(got, netip.AddrPort.Compare)
	if !slices.Equal(got, want) {
		t.Fatalf("Decode = %v, want %v", got, want)
	}
	v, _, err := bencode.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	d := v.(map[string]any)
	if len(d["dropped"].(string)) != 6 || len(d["dropped6"].(string)) != 18 || len(d["added.f"].(string)) != 2 {
		t.Fatalf("encoded dict %q", payload)
	}
	if string(Encode(nil, nil)) != "de" || strings.Contains(string(Encode(set(v4(1)), nil)), "6:added6") {
		t.Fatal("empty keys must be omitted")
	}
}

func TestDecodeBadLengthIgnoresField(t *testing.T) {
	six := string(v6(1).Addr().AsSlice()) + "\x1a\xe1"
	got, err := Decode([]byte("d5:added7:abcdefg6:added618:" + six + "e"))
	if err != nil || len(got) != 1 || got[0] != v6(1) {
		t.Fatalf("Decode = %v, %v; want only the IPv6 entry", got, err)
	}
}

func TestDecodeCapsAt200(t *testing.T) {
	var a4, a6 []netip.AddrPort
	for i := range 150 {
		a4 = append(a4, v4(i))
	}
	for i := range 100 {
		a6 = append(a6, v6(i))
	}
	var b4, b6 []byte
	for _, ap := range a4 {
		b4 = append(b4, ap.Addr().AsSlice()...)
		b4 = append(b4, byte(ap.Port()>>8), byte(ap.Port()))
	}
	for _, ap := range a6 {
		b6 = append(b6, ap.Addr().AsSlice()...)
		b6 = append(b6, byte(ap.Port()>>8), byte(ap.Port()))
	}
	payload, _ := bencode.Marshal(map[string]any{"added": string(b4), "added6": string(b6)})
	got, err := Decode(payload)
	if err != nil || len(got) != MaxRead {
		t.Fatalf("Decode = %d addresses, %v; want %d", len(got), err, MaxRead)
	}
}

func TestDiffCaps50Combined(t *testing.T) {
	current := map[netip.AddrPort]byte{}
	for i := range 40 {
		current[v4(i)] = FlagConnectable
		current[v6(i)] = FlagConnectable
	}
	var s Sent
	added, dropped := s.Diff(current, netip.AddrPort{})
	if len(added) != MaxAdded || len(dropped) != 0 {
		t.Fatalf("first Diff: %d added, %d dropped", len(added), len(dropped))
	}
	again, _ := s.Diff(current, netip.AddrPort{})
	if len(again) != 30 {
		t.Fatalf("second Diff added %d, want the remaining 30", len(again))
	}
	for ap := range again {
		if _, dup := added[ap]; dup {
			t.Fatalf("%v sent twice", ap)
		}
	}
}

func TestDiffChurn(t *testing.T) {
	a, c := v4(1), v4(3)
	var s Sent
	if added, _ := s.Diff(set(a, c), netip.AddrPort{}); len(added) != 2 {
		t.Fatalf("first Diff added %v", added)
	}
	// Between ticks A disconnects and reconnects, B (never sent) connects
	// and disconnects, and C leaves: only C's departure is news.
	added, dropped := s.Diff(set(a), netip.AddrPort{})
	if len(added) != 0 || !slices.Equal(dropped, []netip.AddrPort{c}) {
		t.Fatalf("Diff = added %v dropped %v; want only C dropped", added, dropped)
	}
	// C returns: added again, never in both lists.
	added, dropped = s.Diff(set(a, c), netip.AddrPort{})
	if _, ok := added[c]; !ok || len(added) != 1 || len(dropped) != 0 {
		t.Fatalf("Diff = added %v dropped %v; want C re-added", added, dropped)
	}
}

func TestDiffExcludesSelf(t *testing.T) {
	var s Sent
	added, _ := s.Diff(set(v4(1), v4(2)), v4(1))
	if _, ok := added[v4(1)]; ok || len(added) != 1 {
		t.Fatalf("added %v includes ourselves", added)
	}
}

// A remote peer must not steer our dials at this machine's services or at
// addresses no peer has; a peer on this machine may.
func TestUsableAddresses(t *testing.T) {
	remote, local := netip.MustParseAddr("203.0.113.7"), netip.MustParseAddr("127.0.0.1")
	for _, tc := range []struct {
		from netip.Addr
		ip   string
		want bool
	}{
		{remote, "127.0.0.1", false},
		{remote, "::1", false},
		{remote, "169.254.1.1", false},
		{remote, "fe80::1", false},
		{remote, "224.0.0.1", false},
		{remote, "198.51.100.1", true},
		{local, "127.0.0.1", true},
		{local, "224.0.0.1", false},
	} {
		if got := usable(tc.from, netip.MustParseAddr(tc.ip)); got != tc.want {
			t.Errorf("usable(%v, %s) = %v, want %v", tc.from, tc.ip, got, tc.want)
		}
	}
}
