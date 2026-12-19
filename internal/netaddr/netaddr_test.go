package netaddr

import (
	"net/netip"
	"testing"
)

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
		if got := Usable(tc.from, netip.MustParseAddr(tc.ip)); got != tc.want {
			t.Errorf("Usable(%v, %s) = %v, want %v", tc.from, tc.ip, got, tc.want)
		}
	}
}

func TestUsableRejectsPrivateFromPublicPeer(t *testing.T) {
	public, lan := netip.MustParseAddr("203.0.113.7"), netip.MustParseAddr("192.168.1.20")
	for _, tc := range []struct {
		from netip.Addr
		ip   string
		want bool
	}{
		{public, "192.168.1.1", false},
		{public, "10.0.0.5", false},
		{public, "fd00::1", false},
		{public, "255.255.255.255", false},
		{public, "0.0.0.0", false},
		{lan, "192.168.1.1", true},
		{lan, "198.51.100.1", true},
	} {
		if got := Usable(tc.from, netip.MustParseAddr(tc.ip)); got != tc.want {
			t.Errorf("Usable(%v, %s) = %v, want %v", tc.from, tc.ip, got, tc.want)
		}
	}
}

func TestUsableRejectsSpecialRanges(t *testing.T) {
	public := netip.MustParseAddr("203.0.113.7")
	for _, ip := range []string{"100.64.1.1", "0.1.2.3", "240.0.0.1"} {
		if Usable(public, netip.MustParseAddr(ip)) {
			t.Errorf("Usable(public, %s) = true", ip)
		}
	}
	if !Usable(netip.MustParseAddr("100.64.9.9"), netip.MustParseAddr("100.64.1.1")) {
		t.Error("a CGNAT peer may tell us about its CGNAT neighbours")
	}
}
