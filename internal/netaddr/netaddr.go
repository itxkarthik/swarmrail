// Package netaddr holds the rules for addresses that other peers give us.
package netaddr

import "net/netip"

// special are IPv4 ranges that are no public peer's address: "this
// network", carrier-grade NAT (shared between an ISP's customers) and the
// reserved block, broadcast included.
var special = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

// Usable reports whether a peer at from may point us at ip. Multicast and
// unspecified addresses are never a peer; loopback, link-local, private
// and special addresses only make sense from a peer on the same machine,
// link or network, and from anyone else would steer our dials at local
// services.
func Usable(from, ip netip.Addr) bool {
	ip, from = ip.Unmap(), from.Unmap()
	for _, p := range special {
		if p.Contains(ip) {
			return p.Contains(from) && p.Bits() == 10 // only CGNAT neighbours are real peers
		}
	}
	switch {
	case ip.IsMulticast() || ip.IsUnspecified():
		return false
	case ip.IsPrivate():
		return from.IsPrivate() || from.IsLoopback() || from.IsLinkLocalUnicast()
	case ip.IsLoopback():
		return from.IsLoopback()
	case ip.IsLinkLocalUnicast():
		return from.IsLinkLocalUnicast() || from.IsLoopback()
	}
	return true
}
