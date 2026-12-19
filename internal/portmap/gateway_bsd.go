//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package portmap

import (
	"net/netip"
	"syscall"
)

// defaultGateway reads the routing table from the kernel.
func defaultGateway() (netip.Addr, error) {
	rib, err := syscall.RouteRIB(syscall.NET_RT_DUMP, 0)
	if err != nil {
		return netip.Addr{}, err
	}
	msgs, err := syscall.ParseRoutingMessage(rib)
	if err != nil {
		return netip.Addr{}, err
	}
	for _, msg := range msgs {
		rm, ok := msg.(*syscall.RouteMessage)
		if !ok || rm.Header.Flags&syscall.RTF_GATEWAY == 0 || rm.Header.Flags&syscall.RTF_UP == 0 {
			continue
		}
		addrs, err := syscall.ParseRoutingSockaddr(rm)
		if err != nil || len(addrs) <= syscall.RTAX_GATEWAY {
			continue
		}
		gw, ok := addrs[syscall.RTAX_GATEWAY].(*syscall.SockaddrInet4)
		if !ok || rm.Header.Flags&ifScope != 0 || !isDefault(addrs[syscall.RTAX_DST], addrs[syscall.RTAX_NETMASK]) {
			continue
		}
		if ip := netip.AddrFrom4(gw.Addr); !ip.IsUnspecified() {
			return ip, nil
		}
	}
	return netip.Addr{}, errNoGateway
}

// isDefault reports whether dst and mask are the default route, 0.0.0.0/0,
// and not a route that only starts at 0.0.0.0, such as the 0.0.0.0/1 half
// of a VPN's redirect. The kernel leaves out an all-zero mask, or sends it
// empty.
func isDefault(dst, mask syscall.Sockaddr) bool {
	d, ok := dst.(*syscall.SockaddrInet4)
	if !ok || d.Addr != [4]byte{} {
		return false
	}
	m, ok := mask.(*syscall.SockaddrInet4)
	return mask == nil || ok && m.Addr == [4]byte{}
}
