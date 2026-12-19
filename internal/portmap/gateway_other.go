//go:build !linux && !windows && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

package portmap

import "net/netip"

// defaultGateway is unknown here: only UPnP, which needs none, is tried.
func defaultGateway() (netip.Addr, error) { return netip.Addr{}, errNoGateway }
