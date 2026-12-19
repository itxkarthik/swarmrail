package portmap

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net/netip"
	"strings"
)

var errNoGateway = errors.New("no IPv4 default gateway")

// parseProcRoute finds the default gateway in Linux's /proc/net/route:
// the first route to 0.0.0.0/0 that goes through a gateway. Addresses are
// the network-order bytes printed as a host-order number.
func parseProcRoute(r io.Reader) (netip.Addr, error) {
	sc := bufio.NewScanner(r)
	sc.Scan() // header
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) < 8 || f[1] != "00000000" || f[7] != "00000000" {
			continue
		}
		flags, err := hex.DecodeString(f[3])
		if err != nil || len(flags) != 2 || flags[1]&0x2 == 0 { // RTF_GATEWAY
			continue
		}
		gw, err := hex.DecodeString(f[2])
		if err != nil || len(gw) != 4 {
			continue
		}
		ip := netip.AddrFrom4([4]byte(binary.NativeEndian.AppendUint32(nil, binary.BigEndian.Uint32(gw))))
		if ip.IsUnspecified() {
			continue
		}
		return ip, nil
	}
	return netip.Addr{}, errNoGateway
}
