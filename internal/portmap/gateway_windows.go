package portmap

import (
	"encoding/binary"
	"net/netip"
	"unsafe"

	"golang.org/x/sys/windows"
)

// defaultGateway reads the IPv4 routing table: the 0.0.0.0/0 route with
// the lowest metric.
func defaultGateway() (netip.Addr, error) {
	var table *windows.MibIpForwardTable2
	if err := windows.GetIpForwardTable2(windows.AF_INET, &table); err != nil {
		return netip.Addr{}, err
	}
	defer windows.FreeMibTable(unsafe.Pointer(table))
	var best netip.Addr
	bestMetric := ^uint32(0)
	for _, row := range table.Rows() {
		if row.DestinationPrefix.PrefixLength != 0 || row.NextHop.Family != windows.AF_INET {
			continue
		}
		// sockaddr_in: the address is the 4 bytes after family and port.
		ip := netip.AddrFrom4([4]byte(binary.LittleEndian.AppendUint32(nil, row.NextHop.Data[0])))
		if !ip.IsUnspecified() && row.Metric < bestMetric {
			best, bestMetric = ip, row.Metric
		}
	}
	if !best.IsValid() {
		return netip.Addr{}, errNoGateway
	}
	return best, nil
}
