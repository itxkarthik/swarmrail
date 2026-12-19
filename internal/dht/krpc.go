package dht

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"net/netip"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

// ID is a node ID or an info-hash: a point in the DHT's 160-bit space.
type ID [20]byte

// commonPrefix is how many leading bits a and b share; 160 if equal.
func commonPrefix(a, b ID) int {
	for i := range a {
		if x := a[i] ^ b[i]; x != 0 {
			return i*8 + bits.LeadingZeros8(x)
		}
	}
	return 160
}

// closer reports whether a is nearer to target than b, by XOR distance.
func closer(target, a, b ID) bool {
	for i := range target {
		da, db := a[i]^target[i], b[i]^target[i]
		if da != db {
			return da < db
		}
	}
	return false
}

// node is a DHT node: its ID and UDP address.
type node struct {
	id   ID
	addr netip.AddrPort
}

// Compact node info (BEP 5, BEP 32): ID, address, port.
const (
	compactNode4 = 20 + 4 + 2
	compactNode6 = 20 + 16 + 2
)

// parseNodes reads compact node info; nil if s is not a whole number of
// nodes. Nodes with port 0 are dropped.
func parseNodes(s string, v6 bool) []node {
	size := compactNode4
	if v6 {
		size = compactNode6
	}
	if len(s)%size != 0 {
		return nil
	}
	out := make([]node, 0, len(s)/size)
	for i := 0; i < len(s); i += size {
		ap, ok := parsePeer(s[i+20 : i+size])
		if !ok {
			continue
		}
		out = append(out, node{id: ID([]byte(s[i : i+20])), addr: ap})
	}
	return out
}

func appendNodes(dst []byte, ns []node, v6 bool) []byte {
	for _, n := range ns {
		if n.addr.Addr().Is6() != v6 {
			continue
		}
		dst = append(dst, n.id[:]...)
		dst = appendPeer(dst, n.addr)
	}
	return dst
}

// parsePeer reads a compact address: 4 or 16 bytes of IP, then the port.
func parsePeer(s string) (netip.AddrPort, bool) {
	var ip netip.Addr
	switch len(s) {
	case 6:
		ip = netip.AddrFrom4([4]byte([]byte(s[:4])))
	case 18:
		ip = netip.AddrFrom16([16]byte([]byte(s[:16]))).Unmap()
	default:
		return netip.AddrPort{}, false
	}
	port := binary.BigEndian.Uint16([]byte(s[len(s)-2:]))
	return netip.AddrPortFrom(ip, port), port != 0
}

func appendPeer(dst []byte, ap netip.AddrPort) []byte {
	dst = append(dst, ap.Addr().AsSlice()...)
	return binary.BigEndian.AppendUint16(dst, ap.Port())
}

// msg is a decoded KRPC message, or one of its dictionaries.
type msg map[string]any

var errNotKRPC = errors.New("not a KRPC message")

func decodeMsg(b []byte) (msg, error) {
	v, rest, err := bencode.Decode(b)
	if err != nil {
		return nil, err
	}
	d, ok := v.(map[string]any)
	if !ok || len(rest) != 0 {
		return nil, errNotKRPC
	}
	return d, nil
}

func (m msg) str(key string) string {
	s, _ := m[key].(string)
	return s
}

func (m msg) dict(key string) msg {
	d, _ := m[key].(map[string]any)
	return d
}

func (m msg) int(key string) (int64, bool) {
	n, ok := m[key].(int64)
	return n, ok
}

func (m msg) id(key string) (ID, bool) {
	s := m.str(key)
	if len(s) != 20 {
		return ID{}, false
	}
	return ID([]byte(s)), true
}

// list returns the strings of a list; other items are skipped.
func (m msg) list(key string) []string {
	l, _ := m[key].([]any)
	out := make([]string, 0, len(l))
	for _, v := range l {
		if s, ok := v.(string); ok {
			out = append(out, s)
		}
	}
	return out
}
