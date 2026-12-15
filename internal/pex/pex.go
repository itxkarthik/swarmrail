// Package pex exchanges peer addresses with connected peers (BEP 11).
package pex

import (
	"encoding/binary"
	"errors"
	"maps"
	"net/netip"
	"slices"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

// Flags for an added address.
const (
	FlagSeed        byte = 0x02
	FlagConnectable byte = 0x10
)

// BEP 11 limits: at most 50 added and 50 dropped per message, across both
// address families. We read at most MaxRead addresses from one message.
const (
	MaxAdded   = 50
	MaxDropped = 50
	MaxRead    = 200
)

// Encode builds a ut_pex message. added maps each address to its flags.
func Encode(added map[netip.AddrPort]byte, dropped []netip.AddrPort) []byte {
	d := map[string]any{}
	var a4, f4, a6, f6 []byte
	for _, ap := range slices.SortedFunc(maps.Keys(added), netip.AddrPort.Compare) {
		if ap.Addr().Is4() {
			a4, f4 = appendCompact(a4, ap), append(f4, added[ap])
		} else {
			a6, f6 = appendCompact(a6, ap), append(f6, added[ap])
		}
	}
	var d4, d6 []byte
	for _, ap := range dropped {
		if ap.Addr().Is4() {
			d4 = appendCompact(d4, ap)
		} else {
			d6 = appendCompact(d6, ap)
		}
	}
	for k, v := range map[string][]byte{"added": a4, "added.f": f4, "added6": a6, "added6.f": f6, "dropped": d4, "dropped6": d6} {
		if len(v) > 0 {
			d[k] = string(v)
		}
	}
	out, _ := bencode.Marshal(d) // strings only: cannot fail
	return out
}

func appendCompact(b []byte, ap netip.AddrPort) []byte {
	return binary.BigEndian.AppendUint16(append(b, ap.Addr().AsSlice()...), ap.Port())
}

// Decode returns the added addresses of an untrusted ut_pex message, at
// most MaxRead of them across both families. A field whose length is not a
// whole number of entries is ignored; dropped addresses are not used.
func Decode(payload []byte) ([]netip.AddrPort, error) {
	v, _, err := bencode.Decode(payload)
	if err != nil {
		return nil, err
	}
	d, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("ut_pex: not a dict")
	}
	var out []netip.AddrPort
	for _, f := range []struct {
		key  string
		size int
	}{{"added", 6}, {"added6", 18}} {
		s, _ := d[f.key].(string)
		if len(s)%f.size != 0 {
			continue
		}
		for i := 0; i < len(s) && len(out) < MaxRead; i += f.size {
			ip, _ := netip.AddrFromSlice([]byte(s[i : i+f.size-2]))
			out = append(out, netip.AddrPortFrom(ip, binary.BigEndian.Uint16([]byte(s[i+f.size-2:i+f.size]))))
		}
	}
	return out, nil
}

// Sent is what we last told one peer about. The zero value is empty.
type Sent struct {
	told map[netip.AddrPort]bool
}

// Diff returns what changed since the last Diff: addresses in current we
// have not told about (never self), and ones we told about that are gone.
// Each list is capped; the rest wait for a later Diff. It records exactly
// what it returns.
func (s *Sent) Diff(current map[netip.AddrPort]byte, self netip.AddrPort) (added map[netip.AddrPort]byte, dropped []netip.AddrPort) {
	if s.told == nil {
		s.told = map[netip.AddrPort]bool{}
	}
	added = map[netip.AddrPort]byte{}
	for _, ap := range slices.SortedFunc(maps.Keys(current), netip.AddrPort.Compare) {
		if len(added) == MaxAdded {
			break
		}
		if ap != self && !s.told[ap] {
			added[ap] = current[ap]
			s.told[ap] = true
		}
	}
	for _, ap := range slices.SortedFunc(maps.Keys(s.told), netip.AddrPort.Compare) {
		if len(dropped) == MaxDropped {
			break
		}
		if _, ok := current[ap]; !ok {
			dropped = append(dropped, ap)
			delete(s.told, ap)
		}
	}
	return added, dropped
}
