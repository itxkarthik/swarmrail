package pex

import (
	"context"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
)

// minGap is the least time between two ut_pex messages we accept from one
// peer. BEP 11 senders wait 60 s; 45 s tolerates timer jitter and a first
// message sent early.
const minGap = 45 * time.Second

// Receiver feeds addresses from ut_pex messages to add. It is safe for
// concurrent use.
type Receiver struct {
	add func([]netip.AddrPort)
	now func() time.Time

	mu   sync.Mutex
	last map[*peer.PeerConnection]time.Time
}

// NewReceiver returns a Receiver that hands decoded addresses to add.
func NewReceiver(add func([]netip.AddrPort), now func() time.Time) *Receiver {
	return &Receiver{add: add, now: now, last: map[*peer.PeerConnection]time.Time{}}
}

// Handle applies one ut_pex message from pc. A message within minGap of
// the last accepted one from pc, or a malformed one, is ignored.
func (r *Receiver) Handle(pc *peer.PeerConnection, payload []byte) {
	if !r.accept(pc) {
		return
	}
	addrs, err := Decode(payload)
	if err != nil {
		return
	}
	from := pc.AddrPort().Addr()
	addrs = slices.DeleteFunc(addrs, func(ap netip.AddrPort) bool { return !usable(from, ap.Addr()) })
	if len(addrs) > 0 {
		r.add(addrs)
	}
}

// special are IPv4 ranges that are no public peer's address: "this
// network", carrier-grade NAT (shared between an ISP's customers) and the
// reserved block, broadcast included.
var special = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

// usable reports whether a peer at from may point us at ip. Multicast and
// unspecified addresses are never a peer; loopback, link-local, private
// and special addresses only make sense from a peer on the same machine,
// link or network, and from anyone else would steer our dials at local
// services.
func usable(from, ip netip.Addr) bool {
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

func (r *Receiver) accept(pc *peer.PeerConnection) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	last, seen := r.last[pc]
	if seen && now.Sub(last) < minGap {
		return false
	}
	if !seen {
		go func() { // forget pc once it closes
			<-pc.Done()
			r.mu.Lock()
			delete(r.last, pc)
			r.mu.Unlock()
		}()
	}
	r.last[pc] = now
	return true
}

// Advertised is the address others can reach pc's peer at, with its flags.
// An outbound peer is reachable where we dialled it; an inbound one only on
// the listen port from its extended handshake, if it sent one.
func Advertised(pc *peer.PeerConnection) (netip.AddrPort, byte, bool) {
	ap := pc.AddrPort()
	if !ap.IsValid() {
		return ap, 0, false
	}
	var flags byte
	if pc.Direction() == peer.DirectionOutbound {
		flags |= FlagConnectable
	} else {
		port := pc.RemoteExt().Port
		if port == 0 {
			return ap, 0, false
		}
		ap = netip.AddrPortFrom(ap.Addr(), port)
	}
	if bf := pc.Bitfield(); len(bf) > 0 && !slices.Contains(bf, false) {
		flags |= FlagSeed
	}
	return ap, flags, true
}

// visibleTo is the part of current a peer at to may hear about: what
// usable would accept from us, so a public peer never learns our LAN
// peers' private addresses.
func visibleTo(current map[netip.AddrPort]byte, to netip.Addr) map[netip.AddrPort]byte {
	out := make(map[netip.AddrPort]byte, len(current))
	for ap, flags := range current {
		if usable(to, ap.Addr()) {
			out[ap] = flags
		}
	}
	return out
}

// Run tells each connected peer that supports ut_pex, every interval, which
// peers we connected to and dropped since its last message, until ctx ends.
// Only peers we are connected to are ever advertised.
func Run(ctx context.Context, peers func() []*peer.PeerConnection, every time.Duration) {
	sent := map[*peer.PeerConnection]*Sent{}
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		conns := peers()
		current := map[netip.AddrPort]byte{}
		for _, pc := range conns {
			if ap, flags, ok := Advertised(pc); ok {
				current[ap] = flags
			}
		}
		live := map[*peer.PeerConnection]*Sent{}
		for _, pc := range conns {
			if pc.RemoteExt().M["ut_pex"] == 0 {
				continue
			}
			s := sent[pc]
			if s == nil {
				s = &Sent{}
			}
			live[pc] = s
			self, _, _ := Advertised(pc)
			added, dropped := s.Diff(visibleTo(current, pc.AddrPort().Addr()), self)
			if len(added) > 0 || len(dropped) > 0 {
				pc.SendExtended("ut_pex", Encode(added, dropped))
			}
		}
		sent = live // forget peers that left
	}
}
