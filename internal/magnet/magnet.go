// Package magnet parses BitTorrent magnet links (BEP 9).
package magnet

import (
	"encoding/base32"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"strings"

	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// Link is a parsed v1 magnet link.
type Link struct {
	InfoHash torrent.InfoHash
	Name     string           // dn: display only, never a path
	Trackers []string         // tr, in link order, without duplicates
	WebSeeds []string         // ws (BEP 19), used once the metadata is known
	Peers    []netip.AddrPort // x.pe: IP literals only, never resolved
}

// Parse reads a magnet link. It needs one xt=urn:btih: hash, as 40 hex or
// 32 base32 characters; the first one wins. Unknown parameters are ignored.
func Parse(uri string) (Link, error) {
	var l Link
	u, err := url.Parse(uri)
	if err != nil || u.Scheme != "magnet" {
		return l, errors.New("not a magnet link")
	}
	// ParseQuery keeps every parameter it can read; like other clients we
	// drop only the broken ones (a stray ';' or '%').
	q, _ := url.ParseQuery(u.RawQuery)
	found, v2 := false, false
	for _, xt := range q["xt"] {
		switch {
		case strings.HasPrefix(xt, "urn:btih:") && !found:
			if l.InfoHash, err = parseHash(xt[len("urn:btih:"):]); err != nil {
				return l, err
			}
			found = true
		case strings.HasPrefix(xt, "urn:btmh:"):
			v2 = true
		}
	}
	switch {
	case !found && v2:
		return l, errors.New("v2 magnet links are not supported")
	case !found:
		return l, errors.New("magnet link has no urn:btih: info hash")
	}
	l.Name = q.Get("dn")
	for _, tr := range q["tr"] {
		if tr != "" && !slices.Contains(l.Trackers, tr) {
			l.Trackers = append(l.Trackers, tr)
		}
	}
	for _, ws := range q["ws"] {
		if ws != "" {
			l.WebSeeds = append(l.WebSeeds, ws)
		}
	}
	for _, pe := range q["x.pe"] {
		// Hostnames are skipped: a link never triggers a DNS lookup.
		if ap, err := netip.ParseAddrPort(pe); err == nil && ap.Port() != 0 && possiblePeer(ap.Addr()) {
			l.Peers = append(l.Peers, ap)
		}
	}
	return l, nil
}

// possiblePeer rejects addresses no peer can have: multicast, unspecified,
// "this network" (0.0.0.0/8) and the reserved 240.0.0.0/4. Loopback and LAN
// addresses stay: the user chose the link.
func possiblePeer(ip netip.Addr) bool {
	ip = ip.Unmap()
	if ip.IsMulticast() || ip.IsUnspecified() {
		return false
	}
	if ip.Is4() {
		b := ip.As4()
		return b[0] != 0 && b[0] < 240
	}
	return true
}

func parseHash(s string) (torrent.InfoHash, error) {
	var h torrent.InfoHash
	var b []byte
	var err error
	switch len(s) {
	case 40:
		b, err = hex.DecodeString(s)
	case 32:
		b, err = base32.StdEncoding.DecodeString(strings.ToUpper(s))
	default:
		return h, fmt.Errorf("magnet link: info hash has %d characters, want 40 hex or 32 base32", len(s))
	}
	if err != nil {
		return h, fmt.Errorf("magnet link: bad info hash: %w", err)
	}
	copy(h[:], b)
	return h, nil
}
