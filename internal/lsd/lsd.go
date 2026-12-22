// Package lsd finds peers on the local network (BEP 14, Local Service
// Discovery): the torrent is announced to a multicast group every few
// minutes, and neighbours' announces for it become peers.
package lsd

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// minGap is the least time between our announces (BEP 14).
var minGap = time.Minute

const (
	// interval between our announces: BEP 14 allows one a minute;
	// neighbours that start later hear us within five.
	interval = 5 * time.Minute
	// maxMessage bounds a datagram: an announce for one torrent is ~150
	// bytes, so this still carries a few dozen infohashes.
	maxMessage = 1400
	// perMessage is how many infohashes one announce carries: ~52 bytes
	// each, well inside maxMessage.
	perMessage = 20
)

type group struct{ network, addr string }

// defaultGroups are BEP 14's multicast groups. Multicast stays on the
// LAN: IPv4 sends with TTL 1, and ff15:: is site-scoped.
var defaultGroups = []group{{"udp4", "239.192.152.143:6771"}, {"udp6", "[ff15::efc0:988f]:6771"}}

// groups and listenGroup are swapped out by tests, which cannot rely on
// multicast.
var (
	groups      = defaultGroups
	listenGroup = listenMulticast
)

// listenMulticast joins g on the default interface. shortcut: one
// interface only; join on every interface if LAN peers behind a second
// one are wanted.
func listenMulticast(network string, g *net.UDPAddr) (*net.UDPConn, error) {
	return net.ListenMulticastUDP(network, nil, g)
}

// Config is a session's Local Service Discovery, for every torrent it
// announces.
type Config struct {
	// InfoHashes are the torrents to announce and find peers for now.
	InfoHashes func() [][20]byte
	// Port is our listen port: LAN peers reach it without port mapping.
	Port uint16
	// Peers receives each neighbour that has torrent ih.
	Peers func(ih [20]byte, peers []netip.AddrPort)
	// Wake asks for an announce soon, as when a torrent starts.
	Wake   <-chan struct{}
	Logger *slog.Logger // nil discards
}

type node struct {
	cfg    Config
	cookie string // marks our own announces, which multicast loops back
	local  atomic.Pointer[[]netip.Prefix]
}

func newNode(cfg Config) *node {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	n := &node{cfg: cfg, cookie: rand.Text()[:12]}
	n.setLocal(nil)
	return n
}

// Run announces the torrent on every group it can join and passes the
// peers it hears to cfg.Peers, until ctx ends.
func Run(ctx context.Context, cfg Config) {
	n := newNode(cfg)
	n.refreshLocal()
	var wg sync.WaitGroup
	var wakes []chan struct{} // one per group joined
	for _, g := range groups {
		recv, send, to, err := open(g)
		if err != nil {
			n.cfg.Logger.Debug("LSD: cannot use group", "group", g.addr, "err", err)
			continue
		}
		wake := make(chan struct{}, 1)
		wakes = append(wakes, wake)
		stop := context.AfterFunc(ctx, func() { recv.Close(); send.Close() })
		defer stop()
		wg.Go(func() { n.read(recv) })
		wg.Go(func() { n.announce(ctx, send, to, g.addr, wake) })
	}
	if len(wakes) == 0 {
		n.cfg.Logger.Warn("LSD off: cannot join a multicast group")
		return
	}
	wg.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-cfg.Wake:
				for _, w := range wakes {
					select {
					case w <- struct{}{}:
					default: // one is due already
					}
				}
			}
		}
	})
	wg.Wait()
}

// open joins g for listening and opens a socket to announce to it from.
func open(g group) (recv, send *net.UDPConn, to *net.UDPAddr, err error) {
	if to, err = net.ResolveUDPAddr(g.network, g.addr); err != nil {
		return nil, nil, nil, err
	}
	if recv, err = listenGroup(g.network, to); err != nil {
		return nil, nil, nil, err
	}
	if send, err = net.ListenUDP(g.network, nil); err != nil {
		recv.Close()
		return nil, nil, nil, err
	}
	return recv, send, to, nil
}

func (n *node) read(c *net.UDPConn) {
	buf := make([]byte, maxMessage)
	for {
		k, src, err := c.ReadFromUDPAddrPort(buf)
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				n.cfg.Logger.Debug("LSD: read failed", "err", err)
			}
			return
		}
		n.handle(src, buf[:k])
	}
}

func (n *node) announce(ctx context.Context, c *net.UDPConn, to *net.UDPAddr, host string, wake <-chan struct{}) {
	var last time.Time // when we last announced anything
	for {
		hashes := n.cfg.InfoHashes()
		if len(hashes) > 0 {
			last = time.Now()
		}
		for chunk := range slices.Chunk(hashes, perMessage) {
			msg := encode(host, n.cfg.Port, chunk, n.cookie)
			if _, err := c.WriteToUDP(msg, to); err != nil && ctx.Err() == nil {
				n.cfg.Logger.Debug("LSD: announce failed", "group", host, "err", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		case <-wake:
			select { // at once if the last was long enough ago
			case <-ctx.Done():
				return
			case <-time.After(minGap - time.Since(last)):
			}
		}
		n.refreshLocal() // addresses change, e.g. on another Wi-Fi
	}
}

// handle turns a neighbour's announce for our torrent into a peer. The
// sender must be on one of our networks: multicast never crosses a
// router, so anything else is a forged datagram steering our dials.
func (n *node) handle(src netip.AddrPort, b []byte) {
	ip := src.Addr().Unmap()
	if !n.onLink(ip) {
		return
	}
	a, err := parse(b)
	if err != nil || a.cookie == n.cookie {
		return
	}
	ours := n.cfg.InfoHashes()
	for _, ih := range a.hashes {
		if slices.Contains(ours, ih) {
			n.cfg.Peers(ih, []netip.AddrPort{netip.AddrPortFrom(ip, a.port)}) // the zone stays: link-local needs it to dial
		}
	}
}

func (n *node) onLink(ip netip.Addr) bool {
	ip = ip.WithZone("") // Prefix.Contains never matches a zoned address
	for _, p := range *n.local.Load() {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

func (n *node) setLocal(p []netip.Prefix) { n.local.Store(&p) }

// refreshLocal reads the networks our interfaces are on.
func (n *node) refreshLocal() {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		n.cfg.Logger.Debug("LSD: cannot list interface addresses", "err", err)
		return
	}
	var local []netip.Prefix
	for _, a := range addrs {
		ipn, ok := a.(*net.IPNet)
		if !ok {
			continue
		}
		ip, ok := netip.AddrFromSlice(ipn.IP)
		ones, bits := ipn.Mask.Size()
		if !ok || bits == 0 {
			continue
		}
		if ip.Is4In6() && bits == 128 {
			ones -= 96
		}
		if p, err := ip.Unmap().Prefix(ones); err == nil && ones > 0 {
			local = append(local, p)
		}
	}
	n.setLocal(local)
}

// encode builds a BEP 14 announce for one torrent.
func encode(host string, port uint16, hashes [][20]byte, cookie string) []byte {
	b := fmt.Appendf(nil, "BT-SEARCH * HTTP/1.1\r\nHost: %s\r\nPort: %d\r\n", host, port)
	for _, ih := range hashes {
		b = fmt.Appendf(b, "Infohash: %x\r\n", ih)
	}
	if cookie != "" {
		b = fmt.Appendf(b, "cookie: %s\r\n", cookie)
	}
	return append(b, "\r\n\r\n"...)
}

type announcement struct {
	port   uint16
	hashes [][20]byte
	cookie string
}

var errMalformed = errors.New("lsd: malformed announce")

// parse reads a BEP 14 announce. Header names are case-insensitive, and
// lines may end in \n alone; bad infohashes are skipped.
func parse(b []byte) (announcement, error) {
	lines := strings.Split(strings.ReplaceAll(string(b), "\r\n", "\n"), "\n")
	if lines[0] != "BT-SEARCH * HTTP/1.1" {
		return announcement{}, errMalformed
	}
	var a announcement
	for _, line := range lines[1:] {
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "port":
			p, err := strconv.ParseUint(value, 10, 16)
			if err != nil {
				return announcement{}, errMalformed
			}
			a.port = uint16(p)
		case "infohash":
			var h [20]byte
			if len(value) == 2*len(h) {
				if _, err := hex.Decode(h[:], []byte(value)); err == nil {
					a.hashes = append(a.hashes, h)
				}
			}
		case "cookie":
			a.cookie = value
		}
	}
	if a.port == 0 || len(a.hashes) == 0 {
		return announcement{}, errMalformed
	}
	return a, nil
}
