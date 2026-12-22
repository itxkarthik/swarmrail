// Package udpmux shares one UDP socket per address family between the
// protocols that use the listen port (the DHT and uTP): one reader per
// socket hands each datagram to the first route that claims it.
package udpmux

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"sync"
)

// MaxDatagram is the largest datagram routed; larger ones are dropped.
const MaxDatagram = 1500

// recvBuf is the receive buffer asked for: room for a few uTP peers'
// windows (1 MiB each) arriving at once. A system's default holds a
// fraction of one, and what does not fit is lost, which uTP takes for a
// full link and slows down.
const recvBuf = 4 << 20

// Handler takes one datagram. b is valid only during the call: copy it to
// keep it.
type Handler func(b []byte, from netip.AddrPort)

type route struct {
	match func([]byte) bool
	h     Handler
}

// Endpoint is the listen port's UDP sockets.
type Endpoint struct {
	c4, c6 net.PacketConn // c6 is nil without IPv6
	routes []route
}

// Open listens on UDP port (0 picks one) over IPv4 and, where the machine
// has it, over IPv6 on the same port number.
func Open(port int, log *slog.Logger) (*Endpoint, error) {
	c4, err := net.ListenUDP("udp4", &net.UDPAddr{Port: port})
	if err != nil {
		return nil, err
	}
	var c6 net.PacketConn
	port = c4.LocalAddr().(*net.UDPAddr).Port
	if c, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6unspecified, Port: port}); err != nil {
		if log != nil {
			log.Info("UDP over IPv4 only", "err", err)
		}
	} else {
		c6 = c
		growBuffer(c, log)
	}
	growBuffer(c4, log)
	return newEndpoint(c4, c6), nil
}

// growBuffer asks for recvBuf. Linux grants up to net.core.rmem_max without
// saying so; a refusal elsewhere leaves the default, slower but working.
func growBuffer(c *net.UDPConn, log *slog.Logger) {
	if err := c.SetReadBuffer(recvBuf); err != nil && log != nil {
		log.Info("UDP receive buffer left at its default", "err", err)
	}
}

func newEndpoint(c4, c6 net.PacketConn) *Endpoint { return &Endpoint{c4: c4, c6: c6} }

// Route sends datagrams that match to h; the first matching route wins and
// unmatched datagrams are dropped. Call it before Run.
func (e *Endpoint) Route(match func(b []byte) bool, h Handler) {
	e.routes = append(e.routes, route{match, h})
}

// Port is the UDP port number.
func (e *Endpoint) Port() uint16 { return uint16(e.c4.LocalAddr().(*net.UDPAddr).Port) }

// Has6 reports whether there is an IPv6 socket.
func (e *Endpoint) Has6() bool { return e.c6 != nil }

var errNoFamily = errors.New("udpmux: no socket for that address family")

// WriteTo sends b to to on the socket of its address family.
func (e *Endpoint) WriteTo(b []byte, to netip.AddrPort) error {
	to = netip.AddrPortFrom(to.Addr().Unmap(), to.Port())
	c := e.c4
	if !to.Addr().Is4() {
		c = e.c6
	}
	if c == nil {
		return errNoFamily
	}
	_, err := c.WriteTo(b, net.UDPAddrFromAddrPort(to))
	return err
}

// Run reads every socket until ctx ends, then closes them.
func (e *Endpoint) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, c := range []net.PacketConn{e.c4, e.c6} {
		if c != nil {
			wg.Go(func() { e.read(c) })
		}
	}
	<-ctx.Done()
	e.c4.Close()
	if e.c6 != nil {
		e.c6.Close()
	}
	wg.Wait()
}

func (e *Endpoint) read(c net.PacketConn) {
	buf := make([]byte, MaxDatagram+1)
	for {
		n, addr, err := c.ReadFrom(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		ua, ok := addr.(*net.UDPAddr)
		if err != nil || !ok || n == 0 || n > MaxDatagram {
			continue // e.g. an ICMP error for an earlier send (Windows)
		}
		ap := ua.AddrPort()
		e.dispatch(buf[:n], netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()))
	}
}

func (e *Endpoint) dispatch(b []byte, from netip.AddrPort) {
	for _, r := range e.routes {
		if r.match(b) {
			r.h(b, from)
			return
		}
	}
}
