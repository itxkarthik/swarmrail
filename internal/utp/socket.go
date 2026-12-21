package utp

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"maps"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"
)

// Buffers per conn: what we hold for the reader, and what Write may queue.
const (
	maxRecvBuf = 1 << 20
	maxSendBuf = 1 << 20
)

// Limits on what peers can make us keep.
const (
	maxConns       = 512
	maxHalfOpen    = 64 // inbound conns we heard nothing on since their SYN
	synPerIPPerSec = 10
	acceptBacklog  = 32
	resetsPerSec   = 10
	maxSynTracked  = 4096 // IPs counted per second; past it, SYNs from new IPs wait
)

var errTooMany = errors.New("utp: too many connections")

var (
	// ErrReset is the peer ending the conn abruptly; data not yet read is
	// lost, as with a TCP reset.
	ErrReset = errors.New("utp: connection reset")
	// ErrRefused is a dial nobody answered.
	ErrRefused = errors.New("utp: no answer to connect")
)

// PacketWriter sends one UDP datagram; it must not keep b.
type PacketWriter interface {
	WriteTo(b []byte, to netip.AddrPort) error
}

type connKey struct {
	addr netip.AddrPort
	id   uint16 // the conn's recv id: what the peer's packets carry
}

// Socket runs uTP conns over one UDP socket: it sends through a
// PacketWriter and is handed the socket's uTP datagrams through Handle.
type Socket struct {
	w      PacketWriter
	port   uint16
	accept chan *conn

	closed, lnClosed  chan struct{}
	closeOnce, lnOnce sync.Once

	mu        sync.Mutex // never held while taking a conn's mu
	conns     map[connKey]*conn
	halfOpen  int
	synSecond time.Time          // when the current second of SYN counts began
	syns      map[netip.Addr]int // SYNs per IP this second
	resets    struct {           // a token bucket: resetsPerSec, as a burst too
		tokens float64
		last   time.Time
	}
}

// NewSocket is a Socket sending through w; localPort is the UDP port, for
// LocalAddr. It accepts inbound conns until its Listener is closed.
func NewSocket(w PacketWriter, localPort uint16) *Socket {
	return &Socket{
		w: w, port: localPort,
		accept: make(chan *conn, acceptBacklog),
		closed: make(chan struct{}), lnClosed: make(chan struct{}),
		conns: map[connKey]*conn{}, syns: map[netip.Addr]int{},
	}
}

func randUint16() uint16 {
	var b [2]byte
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint16(b[:])
}

// randID picks conn ids and randSeq first sequence numbers; tests replace
// them.
var randID, randSeq = randUint16, randUint16

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func unmap(a netip.AddrPort) netip.AddrPort { return netip.AddrPortFrom(a.Addr().Unmap(), a.Port()) }

// Handle takes one datagram from the UDP socket. It keeps nothing of b.
func (s *Socket) Handle(b []byte, from netip.AddrPort) {
	if len(b) > maxRecv {
		return
	}
	p, err := parse(b)
	if err != nil {
		return
	}
	from, now := unmap(from), time.Now()
	if p.h.typ == stSyn {
		s.handleSyn(p, from, now)
		return
	}
	c, closed := s.lookup(from, p.h)
	switch {
	case closed:
	case c != nil:
		c.mu.Lock()
		c.handle(p, now)
		c.mu.Unlock()
	case p.h.typ != stReset:
		s.sendReset(from, p.h.connID, p.h.seq)
	}
}

// lookup finds the conn a packet is for. A RESET may carry either of the
// conn's ids, as libutp sends them.
func (s *Socket) lookup(from netip.AddrPort, h header) (_ *conn, closed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if isClosed(s.closed) {
		return nil, true
	}
	if c := s.conns[connKey{from, h.connID}]; c != nil {
		return c, false
	}
	if h.typ == stReset {
		for _, id := range []uint16{h.connID + 1, h.connID - 1} {
			if c := s.conns[connKey{from, id}]; c != nil && c.sendID == h.connID {
				return c, false
			}
		}
	}
	return nil, false
}

// synAllowed counts a SYN from ip against its per-second budget; s.mu is
// held.
func (s *Socket) synAllowed(ip netip.Addr, now time.Time) bool {
	if now.Sub(s.synSecond) >= time.Second {
		clear(s.syns)
		s.synSecond = now
	}
	n, seen := s.syns[ip]
	if n >= synPerIPPerSec || !seen && len(s.syns) >= maxSynTracked {
		return false
	}
	s.syns[ip] = n + 1
	return true
}

func (s *Socket) handleSyn(p packet, from netip.AddrPort, now time.Time) {
	key := connKey{from, p.h.connID + 1}
	s.mu.Lock()
	if isClosed(s.closed) || !s.synAllowed(from.Addr(), now) {
		s.mu.Unlock()
		return
	}
	if c := s.conns[key]; c != nil { // our answer was lost: they ask again
		s.mu.Unlock()
		c.mu.Lock()
		c.handle(p, now)
		c.mu.Unlock()
		return
	}
	if isClosed(s.lnClosed) || len(s.accept) == cap(s.accept) {
		s.mu.Unlock()
		s.sendReset(from, p.h.connID, p.h.seq)
		return
	}
	if len(s.conns) >= maxConns || s.halfOpen >= maxHalfOpen {
		s.mu.Unlock() // dropped unanswered: an answer to a spoofed SYN would hit a bystander
		return
	}
	s.halfOpen++
	c := newConn(s, from, key.id, p.h.connID, now)
	c.state, c.ackNr, c.seqNr = synRecv, p.h.seq, randSeq()
	s.conns[key] = c
	s.accept <- c // room checked above; only Handle sends, one datagram at a time
	s.mu.Unlock()

	c.mu.Lock()
	c.sendState(now)
	c.arm(now)
	c.mu.Unlock()
}

// sendReset answers a packet for a conn we do not have, at most
// resetsPerSec a second.
func (s *Socket) sendReset(to netip.AddrPort, id, seq uint16) {
	now := time.Now()
	s.mu.Lock()
	b := &s.resets
	b.tokens = min(b.tokens+now.Sub(b.last).Seconds()*resetsPerSec, resetsPerSec)
	b.last = now
	ok := b.tokens >= 1
	if ok {
		b.tokens--
	}
	s.mu.Unlock()
	if !ok {
		return
	}
	p := packet{h: header{typ: stReset, connID: id, tsMicro: uint32(time.Now().UnixMicro()), seq: randSeq(), ack: seq}}
	_ = s.w.WriteTo(p.append(nil), to)
}

// forget stops routing to c.
func (s *Socket) forget(c *conn, halfOpen bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if k := (connKey{c.remote, c.recvID}); s.conns[k] == c {
		delete(s.conns, k)
		if halfOpen {
			s.halfOpen--
		}
	}
}

// opened counts an inbound conn as no longer half-open.
func (s *Socket) opened() {
	s.mu.Lock()
	s.halfOpen--
	s.mu.Unlock()
}

// DialContext connects to a uTP peer at to; with no answer it gives up
// after 7 seconds with ErrRefused.
func (s *Socket) DialContext(ctx context.Context, to netip.AddrPort) (net.Conn, error) {
	to, now := unmap(to), time.Now()
	s.mu.Lock()
	if isClosed(s.closed) {
		s.mu.Unlock()
		return nil, net.ErrClosed
	}
	if len(s.conns) >= maxConns {
		s.mu.Unlock()
		return nil, errTooMany
	}
	id := randID()
	for s.conns[connKey{to, id}] != nil {
		id = randID()
	}
	c := newConn(s, to, id, id+1, now)
	c.state = synSent
	s.conns[connKey{to, id}] = c
	s.mu.Unlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	c.seqNr = randSeq()
	c.sendNew(stSyn, nil, now)
	c.arm(now)
	for c.state == synSent && c.err == nil {
		ch := c.changed
		c.mu.Unlock()
		select {
		case <-ch:
			c.mu.Lock()
		case <-ctx.Done():
			c.mu.Lock()
			if c.state == synSent && c.err == nil {
				c.reset(ctx.Err())
			}
		}
	}
	if c.err != nil {
		return nil, c.err
	}
	return c, nil
}

// Listener accepts inbound conns. Closing it refuses new ones and resets
// those not yet accepted.
func (s *Socket) Listener() net.Listener { return listener{s} }

// Close resets every conn; Accept and DialContext then fail.
func (s *Socket) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		close(s.closed)
		cs := slices.Collect(maps.Values(s.conns))
		s.mu.Unlock()
		for _, c := range cs {
			c.mu.Lock()
			c.reset(net.ErrClosed)
			c.mu.Unlock()
		}
	})
	return nil
}

type listener struct{ s *Socket }

func (l listener) Accept() (net.Conn, error) {
	if isClosed(l.s.closed) || isClosed(l.s.lnClosed) {
		return nil, net.ErrClosed
	}
	select {
	case <-l.s.closed:
		return nil, net.ErrClosed
	case <-l.s.lnClosed:
		return nil, net.ErrClosed
	case c := <-l.s.accept:
		return c, nil
	}
}

func (l listener) Close() error {
	l.s.lnOnce.Do(func() {
		l.s.mu.Lock()
		close(l.s.lnClosed)
		l.s.mu.Unlock()
		for {
			select {
			case c := <-l.s.accept:
				c.mu.Lock()
				c.reset(net.ErrClosed)
				c.mu.Unlock()
			default:
				return
			}
		}
	})
	return nil
}

func (l listener) Addr() net.Addr { return &net.UDPAddr{Port: int(l.s.port)} }
