package udpmux

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"
)

type got struct {
	b    []byte
	from netip.AddrPort
}

// collect returns a handler that copies what it is given onto a channel.
func collect() (Handler, chan got) {
	ch := make(chan got, 16)
	return func(b []byte, from netip.AddrPort) { ch <- got{bytes.Clone(b), from} }, ch
}

func run(t *testing.T, e *Endpoint) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { e.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

func send(t *testing.T, to netip.AddrPort, b []byte) {
	t.Helper()
	c, err := net.DialUDP("udp4", nil, net.UDPAddrFromAddrPort(to))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Write(b); err != nil {
		t.Fatal(err)
	}
}

func expect(t *testing.T, ch chan got, want []byte) got {
	t.Helper()
	select {
	case g := <-ch:
		if !bytes.Equal(g.b, want) {
			t.Fatalf("got %q, want %q", g.b, want)
		}
		return g
	case <-time.After(2 * time.Second):
		t.Fatalf("no datagram %q", want)
	}
	return got{}
}

func none(t *testing.T, chs ...chan got) {
	t.Helper()
	time.Sleep(50 * time.Millisecond)
	for _, ch := range chs {
		select {
		case g := <-ch:
			t.Fatalf("unexpected datagram %q", g.b)
		default:
		}
	}
}

func open(t *testing.T) (*Endpoint, netip.AddrPort) {
	t.Helper()
	e, err := Open(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	return e, netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), e.Port())
}

func TestRouteFirstMatchWins(t *testing.T) {
	e, addr := open(t)
	ha, a := collect()
	hb, b := collect()
	e.Route(func(p []byte) bool { return p[0] == 'd' }, ha)
	e.Route(func(p []byte) bool { return p[0] == 0x41 || p[0] == 'd' }, hb)
	run(t, e)
	send(t, addr, []byte("d1:ae"))
	send(t, addr, []byte{0x41, 1, 2})
	send(t, addr, []byte("x"))
	expect(t, a, []byte("d1:ae"))
	expect(t, b, []byte{0x41, 1, 2})
	none(t, a, b)
}

func TestDropsOversized(t *testing.T) {
	e, addr := open(t)
	h, ch := collect()
	e.Route(func([]byte) bool { return true }, h)
	run(t, e)
	send(t, addr, make([]byte, MaxDatagram+1))
	big := bytes.Repeat([]byte{7}, MaxDatagram)
	send(t, addr, big)
	expect(t, ch, big)
	none(t, ch)
}

// fakeConn delivers scripted reads, then blocks until closed.
type fakeConn struct {
	net.PacketConn
	reads  chan fakeRead
	closed chan struct{}
	once   sync.Once
}

type fakeRead struct {
	b    []byte
	from net.Addr
	err  error
}

func newFake(reads ...fakeRead) *fakeConn {
	f := &fakeConn{reads: make(chan fakeRead, len(reads)), closed: make(chan struct{})}
	for _, r := range reads {
		f.reads <- r
	}
	return f
}

func (f *fakeConn) ReadFrom(p []byte) (int, net.Addr, error) {
	select {
	case r := <-f.reads:
		return copy(p, r.b), r.from, r.err
	case <-f.closed:
		return 0, nil, net.ErrClosed
	}
}

func (f *fakeConn) Close() error { f.once.Do(func() { close(f.closed) }); return nil }

func (f *fakeConn) LocalAddr() net.Addr { return &net.UDPAddr{IP: net.IPv4zero, Port: 9} }

// A dual-stack socket reports IPv4 senders as ::ffff:a.b.c.d: handlers
// must see the plain IPv4 address, or one peer gets two identities.
func TestUnmapsSender(t *testing.T) {
	from := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("[::ffff:127.0.0.1]:9"))
	e := newEndpoint(newFake(fakeRead{b: []byte("d"), from: from}), nil)
	h, ch := collect()
	e.Route(func([]byte) bool { return true }, h)
	run(t, e)
	if g := expect(t, ch, []byte("d")); g.from != netip.MustParseAddrPort("127.0.0.1:9") {
		t.Fatalf("from %v", g.from)
	}
}

// Windows reports an ICMP port-unreachable for an earlier send as a read
// error: the loop must carry on.
func TestReadErrorKeepsLoop(t *testing.T) {
	from := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:9"))
	e := newEndpoint(newFake(fakeRead{err: errors.New("icmp")}, fakeRead{b: []byte("d"), from: from}), nil)
	h, ch := collect()
	e.Route(func([]byte) bool { return true }, h)
	run(t, e)
	expect(t, ch, []byte("d"))
}

func TestWriteToFamily(t *testing.T) {
	recv, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer recv.Close()
	c4, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	e := newEndpoint(c4, nil)
	run(t, e)
	if e.Has6() {
		t.Fatal("Has6 without an IPv6 socket")
	}
	if err := e.WriteTo([]byte("x"), netip.MustParseAddrPort("[::1]:9")); err == nil {
		t.Fatal("IPv6 write without an IPv6 socket succeeded")
	}
	if err := e.WriteTo([]byte("hi"), recv.LocalAddr().(*net.UDPAddr).AddrPort()); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 8)
	_ = recv.SetReadDeadline(time.Now().Add(2 * time.Second))
	if n, _, err := recv.ReadFrom(buf); err != nil || string(buf[:n]) != "hi" {
		t.Fatalf("read %q, %v", buf[:n], err)
	}
}

func TestRunClosesSockets(t *testing.T) {
	e, addr := open(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { e.Run(ctx); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return")
	}
	if err := e.WriteTo([]byte("x"), addr); err == nil {
		t.Fatal("write after Run ended succeeded")
	}
}
