package utp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/netip"
	"sync"
	"testing"
	"time"
)

type sentPacket struct {
	to netip.AddrPort
	p  packet
}

// recorder is a PacketWriter keeping what a Socket sends.
type recorder struct {
	mu   sync.Mutex
	sent []sentPacket
}

func (r *recorder) WriteTo(b []byte, to netip.AddrPort) error {
	p, err := parse(bytes.Clone(b))
	if err != nil {
		panic("socket sent a malformed packet")
	}
	r.mu.Lock()
	r.sent = append(r.sent, sentPacket{to, p})
	r.mu.Unlock()
	return nil
}

// count is how many packets of type typ went to (any address, if invalid) to.
func (r *recorder) count(typ uint8, to netip.AddrPort) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, s := range r.sent {
		if s.p.h.typ == typ && (!to.IsValid() || s.to == to) {
			n++
		}
	}
	return n
}

func rawPacket(typ uint8, id, seq, ack uint16, wnd uint32, payload []byte) []byte {
	p := packet{h: header{typ: typ, connID: id, wnd: wnd, seq: seq, ack: ack}, payload: payload}
	return p.append(nil)
}

func peerAddr(i int) netip.AddrPort {
	return netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 1, byte(i >> 8), byte(i)}), 6881)
}

// rawSocket is a Socket on a recorder, closed when the test ends.
func rawSocket(t testing.TB) (*Socket, *recorder) {
	t.Helper()
	r := &recorder{}
	s := NewSocket(r, 6881)
	t.Cleanup(func() { s.Close() })
	return s, r
}

// drainAccept takes the conns Handle queued for Accept, as an app that
// accepts at once would: Handle queues before it returns.
func drainAccept(s *Socket) {
	for {
		select {
		case <-s.accept:
		default:
			return
		}
	}
}

// open makes an inbound conn from addr with SYN id, and answers it so it
// is no longer half-open.
func open(s *Socket, addr netip.AddrPort, id uint16) {
	s.Handle(rawPacket(stSyn, id, 1000, 0, 1<<20, nil), addr)
	s.Handle(rawPacket(stState, id+1, 1001, 0, 1<<20, nil), addr)
}

func TestHalfOpenCap(t *testing.T) {
	s, r := rawSocket(t)
	for i := range maxHalfOpen {
		s.Handle(rawPacket(stSyn, 7, 1, 0, 1<<20, nil), peerAddr(i))
		drainAccept(s)
	}
	late := peerAddr(maxHalfOpen)
	s.Handle(rawPacket(stSyn, 7, 1, 0, 1<<20, nil), late)
	if conns(s) != maxHalfOpen || r.count(stState, late) != 0 {
		t.Fatalf("%d conns, %d answers to the SYN over the cap", conns(s), r.count(stState, late))
	}
	s.Handle(rawPacket(stState, 8, 2, 0, 1<<20, nil), peerAddr(0)) // one completes
	s.Handle(rawPacket(stSyn, 7, 1, 0, 1<<20, nil), late)
	if conns(s) != maxHalfOpen+1 {
		t.Fatalf("%d conns: a completed handshake should free a half-open slot", conns(s))
	}
}

func TestSynRateLimit(t *testing.T) {
	s, _ := rawSocket(t)
	from := func(port uint16) netip.AddrPort { return netip.AddrPortFrom(peerAddr(1).Addr(), port) }
	for i := range synPerIPPerSec + 5 {
		open(s, from(uint16(1000+i)), 7)
		drainAccept(s)
	}
	if conns(s) != synPerIPPerSec {
		t.Fatalf("%d conns from one IP in a second, want %d", conns(s), synPerIPPerSec)
	}
	time.Sleep(1100 * time.Millisecond)
	open(s, from(2000), 7)
	if conns(s) != synPerIPPerSec+1 {
		t.Fatal("a SYN a second later was refused")
	}
}

func TestConnCap(t *testing.T) {
	s, _ := rawSocket(t)
	for i := range maxConns + 3 {
		open(s, peerAddr(i), 7)
		drainAccept(s)
	}
	if conns(s) != maxConns {
		t.Fatalf("%d conns, want the %d cap", conns(s), maxConns)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := s.DialContext(ctx, peerAddr(9999)); err != errTooMany {
		t.Fatalf("dial at the cap: %v, want errTooMany", err)
	}
}

func TestAcceptBacklogFull(t *testing.T) {
	s, r := rawSocket(t) // nobody accepts
	for i := range acceptBacklog {
		open(s, peerAddr(i), 7)
	}
	late := peerAddr(acceptBacklog)
	s.Handle(rawPacket(stSyn, 7, 1, 0, 1<<20, nil), late)
	if conns(s) != acceptBacklog || r.count(stReset, late) != 1 {
		t.Fatalf("%d conns, %d resets to the SYN past the backlog", conns(s), r.count(stReset, late))
	}
}

func TestUnknownConnIDDropped(t *testing.T) {
	s, r := rawSocket(t)
	for i := range 50 {
		s.Handle(rawPacket(stData, uint16(i), 1, 0, 1<<20, []byte("x")), peerAddr(i))
	}
	if n := r.count(stReset, netip.AddrPort{}); n > resetsPerSec {
		t.Fatalf("%d resets in a burst, want at most %d", n, resetsPerSec)
	}
}

// A peer advertising a 4 GiB window and acking nothing gets no more than
// our send buffer queued for it.
func TestNoAllocFromPeerWindow(t *testing.T) {
	s, r := rawSocket(t)
	from := peerAddr(1)
	s.Handle(rawPacket(stSyn, 7, 1000, 0, 0xffffffff, nil), from)
	c, err := s.Listener().Accept()
	if err != nil {
		t.Fatal(err)
	}
	s.Handle(rawPacket(stState, 8, 1001, 0, 0xffffffff, nil), from)
	errc := send(c, make([]byte, 4<<20))
	time.Sleep(300 * time.Millisecond)
	cc := c.(*conn)
	cc.mu.Lock()
	held := cc.pending.Len() + cc.queued
	cc.mu.Unlock()
	if held > maxSendBuf {
		t.Fatalf("holding %d bytes for the peer, over the %d cap", held, maxSendBuf)
	}
	if r.count(stData, from) == 0 {
		t.Fatal("sent nothing into a huge window")
	}
	c.Close()
	<-errc
}

func FuzzHandle(f *testing.F) {
	f.Add(rawPacket(stData, 8, 1001, 0, 1<<20, []byte("hello")), false)
	f.Add(rawPacket(stData, 8, 1005, 0, 1<<20, []byte("early")), false)
	f.Add(rawPacket(stFin, 8, 1001, 0, 0, nil), false)
	f.Add(rawPacket(stReset, 7, 0, 0, 0, nil), false)
	f.Add(rawPacket(stSyn, 99, 1, 0, 1<<20, nil), true)
	sack := packet{h: header{typ: stState, connID: 8, seq: 1001, wnd: 1 << 20}, sack: []byte{0xff, 0xff, 0xff, 0xff}}
	f.Add(sack.append(nil), false)
	f.Fuzz(func(t *testing.T, b []byte, stranger bool) {
		s, _ := rawSocket(t)
		from := peerAddr(1)
		open(s, from, 7)
		drainAccept(s)
		if stranger {
			from = peerAddr(2)
		}
		for range 3 {
			s.Handle(b, from)
			drainAccept(s)
		}
		s.mu.Lock()
		n := len(s.conns)
		cs := make([]*conn, 0, n)
		for _, c := range s.conns {
			cs = append(cs, c)
		}
		s.mu.Unlock()
		if n > 2 {
			t.Fatalf("%d conns from 2 peers", n)
		}
		for _, c := range cs {
			c.mu.Lock()
			held := c.rbuf.Len() + c.aheadLen
			c.mu.Unlock()
			if held > maxRecvBuf {
				t.Fatalf("holding %d received bytes", held)
			}
		}
	})
}

// Packets held past a gap were SACKed, so libtorrent and libutp never send
// them again: when the gap fills with the buffer near full, they must be
// delivered, not dropped, or the stream waits forever for them.
func TestGapFillKeepsSackedData(t *testing.T) {
	s, _ := rawSocket(t)
	from := peerAddr(1)
	open(s, from, 7)
	c, err := s.Listener().Accept()
	if err != nil {
		t.Fatal(err)
	}
	const size = 1000
	k := (maxRecvBuf - 2*size) / size // in order: 2576 bytes of room left
	data := func(seq uint16) []byte { return bytes.Repeat([]byte{byte(seq)}, size) }
	send := func(seq uint16) { s.Handle(rawPacket(stData, 8, seq, 0, 1<<20, data(seq)), from) }
	gap := uint16(1001 + k)
	for seq := uint16(1001); seq != gap; seq++ {
		send(seq)
	}
	send(gap + 1) // SACKed
	send(gap + 2) // SACKed
	send(gap)     // fills the hole: rbuf+ahead+it passes 1 MiB
	want := make([]byte, 0, (k+3)*size)
	for seq := uint16(1001); seq != gap+3; seq++ {
		want = append(want, data(seq)...)
	}
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, len(want))
	if n, err := io.ReadFull(c, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read %d of %d bytes, err %v: the SACKed packets were dropped", n, len(want), err)
	}
}

// last is the last packet sent.
func (r *recorder) last() packet {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sent[len(r.sent)-1].p
}

// A window we last advertised below a full packet from a peer with MTU
// discovery (up to maxRecv bytes) keeps libutp from sending: once the app
// reads, we must say the window is open, not leave it to the keepalive.
func TestWindowUpdateAfterNarrowWindow(t *testing.T) {
	s, r := rawSocket(t)
	from := peerAddr(1)
	open(s, from, 7)
	c, err := s.Listener().Accept()
	if err != nil {
		t.Fatal(err)
	}
	const narrow = 1300 // over maxPayload, under a 1452-byte libtorrent payload
	seq, left := uint16(1001), maxRecvBuf-narrow
	for left > 0 {
		n := min(left, 1000)
		s.Handle(rawPacket(stData, 8, seq, 0, 1<<20, make([]byte, n)), from)
		seq, left = seq+1, left-n
	}
	waitFor(t, "the ACK advertising the narrow window", func() bool {
		p := r.last()
		return p.h.typ == stState && p.h.ack == seq-1 && p.h.wnd == narrow
	})
	states := r.count(stState, from)
	if _, err := io.ReadFull(c, make([]byte, maxRecvBuf/2)); err != nil {
		t.Fatal(err)
	}
	if r.count(stState, from) == states {
		t.Fatal("no window update after the read reopened a narrow window")
	}
}

// A conn that got only a SYN gives its half-open slot back after
// halfOpenTimeout.
func TestHalfOpenIdleTimeout(t *testing.T) {
	i := halfOpenTimeout
	t.Cleanup(func() { halfOpenTimeout = i })
	halfOpenTimeout = 200 * time.Millisecond
	s, _ := rawSocket(t)
	s.Handle(rawPacket(stSyn, 7, 1, 0, 1<<20, nil), peerAddr(1))
	if conns(s) != 1 {
		t.Fatal("the SYN made no conn")
	}
	waitFor(t, "the half-open conn to time out", func() bool { return conns(s) == 0 })
}

// With the defaults, a SYN alone holds a half-open slot for about 10 s, so
// spoofed SYNs cannot keep the 64 slots full cheaply: a legitimate
// initiator speaks well inside that (its SYN retries end at 7 s).
func TestHalfOpenTimeoutDefault(t *testing.T) {
	s, _ := rawSocket(t)
	s.Handle(rawPacket(stSyn, 7, 1, 0, 1<<20, nil), peerAddr(1))
	start := time.Now()
	for conns(s) != 0 {
		if time.Since(start) > 11*time.Second {
			t.Fatalf("half-open conn still held after %v", time.Since(start))
		}
		time.Sleep(50 * time.Millisecond)
	}
	if d := time.Since(start); d < 9*time.Second {
		t.Fatalf("half-open conn dropped after %v, want about 10 s", d)
	}
}

// ACKs that only move the peer's window, acking nothing new, are window
// updates, not duplicate ACKs (RFC 5681): they must not fast-retransmit
// or shrink the congestion window.
func TestWindowUpdatesAreNotDupAcks(t *testing.T) {
	s, r := rawSocket(t)
	from := peerAddr(1)
	open(s, from, 7)
	nc, err := s.Listener().Accept()
	if err != nil {
		t.Fatal(err)
	}
	c := nc.(*conn)
	c.mu.Lock()
	ack := c.seqNr - 1 // acks nothing we are about to send
	c.mu.Unlock()
	if _, err := c.Write(make([]byte, 3*maxPayload)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "3 DATA in flight", func() bool { return r.count(stData, from) == 3 })
	c.mu.Lock()
	cwnd := c.cc.window()
	c.mu.Unlock()
	for i := range 4 {
		s.Handle(rawPacket(stState, 8, 1001, ack, uint32(1<<19+i*1000), nil), from)
	}
	time.Sleep(50 * time.Millisecond)
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := r.count(stData, from); n != 3 || c.cc.window() != cwnd {
		t.Fatalf("%d DATA sent, cwnd %d → %d: window updates counted as duplicate ACKs", n, cwnd, c.cc.window())
	}
}

// Inbound conns queue while nothing accepts (a magnet still fetching its
// metadata): the backlog bounds them, a peer that gives up frees its conn
// slot at once, and once accepting starts the stale conns come out dead
// and new peers get in again.
func TestStaleBacklogDrains(t *testing.T) {
	s, _ := rawSocket(t)
	for i := range acceptBacklog {
		open(s, peerAddr(i), 7)
	}
	for i := range 10 { // more peers while the backlog is full
		s.Handle(rawPacket(stSyn, 7, 1000, 0, 1<<20, nil), peerAddr(acceptBacklog+i))
	}
	if n := conns(s); n != acceptBacklog {
		t.Fatalf("%d conns with a full backlog, want %d", n, acceptBacklog)
	}
	for i := range acceptBacklog { // they all give up
		s.Handle(rawPacket(stReset, 8, 1001, 0, 1<<20, nil), peerAddr(i))
	}
	if n := conns(s); n != 0 {
		t.Fatalf("%d conns still held after their peers reset", n)
	}
	ln := s.Listener()
	for range acceptBacklog {
		c, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Read(make([]byte, 1)); !errors.Is(err, ErrReset) {
			t.Fatalf("stale conn read: %v, want ErrReset", err)
		}
	}
	late := peerAddr(1000)
	open(s, late, 7)
	c, err := ln.Accept()
	if err != nil || c.RemoteAddr().String() != late.String() {
		t.Fatalf("accept after draining: %v, %v; want the new peer", c, err)
	}
}

// Repeated ACKs whose window shrinks are duplicate ACKs: a receiver
// counts the out-of-order packets it holds against its window (ours does),
// so the ACKs after a loss carry ever smaller windows, and three of them
// must fast-retransmit.
func TestShrinkingDupAcksRetransmit(t *testing.T) {
	s, r := rawSocket(t)
	from := peerAddr(1)
	open(s, from, 7)
	nc, err := s.Listener().Accept()
	if err != nil {
		t.Fatal(err)
	}
	c := nc.(*conn)
	c.mu.Lock()
	ack := c.seqNr - 1
	c.mu.Unlock()
	if _, err := c.Write(make([]byte, 4*maxPayload)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "4 DATA in flight", func() bool { return r.count(stData, from) == 4 })
	for i := range 3 {
		s.Handle(rawPacket(stState, 8, 1001, ack, uint32(1<<20-(i+1)*maxPayload), nil), from)
	}
	time.Sleep(100 * time.Millisecond) // well before the 1 s retransmit timer
	if n := r.count(stData, from); n != 5 {
		t.Fatalf("%d DATA sent, want the 4 and a fast retransmit", n)
	}
}

// Keep-alive ACKs on an idle conn are not duplicate ACKs: with nothing in
// flight they say nothing of loss, so they must not fast-retransmit the
// first packet sent after them.
func TestIdleAcksAreNotDupAcks(t *testing.T) {
	s, r := rawSocket(t)
	from := peerAddr(1)
	open(s, from, 7)
	nc, err := s.Listener().Accept()
	if err != nil {
		t.Fatal(err)
	}
	c := nc.(*conn)
	c.mu.Lock()
	ack := c.seqNr - 1
	c.mu.Unlock()
	keepAlive := func() { s.Handle(rawPacket(stState, 8, 1001, ack, 1<<20, nil), from) }
	for range 4 {
		keepAlive()
	}
	if _, err := c.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the DATA", func() bool { return r.count(stData, from) == 1 })
	keepAlive()
	time.Sleep(100 * time.Millisecond) // well before the 1 s retransmit timer
	if n := r.count(stData, from); n != 1 {
		t.Fatalf("%d DATA sent, want 1: idle keep-alives fast-retransmitted it", n)
	}
}
