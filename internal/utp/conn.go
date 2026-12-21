package utp

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"
)

const (
	maxPayload  = maxSend - headerLen
	ackDelay    = 50 * time.Millisecond
	initialRTO  = time.Second
	maxRTO      = time.Minute
	synTries    = 3 // SYNs at 0, 1 and 3 s; the third timeout, at 7 s, gives up
	maxTimeouts = 6
	// maxAhead is how far past the next expected packet we buffer: our
	// SACK then fits in 128 bytes.
	maxAhead = 1024
	// lingerTime is how long a closed conn whose FIN was acked waits for
	// the peer's FIN before it is dropped.
	lingerTime = 5 * time.Second
)

// minRTO is the shortest retransmit timeout; tests shorten it.
var minRTO = 500 * time.Millisecond

var (
	errTimeout = fmt.Errorf("utp: peer stopped answering: %w", os.ErrDeadlineExceeded)
	errIdle    = fmt.Errorf("utp: nothing heard from the peer: %w", os.ErrDeadlineExceeded)
)

type connState uint8

const (
	synSent   connState = iota // we dialed and wait for the answer
	synRecv                    // they dialed; nothing heard since their SYN
	connected                  // both sides have heard each other
)

// outPacket is a DATA, FIN or SYN sent and not yet acked.
type outPacket struct {
	typ     uint8
	seq     uint16
	payload []byte
	sent    time.Time
	tx      int  // times sent
	sacked  bool // the peer has it, out of order
	lost    bool // a timeout gave it up for lost; flush sends it again
	fast    bool // resent once on duplicate or selective acks
}

// conn is one uTP connection, a net.Conn. Everything below mu is guarded
// by it.
type conn struct {
	s              *Socket
	remote         netip.AddrPort
	recvID, sendID uint16

	mu       sync.Mutex
	changed  chan struct{} // closed and replaced on each change a blocked call waits for
	timer    *time.Timer
	wbuf     []byte
	state    connState
	err      error // why the conn ended; nil while it lives
	closed   bool  // Close was called
	detached bool  // the Socket no longer routes packets to it
	rdl, wdl time.Time

	// sending
	seqNr             uint16 // the next sequence number to use
	outq              []*outPacket
	inflight          int // payload bytes in outq still in flight: not sacked or lost
	queued            int // payload bytes in outq, for the send buffer cap
	resent            int // retransmissions, for tests
	pending           bytes.Buffer
	finSent, finAcked bool
	rto, rtt, rttVar  time.Duration
	rtoAt             time.Time
	timeouts          int // in a row
	cc                *ledbat
	delayRef          uint32        // the first one-way delay reported; later ones count from it
	delay             time.Duration // the latest, from delayRef
	lastSent          time.Time
	dupAcks           int
	peerWnd           int // bytes the peer can take
	lingerAt          time.Time

	// receiving
	ackNr    uint16 // the last sequence number received in order
	rbuf     bytes.Buffer
	ahead    map[uint16]packet // arrived early, by sequence number
	aheadLen int               // payload bytes in ahead
	lastWnd  int               // the window we last advertised
	unacked  int               // DATA received since our last ack
	ackAt    time.Time         // when a delayed ack is due
	reply    uint32            // our receive time less the sender's timestamp, µs: the tsDiff we send
	eof      bool              // the peer's FIN arrived in order
	lastRecv time.Time
}

func newConn(s *Socket, remote netip.AddrPort, recvID, sendID uint16, now time.Time) *conn {
	return &conn{
		s: s, remote: remote, recvID: recvID, sendID: sendID,
		changed: make(chan struct{}), rto: initialRTO, cc: newLedbat(),
		lastRecv: now, lastSent: now,
	}
}

func (c *conn) broadcast() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// send writes one packet with our current ack and window.
func (c *conn) send(typ uint8, seq uint16, payload []byte, now time.Time) {
	id := c.sendID
	if typ == stSyn {
		id = c.recvID
	}
	c.lastWnd = c.recvWindow()
	p := packet{
		h: header{
			typ: typ, connID: id, tsMicro: uint32(now.UnixMicro()), tsDiff: c.reply,
			wnd: uint32(c.lastWnd), seq: seq, ack: c.ackNr,
		},
		payload: payload,
	}
	if typ == stState && len(c.ahead) > 0 {
		p.sack = c.sackBits()
	}
	c.wbuf = p.append(c.wbuf[:0])
	_ = c.s.w.WriteTo(c.wbuf, c.remote)
	c.lastSent, c.unacked, c.ackAt = now, 0, time.Time{} // every packet carries our ack
}

func (c *conn) recvWindow() int { return max(maxRecvBuf-c.rbuf.Len()-c.aheadLen, 0) }

// sackBits marks the packets we hold past ackNr+1: bit i stands for
// ackNr+2+i, least significant bit first (BEP 29).
func (c *conn) sackBits() []byte {
	n := 0
	for seq := range c.ahead {
		n = max(n, int(seq-c.ackNr-2)+1)
	}
	b := make([]byte, (n+31)/32*4)
	for seq := range c.ahead {
		i := seq - c.ackNr - 2
		b[i/8] |= 1 << (i % 8)
	}
	return b
}

// sendState acks what we have; a STATE takes no sequence number.
func (c *conn) sendState(now time.Time) { c.send(stState, c.seqNr, nil, now) }

// sendNew sends a packet that takes the next sequence number and must be
// acked.
func (c *conn) sendNew(typ uint8, payload []byte, now time.Time) {
	op := &outPacket{typ: typ, seq: c.seqNr, payload: payload}
	c.seqNr++
	if len(c.outq) == 0 {
		c.rtoAt = now.Add(c.rto)
	}
	c.outq = append(c.outq, op)
	c.inflight += len(payload)
	c.queued += len(payload)
	c.transmit(op, now)
}

func (c *conn) transmit(op *outPacket, now time.Time) {
	op.sent = now
	op.tx++
	if op.tx > 1 {
		c.resent++
	}
	c.send(op.typ, op.seq, op.payload, now)
}

// peerWindow is an advertised window as an int that fits 32 bits; more than
// our send buffer never matters.
func peerWindow(w uint32) int { return int(min(w, maxSendBuf)) }

func (c *conn) window() int { return min(c.cc.window(), c.peerWnd) }

// flush sends what Write queued as far as the window allows, then our FIN
// once Close was called and everything before it is out.
func (c *conn) flush(now time.Time) {
	if c.state == synSent || c.err != nil {
		return
	}
	// One packet may always go: into a shut window, it is the probe.
	fits := func(n int) bool { return c.inflight == 0 || c.inflight+n <= c.window() }
	for _, op := range c.outq {
		if !op.lost {
			continue
		}
		if !fits(len(op.payload)) {
			return
		}
		op.lost = false
		c.inflight += len(op.payload)
		c.transmit(op, now)
	}
	for c.pending.Len() > 0 {
		size := min(c.pending.Len(), maxPayload)
		if !fits(size) {
			return
		}
		c.sendNew(stData, bytes.Clone(c.pending.Next(size)), now)
	}
	if c.closed && !c.finSent {
		c.finSent = true
		c.sendNew(stFin, nil, now)
	}
}

// handle takes one packet from the peer.
func (c *conn) handle(p packet, now time.Time) {
	if c.detached {
		return
	}
	c.lastRecv = now
	c.reply = uint32(now.UnixMicro()) - p.h.tsMicro
	if p.h.typ == stReset {
		c.fail(ErrReset)
		return
	}
	switch c.state {
	case synSent:
		if p.h.typ != stState || p.h.ack != c.outq[0].seq {
			return
		}
		c.state, c.ackNr = connected, p.h.seq-1 // a STATE carries the next seq, unused
		c.broadcast()
	case synRecv:
		c.peerWnd = peerWindow(p.h.wnd) // from their SYN, then from every packet
		if p.h.typ == stSyn {
			c.sendState(now)
			return
		}
		c.state = connected
		c.s.opened()
	}
	if p.h.typ == stSyn {
		return
	}
	c.timeouts = 0  // they answer: a shut window, not a dead peer
	c.onAck(p, now) // before the window changes: it tells a duplicate ACK
	c.peerWnd = peerWindow(p.h.wnd)
	if p.h.typ == stData || p.h.typ == stFin {
		c.receive(p, now)
	}
	c.flush(now)
	c.maybeFinish(now)
	c.arm(now)
}

// onAck drops what the peer has acked, marks what it acked selectively,
// and resends early what that shows lost.
func (c *conn) onAck(p packet, now time.Time) {
	ack := p.h.ack
	if len(c.outq) == 0 || !seqLess(ack, c.seqNr) {
		return
	}
	n, acked := 0, 0
	for ; n < len(c.outq) && !seqLess(ack, c.outq[n].seq); n++ {
		op := c.outq[n]
		if op.tx == 1 {
			c.sampleRTT(now.Sub(op.sent))
		}
		if !op.sacked {
			acked += len(op.payload)
		}
		if !op.sacked && !op.lost {
			c.inflight -= len(op.payload)
		}
		c.queued -= len(op.payload)
		if op.typ == stFin {
			c.finAcked = true
		}
	}
	if n > 0 {
		clear(c.outq[:n])
		c.outq = c.outq[n:]
		c.dupAcks = 0
		c.rtoAt = now.Add(c.rto)
		c.broadcast()
	} else if w := peerWindow(p.h.wnd); p.h.typ == stState && w <= c.peerWnd && w >= maxPayload {
		// A grown window makes it a window update; a shrunk one is the
		// receiver holding out-of-order packets, as after a loss; a shut
		// one answers our probe, no sign of loss.
		c.dupAcks++
	}
	acked += c.onSack(ack, p.sack, now)
	if acked > 0 {
		if p.h.tsDiff != 0 { // 0: the peer has no sample yet
			if c.delayRef == 0 {
				c.delayRef = p.h.tsDiff
			}
			c.delay = time.Duration(int32(p.h.tsDiff-c.delayRef)) * time.Microsecond
		}
		c.cc.onAck(acked, c.delay, now)
	}
	if c.dupAcks >= 3 && len(c.outq) > 0 {
		c.fastResend(c.outq[0], now)
	}
}

// onSack marks the packets the peer holds out of order, then resends each
// packet that at least three later ones have overtaken. It returns the
// payload bytes newly marked.
func (c *conn) onSack(ack uint16, sack []byte, now time.Time) (marked int) {
	for _, op := range c.outq {
		i := int(op.seq - ack - 2)
		if op.sacked || i >= len(sack)*8 || sack[i/8]&(1<<(i%8)) == 0 {
			continue
		}
		op.sacked = true
		marked += len(op.payload)
		if op.lost {
			op.lost = false
		} else {
			c.inflight -= len(op.payload)
		}
	}
	later := 0
	for i := len(c.outq) - 1; i >= 0; i-- {
		switch op := c.outq[i]; {
		case op.sacked:
			later++
		case later >= 3:
			c.fastResend(op, now)
		}
	}
	return marked
}

func (c *conn) fastResend(op *outPacket, now time.Time) {
	if op.fast || op.sacked {
		return
	}
	op.fast = true
	c.cc.onLoss(now)
	if op.lost {
		op.lost = false
		c.inflight += len(op.payload)
	}
	c.transmit(op, now)
}

// sampleRTT updates the round-trip estimate and the timeout (BEP 29).
func (c *conn) sampleRTT(sample time.Duration) {
	if c.rtt == 0 {
		c.rtt, c.rttVar = sample, sample/2
	} else {
		delta := c.rtt - sample
		c.rttVar += (max(delta, -delta) - c.rttVar) / 4
		c.rtt += (sample - c.rtt) / 8
	}
	c.rto = max(c.rtt+4*c.rttVar, minRTO)
	c.cc.rtt = c.rtt
}

// receive takes a DATA or FIN: in order it is delivered, with whatever
// it lets follow from ahead; early, it waits in ahead.
func (c *conn) receive(p packet, now time.Time) {
	atOnce := true // out of order, a duplicate, or no room: say so now
	switch d := p.h.seq - c.ackNr - 1; {
	case c.eof:
	case d == 0:
		// ahead is SACKed, never sent again, so it is delivered even past
		// maxRecvBuf: ahead's own cap bounds the overshoot.
		if c.rbuf.Len()+len(p.payload) > maxRecvBuf {
			break // no room: the peer sends it again
		}
		atOnce = len(c.ahead) > 0 // it may fill a hole
		c.deliver(p)
		for !c.eof {
			next, ok := c.ahead[c.ackNr+1]
			if !ok {
				break
			}
			delete(c.ahead, c.ackNr+1)
			c.aheadLen -= len(next.payload)
			c.deliver(next)
		}
		if c.eof {
			clear(c.ahead)
			c.aheadLen = 0
			atOnce = true
		}
		c.broadcast()
	case d < maxAhead:
		if _, dup := c.ahead[p.h.seq]; dup || c.rbuf.Len()+c.aheadLen+len(p.payload) > maxRecvBuf {
			break
		}
		if c.ahead == nil {
			c.ahead = map[uint16]packet{}
		}
		p.payload = bytes.Clone(p.payload) // Handle's buffer is reused
		c.ahead[p.h.seq] = packet{h: p.h, payload: p.payload}
		c.aheadLen += len(p.payload)
	}
	// Ack every second packet, or ackDelay after one.
	if c.unacked++; atOnce || c.unacked >= 2 {
		c.sendState(now)
	} else if c.ackAt.IsZero() {
		c.ackAt = now.Add(ackDelay)
	}
}

func (c *conn) deliver(p packet) {
	if !c.closed {
		c.rbuf.Write(p.payload)
	}
	c.ackNr = p.h.seq
	c.eof = p.h.typ == stFin
}

// maybeFinish drops a closed conn once its FIN is acked and the peer's
// FIN is in, or lingerTime later.
func (c *conn) maybeFinish(now time.Time) {
	switch {
	case !c.closed || !c.finAcked:
	case c.eof:
		c.detach()
	case c.lingerAt.IsZero():
		c.lingerAt = now.Add(lingerTime)
	}
}

// fail ends the conn with err. Data not yet read goes too, unless the
// peer's FIN came first.
func (c *conn) fail(err error) {
	if c.err != nil {
		return
	}
	c.err = err
	if !c.eof {
		c.rbuf.Reset()
	}
	c.ahead, c.aheadLen = nil, 0
	c.pending.Reset()
	c.outq, c.inflight, c.queued = nil, 0, 0
	c.broadcast()
	c.detach()
}

// reset tells the peer we are gone, then fails with err.
func (c *conn) reset(err error) {
	if !c.detached {
		c.send(stReset, c.seqNr, nil, time.Now())
	}
	c.fail(err)
}

func (c *conn) detach() {
	if c.detached {
		return
	}
	c.detached = true
	if c.timer != nil {
		c.timer.Stop()
	}
	c.s.forget(c, c.state == synRecv)
}

// arm sets the timer for the earliest thing due.
func (c *conn) arm(now time.Time) {
	if c.detached {
		return
	}
	var next time.Time
	due := func(t time.Time) {
		if !t.IsZero() && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	if len(c.outq) > 0 {
		due(c.rtoAt)
	}
	due(c.lingerAt)
	due(c.ackAt)
	if c.state == synRecv {
		due(c.lastRecv.Add(halfOpenTimeout))
	}
	if c.state != synSent && !c.closed {
		due(c.lastSent.Add(keepAlive))
	}
	switch {
	case next.IsZero():
		if c.timer != nil {
			c.timer.Stop()
		}
	case c.timer == nil:
		c.timer = time.AfterFunc(next.Sub(now), c.onTimer)
	default:
		c.timer.Reset(next.Sub(now))
	}
}

func (c *conn) onTimer() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.detached {
		return
	}
	now := time.Now()
	if c.state == synRecv && now.Sub(c.lastRecv) >= halfOpenTimeout {
		c.fail(errIdle)
		return
	}
	if len(c.outq) > 0 && !now.Before(c.rtoAt) {
		c.onTimeout(now)
	}
	if !c.ackAt.IsZero() && !now.Before(c.ackAt) ||
		c.state != synSent && !c.closed && now.Sub(c.lastSent) >= keepAlive {
		c.sendState(now)
	}
	if !c.lingerAt.IsZero() && !now.Before(c.lingerAt) {
		c.detach()
	}
	c.arm(now)
}

// onTimeout resends the oldest unacked packet, backing off.
func (c *conn) onTimeout(now time.Time) {
	c.timeouts++
	switch {
	case c.state == synSent && c.timeouts == synTries:
		c.fail(ErrRefused)
		return
	case c.timeouts == maxTimeouts:
		c.fail(errTimeout)
		return
	}
	c.rto = min(c.rto*2, maxRTO)
	c.rtoAt = now.Add(c.rto)
	if c.state == synSent {
		c.transmit(c.outq[0], now)
		return
	}
	// Everything unacked counts as lost, sacked too in case the peer
	// dropped it (as TCP clears its SACK board): sent again as the window
	// allows.
	for _, op := range c.outq {
		op.lost, op.sacked, op.fast = true, false, false
	}
	c.inflight = 0
	if c.peerWnd >= maxPayload { // a probe into a shut window is no sign of congestion
		c.cc.onTimeout()
	}
	c.flush(now)
}

// wait releases mu until the conn changes or deadline passes.
func (c *conn) wait(deadline time.Time) error {
	ch := c.changed
	var expired <-chan time.Time
	if !deadline.IsZero() {
		d := time.Until(deadline)
		if d <= 0 {
			return os.ErrDeadlineExceeded
		}
		t := time.NewTimer(d)
		defer t.Stop()
		expired = t.C
	}
	c.mu.Unlock()
	defer c.mu.Lock()
	select {
	case <-ch:
		return nil
	case <-expired:
		return os.ErrDeadlineExceeded
	}
}

func (c *conn) Read(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		switch {
		case c.closed:
			return 0, net.ErrClosed
		case c.rbuf.Len() > 0:
			n, _ := c.rbuf.Read(b)
			// under maxRecv: a peer with MTU discovery may not fit a packet
			if c.lastWnd < maxRecv && c.recvWindow() >= maxRecvBuf/4 && c.err == nil && !c.detached {
				c.sendState(time.Now()) // they wait on our shut window: open it
			}
			return n, nil
		case c.eof:
			return 0, io.EOF
		case c.err != nil:
			return 0, c.err
		case len(b) == 0:
			return 0, nil
		}
		if err := c.wait(c.rdl); err != nil {
			return 0, err
		}
	}
}

func (c *conn) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for {
		switch {
		case c.closed:
			return n, net.ErrClosed
		case c.err != nil:
			return n, c.err
		case n == len(b):
			return n, nil
		}
		if room := maxSendBuf - c.pending.Len() - c.queued; room > 0 {
			k := min(room, len(b)-n)
			c.pending.Write(b[n : n+k])
			n += k
			c.flush(time.Now())
			c.arm(time.Now())
			continue
		}
		if err := c.wait(c.wdl); err != nil {
			return n, err
		}
	}
}

// Close sends what Write queued, then a FIN; Read and Write then fail.
func (c *conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return net.ErrClosed
	}
	c.closed = true
	c.rbuf.Reset()
	c.broadcast()
	if c.err == nil {
		now := time.Now()
		c.flush(now)
		c.maybeFinish(now)
		c.arm(now)
	}
	return nil
}

func (c *conn) LocalAddr() net.Addr  { return &net.UDPAddr{Port: int(c.s.port)} }
func (c *conn) RemoteAddr() net.Addr { return net.UDPAddrFromAddrPort(c.remote) }

func (c *conn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rdl, c.wdl = t, t
	c.broadcast()
	return nil
}

func (c *conn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rdl = t
	c.broadcast()
	return nil
}

func (c *conn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wdl = t
	c.broadcast()
	return nil
}

// halfOpenTimeout ends a conn that got only a SYN: short, so spoofed SYNs
// cannot hold the half-open slots, yet past a real initiator's SYN retries
// (7 s). A connected conn times out only on unacked data, as in libutp:
// libtorrent sends nothing on an idle conn. keepAlive is how long we stay
// silent before a STATE. Tests shorten both.
var halfOpenTimeout, keepAlive = 10 * time.Second, 29 * time.Second
