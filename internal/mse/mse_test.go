package mse

import (
	"bytes"
	"crypto/rc4"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"io"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var skey = [20]byte{1, 2, 3, 4, 5}

// keys offers Accept a fixed set of info hashes.
func keys(k ...[20]byte) func() [][20]byte { return func() [][20]byte { return k } }

// tcpPair returns two ends of a loopback TCP connection: net.Pipe has no
// buffer, and both sides of the handshake write before they read.
func tcpPair(t *testing.T) (a, b net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	a, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b = <-accepted
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

// tap records what crosses the wire into the receiving end.
type tap struct {
	net.Conn
	mu  sync.Mutex
	got bytes.Buffer
}

func (t *tap) Read(p []byte) (int, error) {
	n, err := t.Conn.Read(p)
	t.mu.Lock()
	t.got.Write(p[:n])
	t.mu.Unlock()
	return n, err
}

func encrypted(c net.Conn) bool {
	e, ok := c.(*conn)
	return ok && e.enc != nil
}

// connect runs both sides and swaps a message each way over the result.
// The initiator writes first, as a dialler sends its BitTorrent handshake:
// that is what the receiver sniffs when no key exchange came.
func connect(t *testing.T, initiator func(net.Conn) (net.Conn, error), receiver Policy) (a, b net.Conn, wire *tap, errA, errB error) {
	t.Helper()
	rawA, rawB := tcpPair(t)
	wire = &tap{Conn: rawB}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if b, _, errB = Accept(wire, keys(skey), receiver); errB != nil {
			wire.Close() // the initiator sees EOF instead of waiting out its deadline
		}
	}()
	a, errA = initiator(rawA)
	if errA != nil {
		rawA.Close()
		<-done
		return
	}
	msg := []byte("\x13BitTorrent protocol, then piece data")
	go a.Write(msg)
	<-done
	if errB != nil {
		return
	}
	for _, dir := range [][2]net.Conn{{a, b}, {b, a}} {
		if dir[0] == b {
			go b.Write(msg)
		}
		got := make([]byte, len(msg))
		if _, err := io.ReadFull(dir[1], got); err != nil || !bytes.Equal(got, msg) {
			t.Fatalf("stream: got %q (err %v)", got, err)
		}
	}
	return
}

func TestPolicies(t *testing.T) {
	offer := func(provide uint32) func(net.Conn) (net.Conn, error) {
		return func(c net.Conn) (net.Conn, error) { return initiate(c, skey, provide) }
	}
	policy := func(p Policy) func(net.Conn) (net.Conn, error) {
		return func(c net.Conn) (net.Conn, error) { return Initiate(c, skey, p) }
	}
	for name, c := range map[string]struct {
		initiator func(net.Conn) (net.Conn, error)
		receiver  Policy
		rc4, fail bool
	}{
		"prefer/prefer":         {policy(Prefer), Prefer, true, false},
		"require/prefer":        {policy(Require), Prefer, true, false},
		"prefer/require":        {policy(Prefer), Require, true, false},
		"require/require":       {policy(Require), Require, true, false},
		"obfuscation only":      {offer(cryptoPlain), Prefer, false, false},
		"obfuscation, required": {offer(cryptoPlain), Require, false, true},
		"plain BT/prefer":       {policy(Disable), Prefer, false, false},
		"plain BT/require":      {policy(Disable), Require, false, true},
		"MSE/disable":           {policy(Prefer), Disable, false, true},
		"nothing offered":       {offer(0), Prefer, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			a, b, wire, errA, errB := connect(t, c.initiator, c.receiver)
			if c.fail {
				if errA == nil && errB == nil {
					t.Fatal("handshake succeeded")
				}
				return
			}
			if errA != nil || errB != nil {
				t.Fatalf("initiator: %v, receiver: %v", errA, errB)
			}
			if encrypted(a) != c.rc4 || encrypted(b) != c.rc4 {
				t.Fatalf("encrypted: initiator %v, receiver %v; want %v", encrypted(a), encrypted(b), c.rc4)
			}
			wire.mu.Lock()
			plain := bytes.Contains(wire.got.Bytes(), []byte("BitTorrent protocol"))
			wire.mu.Unlock()
			if plain == c.rc4 {
				t.Fatalf("handshake visible on the wire: %v, want %v", plain, !c.rc4)
			}
		})
	}
}

// The receiver here is written from the spec, step by step, so a mistake
// made the same way on both of our sides still fails.
func TestInitiatorFollowsTheSpec(t *testing.T) {
	rawA, rawB := tcpPair(t)
	type result struct {
		c   net.Conn
		err error
	}
	res := make(chan result, 1)
	go func() {
		c, err := Initiate(rawA, skey, Prefer)
		res <- result{c, err}
	}()
	rawB.SetDeadline(time.Now().Add(5 * time.Second))
	h := func(parts ...[]byte) []byte {
		s := sha1.New()
		for _, p := range parts {
			s.Write(p)
		}
		return s.Sum(nil)
	}
	pad96 := func(n *big.Int) []byte { return n.FillBytes(make([]byte, 96)) }

	ya := make([]byte, 96)
	if _, err := io.ReadFull(rawB, ya); err != nil {
		t.Fatal(err)
	}
	yb := big.NewInt(12345678901234567)
	ybBytes := pad96(new(big.Int).Exp(big.NewInt(2), yb, prime))
	rawB.Write(ybBytes) // no PadB
	s := pad96(new(big.Int).Exp(new(big.Int).SetBytes(ya), yb, prime))

	// Skip PadA up to HASH('req1', S).
	req1 := h([]byte("req1"), s)
	var window []byte
	for !bytes.HasSuffix(window, req1) {
		b := make([]byte, 1)
		if _, err := io.ReadFull(rawB, b); err != nil || len(window) > 512+20 {
			t.Fatalf("no req1 after %d bytes (err %v)", len(window), err)
		}
		window = append(window, b[0])
	}
	got := make([]byte, 20)
	io.ReadFull(rawB, got)
	want := h([]byte("req2"), skey[:])
	for i, x := range h([]byte("req3"), s) {
		want[i] ^= x
	}
	if !bytes.Equal(got, want) {
		t.Fatal("HASH('req2', SKEY) xor HASH('req3', S) is wrong")
	}
	cipher := func(name string) *rc4.Cipher {
		c, _ := rc4.NewCipher(h([]byte(name), s, skey[:]))
		discard := make([]byte, 1024)
		c.XORKeyStream(discard, discard)
		return c
	}
	decA, encB := cipher("keyA"), cipher("keyB")
	head := make([]byte, 8+4+2)
	io.ReadFull(rawB, head)
	decA.XORKeyStream(head, head)
	if !bytes.Equal(head[:8], make([]byte, 8)) || binary.BigEndian.Uint32(head[8:12]) != cryptoRC4|cryptoPlain {
		t.Fatalf("VC and crypto_provide: %x", head)
	}
	padC := make([]byte, binary.BigEndian.Uint16(head[12:14])+2)
	io.ReadFull(rawB, padC)
	decA.XORKeyStream(padC, padC)
	if ia := binary.BigEndian.Uint16(padC[len(padC)-2:]); ia != 0 {
		t.Fatalf("len(IA) %d", ia)
	}
	reply := make([]byte, 8+4+2)
	binary.BigEndian.PutUint32(reply[8:12], cryptoRC4)
	encB.XORKeyStream(reply, reply)
	rawB.Write(reply)

	r := <-res
	if r.err != nil || !encrypted(r.c) {
		t.Fatalf("initiator: encrypted %v, err %v", r.err == nil && encrypted(r.c), r.err)
	}
	go r.c.Write([]byte("payload"))
	buf := make([]byte, 7)
	io.ReadFull(rawB, buf)
	decA.XORKeyStream(buf, buf)
	if string(buf) != "payload" {
		t.Fatalf("stream decrypts to %q", buf)
	}
}

func TestAcceptRejects(t *testing.T) {
	other := [20]byte{9}
	a, b := tcpPair(t)
	go initiate(a, other, cryptoRC4)
	if _, _, err := Accept(b, keys(skey), Prefer); !errors.Is(err, ErrUnknownTorrent) {
		t.Fatalf("other torrent: %v, want %v", err, ErrUnknownTorrent)
	}
	for name, send := range map[string]func(c net.Conn){
		"garbage":    func(c net.Conn) { c.Write(bytes.Repeat([]byte{0xAB}, 96+600)) },
		"weak key 1": func(c net.Conn) { c.Write(append(make([]byte, 95), 1)) },
		"weak key P-1": func(c net.Conn) {
			c.Write(new(big.Int).Sub(prime, big.NewInt(1)).FillBytes(make([]byte, 96)))
		},
		"short": func(c net.Conn) { c.Write([]byte("\x13BitTorrent")); c.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			a, b := tcpPair(t)
			go send(a)
			start := time.Now()
			if c, _, err := Accept(b, keys(skey), Prefer); err == nil {
				t.Fatalf("accepted: encrypted %v", encrypted(c))
			}
			if time.Since(start) > 2*time.Second {
				t.Fatalf("rejection took %s: it should not wait for more input", time.Since(start))
			}
		})
	}
}

func TestParsePolicy(t *testing.T) {
	for in, want := range map[string]Policy{"prefer": Prefer, "require": Require, "disable": Disable} {
		if got, err := ParsePolicy(in); err != nil || got != want || got.String() != in {
			t.Errorf("%s: %v (err %v)", in, got, err)
		}
	}
	if _, err := ParsePolicy("always"); !errors.Is(err, errPolicy) {
		t.Errorf("bad policy: %v", err)
	}
}

// fuzzConn serves fixed input and swallows writes.
type fuzzConn struct {
	net.Conn // nil: only the methods below are used
	r        *bytes.Reader
}

func (f *fuzzConn) Read(p []byte) (int, error)  { return f.r.Read(p) }
func (f *fuzzConn) Write(p []byte) (int, error) { return len(p), nil }
func (f *fuzzConn) SetDeadline(time.Time) error { return nil }

// Accept reads untrusted input: it must not panic, and it may succeed
// only on a plain BitTorrent header, since a fuzzer cannot know the
// shared secret of our random key.
func FuzzAccept(f *testing.F) {
	f.Add([]byte("\x13BitTorrent protocol"))
	f.Add(append(make([]byte, 95), 1))
	f.Add(bytes.Repeat([]byte{0xAB}, 96+600))
	f.Fuzz(func(t *testing.T, in []byte) {
		c, _, err := Accept(&fuzzConn{r: bytes.NewReader(in)}, keys(skey), Prefer)
		if err == nil && !bytes.HasPrefix(in, btHeader) {
			t.Fatalf("accepted %x: encrypted %v", in, encrypted(c))
		}
	})
}

// writeCounter counts writes to the socket: each is a packet of its own,
// as Go turns off Nagle's algorithm.
type writeCounter struct {
	net.Conn
	writes atomic.Int32
}

func (w *writeCounter) Write(p []byte) (int, error) { w.writes.Add(1); return w.Conn.Write(p) }

// A peer message's header and payload go out in one write: a 5-byte
// packet before every message is a pattern traffic shapers spot.
func TestWriteBuffersIsOneWrite(t *testing.T) {
	var raw *writeCounter
	a, b, _, errA, errB := connect(t, func(c net.Conn) (net.Conn, error) {
		raw = &writeCounter{Conn: c}
		return Initiate(raw, skey, Require)
	}, Prefer)
	if errA != nil || errB != nil {
		t.Fatal(errA, errB)
	}
	raw.writes.Store(0)
	n, err := a.(interface {
		WriteBuffers(net.Buffers) (int64, error)
	}).WriteBuffers(net.Buffers{[]byte("head:"), []byte("payload")})
	if err != nil || n != 12 || raw.writes.Load() != 1 {
		t.Fatalf("wrote %d bytes in %d writes (err %v), want 12 in 1", n, raw.writes.Load(), err)
	}
	got := make([]byte, 12)
	if _, err := io.ReadFull(b, got); err != nil || string(got) != "head:payload" {
		t.Fatalf("peer read %q (err %v)", got, err)
	}
}

// Accept finds which of the offered torrents an encrypted peer wants.
func TestAcceptPicksMatchingHash(t *testing.T) {
	A, B, C := [20]byte{0xA}, [20]byte{0xB}, [20]byte{0xC}
	a, b := tcpPair(t)
	res := make(chan net.Conn, 1)
	go func() {
		c, err := Initiate(a, B, Prefer)
		if err != nil {
			t.Error(err)
		}
		res <- c
	}()
	got, ih, err := Accept(b, keys(A, B, C), Prefer)
	if err != nil || ih != B {
		t.Fatalf("Accept = %x, %v; want torrent B", ih, err)
	}
	ca := <-res
	go ca.Write([]byte("ping"))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(got, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("stream: %q, %v", buf, err)
	}
}

func TestAcceptUnknownHash(t *testing.T) {
	a, b := tcpPair(t)
	go Initiate(a, [20]byte{0xD}, Prefer)
	if _, _, err := Accept(b, keys([20]byte{0xA}, [20]byte{0xB}), Prefer); !errors.Is(err, ErrUnknownTorrent) {
		t.Fatalf("err %v, want ErrUnknownTorrent", err)
	}
}

// deadlineSpy records SetDeadline calls.
type deadlineSpy struct {
	net.Conn
	calls int
}

func (d *deadlineSpy) SetDeadline(t time.Time) error { d.calls++; return d.Conn.SetDeadline(t) }

// The caller owns the inbound deadline: one budget for the whole
// identification, never reset in here.
func TestAcceptSetsNoDeadline(t *testing.T) {
	a, b := tcpPair(t)
	go Initiate(a, skey, Prefer)
	spy := &deadlineSpy{Conn: b}
	if _, _, err := Accept(spy, keys(skey), Prefer); err != nil {
		t.Fatal(err)
	}
	if spy.calls != 0 {
		t.Fatalf("Accept set the deadline %d times", spy.calls)
	}
}
