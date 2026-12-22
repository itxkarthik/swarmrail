// Package mse implements Message Stream Encryption (MSE, also called
// Protocol Encryption): a Diffie-Hellman key exchange that hides the
// BitTorrent handshake, then RC4 over the whole stream, or over the
// handshake alone when both sides settle for that. It keeps ISPs from
// spotting and throttling BitTorrent. It is obfuscation, not security:
// RC4 is broken and the exchange authenticates no one.
package mse

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/rc4"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	mrand "math/rand/v2"
	"net"
	"slices"
	"sync"
	"time"
)

// Policy says which connections are encrypted.
type Policy int

const (
	// Prefer encrypts outgoing connections and takes incoming ones either
	// way. It is the zero value.
	Prefer Policy = iota
	// Require refuses connections that are not RC4 encrypted.
	Require
	// Disable never encrypts and refuses incoming key exchanges.
	Disable
)

var policyNames = [...]string{"prefer", "require", "disable"}

func (p Policy) String() string { return policyNames[p] }

var errPolicy = errors.New("encryption must be prefer, require or disable")

// ParsePolicy reads "prefer", "require" or "disable".
func ParsePolicy(s string) (Policy, error) {
	i := slices.Index(policyNames[:], s)
	if i < 0 {
		return 0, fmt.Errorf("%w, not %q", errPolicy, s)
	}
	return Policy(i), nil
}

const (
	cryptoPlain uint32 = 1 // only the handshake is encrypted
	cryptoRC4   uint32 = 2

	keyLen  = 96  // bytes of a public key and of the shared secret
	maxPad  = 512 // longest padding the spec allows
	timeout = 10 * time.Second
)

// prime is the spec's 768-bit Diffie-Hellman modulus; the generator is 2.
var prime, _ = new(big.Int).SetString("FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563", 16)

// btHeader starts every plain BitTorrent handshake.
var btHeader = []byte("\x13BitTorrent protocol")

var (
	errPlainRefused = errors.New("mse: plaintext connection refused by policy")
	errMSERefused   = errors.New("mse: encrypted connection refused by policy")
	errWeakKey      = errors.New("mse: weak public key")
	errNoSync       = errors.New("mse: handshake marker not found within the padding limit")
	// ErrUnknownTorrent: an encrypted peer asked for none of the
	// torrents offered.
	ErrUnknownTorrent = errors.New("mse: peer asked for a torrent we do not serve")
	errBadHandshake   = errors.New("mse: malformed handshake")
	errNoCommonCrypt  = errors.New("mse: no encryption method in common")
)

// Initiate runs the key exchange on an outgoing connection for the
// torrent with info hash skey, and returns the connection to send the
// BitTorrent handshake on. With Disable it returns c as it is.
func Initiate(c net.Conn, skey [20]byte, p Policy) (net.Conn, error) {
	switch p {
	case Disable:
		return c, nil
	case Require:
		return initiate(c, skey, cryptoRC4)
	}
	return initiate(c, skey, cryptoRC4|cryptoPlain)
}

func initiate(c net.Conn, skey [20]byte, provide uint32) (net.Conn, error) {
	if err := c.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	x, ya := keyPair()
	if _, err := c.Write(append(ya, pad()...)); err != nil {
		return nil, err
	}
	br := bufio.NewReader(c)
	yb := make([]byte, keyLen)
	if _, err := io.ReadFull(br, yb); err != nil {
		return nil, err
	}
	s, err := secret(yb, x)
	if err != nil {
		return nil, err
	}
	encA, decB := newCipher("keyA", s, skey), newCipher("keyB", s, skey)
	// HASH('req1', S), HASH('req2', SKEY) xor HASH('req3', S), then
	// ENCRYPT(VC, crypto_provide, len(PadC) = 0, len(IA) = 0).
	msg := append(hash("req1", s), xorHash(skey, s)...)
	tail := make([]byte, 8+4+2+2)
	binary.BigEndian.PutUint32(tail[8:12], provide)
	encA.XORKeyStream(tail, tail)
	if _, err := c.Write(append(msg, tail...)); err != nil {
		return nil, err
	}
	// The reply's ENCRYPT(VC) follows up to 512 bytes of PadB.
	vc := make([]byte, 8)
	decB.XORKeyStream(vc, vc)
	if err := skipTo(br, vc); err != nil {
		return nil, err
	}
	head := make([]byte, 4+2) // crypto_select, len(PadD)
	if _, err := io.ReadFull(br, head); err != nil {
		return nil, err
	}
	decB.XORKeyStream(head, head)
	sel, padD := binary.BigEndian.Uint32(head), int(binary.BigEndian.Uint16(head[4:]))
	if sel != cryptoRC4 && sel != cryptoPlain || sel&provide == 0 || padD > maxPad {
		return nil, fmt.Errorf("%w: crypto_select %d, len(PadD) %d", errBadHandshake, sel, padD)
	}
	padding := make([]byte, padD)
	if _, err := io.ReadFull(br, padding); err != nil {
		return nil, err
	}
	decB.XORKeyStream(padding, padding)
	if err := c.SetDeadline(time.Time{}); err != nil {
		return nil, err
	}
	return newConn(c, br, nil, sel, encA, decB), nil
}

// Accept answers an incoming connection for one of the torrents skeys
// returns (it is called once), and returns which one: the info hash an
// encrypted peer asked for, or the zero hash for a plain BitTorrent
// handshake, passed through when the policy allows; anything else must be
// a key exchange. It sets no deadline: the caller's covers the whole
// inbound handshake.
func Accept(c net.Conn, skeys func() [][20]byte, p Policy) (net.Conn, [20]byte, error) {
	var none [20]byte
	br := bufio.NewReader(c)
	first, err := br.Peek(len(btHeader))
	if err != nil {
		return nil, none, err
	}
	switch plain := bytes.Equal(first, btHeader); {
	case plain && p == Require:
		return nil, none, errPlainRefused
	case plain:
		return newConn(c, br, nil, cryptoPlain, nil, nil), none, nil
	case p == Disable:
		return nil, none, errMSERefused
	}
	return accept(c, br, skeys, p)
}

func accept(c net.Conn, br *bufio.Reader, skeys func() [][20]byte, p Policy) (net.Conn, [20]byte, error) {
	var skey [20]byte
	y, yb := keyPair()
	if _, err := c.Write(append(yb, pad()...)); err != nil {
		return nil, skey, err
	}
	ya := make([]byte, keyLen)
	if _, err := io.ReadFull(br, ya); err != nil {
		return nil, skey, err
	}
	s, err := secret(ya, y)
	if err != nil {
		return nil, skey, err
	}
	// HASH('req1', S) follows up to 512 bytes of PadA.
	if err := skipTo(br, hash("req1", s)); err != nil {
		return nil, skey, err
	}
	got := make([]byte, sha1.Size)
	if _, err := io.ReadFull(br, got); err != nil {
		return nil, skey, err
	}
	found := false
	for _, k := range skeys() {
		if bytes.Equal(got, xorHash(k, s)) {
			skey, found = k, true
			break
		}
	}
	if !found {
		return nil, skey, ErrUnknownTorrent
	}
	decA, encB := newCipher("keyA", s, skey), newCipher("keyB", s, skey)
	head := make([]byte, 8+4+2) // VC, crypto_provide, len(PadC)
	if _, err := io.ReadFull(br, head); err != nil {
		return nil, skey, err
	}
	decA.XORKeyStream(head, head)
	provide, padC := binary.BigEndian.Uint32(head[8:12]), int(binary.BigEndian.Uint16(head[12:14]))
	if !bytes.Equal(head[:8], make([]byte, 8)) || padC > maxPad {
		return nil, skey, fmt.Errorf("%w: VC %x, len(PadC) %d", errBadHandshake, head[:8], padC)
	}
	rest := make([]byte, padC+2) // PadC, len(IA)
	if _, err := io.ReadFull(br, rest); err != nil {
		return nil, skey, err
	}
	decA.XORKeyStream(rest, rest)
	ia := make([]byte, binary.BigEndian.Uint16(rest[padC:]))
	if _, err := io.ReadFull(br, ia); err != nil {
		return nil, skey, err
	}
	decA.XORKeyStream(ia, ia)
	sel := choose(provide, p)
	if sel == 0 {
		return nil, skey, fmt.Errorf("%w: crypto_provide %d", errNoCommonCrypt, provide)
	}
	reply := make([]byte, 8+4+2) // VC, crypto_select, len(PadD) = 0
	binary.BigEndian.PutUint32(reply[8:12], sel)
	encB.XORKeyStream(reply, reply)
	if _, err := c.Write(reply); err != nil {
		return nil, skey, err
	}
	return newConn(c, br, ia, sel, encB, decA), skey, nil
}

// choose picks RC4 when offered, else header obfuscation if the policy
// allows it; 0 when neither.
func choose(provide uint32, p Policy) uint32 {
	switch {
	case provide&cryptoRC4 != 0:
		return cryptoRC4
	case provide&cryptoPlain != 0 && p != Require:
		return cryptoPlain
	}
	return 0
}

// keyPair returns a 160-bit private key and its public key, 2^x mod P.
func keyPair() (*big.Int, []byte) {
	b := make([]byte, 20)
	rand.Read(b)
	x := new(big.Int).SetBytes(b)
	return x, new(big.Int).Exp(big.NewInt(2), x, prime).FillBytes(make([]byte, keyLen))
}

// secret is the shared secret from the peer's public key. Keys of 0, 1
// and P-1 and above would give a secret an onlooker can guess.
func secret(peer []byte, x *big.Int) ([]byte, error) {
	y := new(big.Int).SetBytes(peer)
	if y.Cmp(big.NewInt(1)) <= 0 || y.Cmp(new(big.Int).Sub(prime, big.NewInt(1))) >= 0 {
		return nil, errWeakKey
	}
	return new(big.Int).Exp(y, x, prime).FillBytes(make([]byte, keyLen)), nil
}

// pad is 0 to 512 random bytes, so the handshake has no fixed length.
func pad() []byte {
	b := make([]byte, mrand.IntN(maxPad+1))
	rand.Read(b)
	return b
}

func hash(name string, parts ...[]byte) []byte {
	h := sha1.New()
	h.Write([]byte(name))
	for _, p := range parts {
		h.Write(p)
	}
	return h.Sum(nil)
}

// xorHash is HASH('req2', SKEY) xor HASH('req3', S): it names the torrent
// without revealing its info hash to an onlooker.
func xorHash(skey [20]byte, s []byte) []byte {
	out, h3 := hash("req2", skey[:]), hash("req3", s)
	for i := range out {
		out[i] ^= h3[i]
	}
	return out
}

// newCipher is RC4 keyed with HASH(name, S, SKEY), its first 1024 bytes of
// keystream discarded as the spec requires.
func newCipher(name string, s []byte, skey [20]byte) *rc4.Cipher {
	c, _ := rc4.NewCipher(hash(name, s, skey[:])) // a 20-byte key is always valid
	discard := make([]byte, 1024)
	c.XORKeyStream(discard, discard)
	return c
}

// skipTo reads past padding of at most maxPad bytes up to and including
// marker.
func skipTo(r *bufio.Reader, marker []byte) error {
	window := make([]byte, 0, maxPad+len(marker))
	for len(window) < cap(window) {
		b, err := r.ReadByte()
		if err != nil {
			return err
		}
		window = append(window, b)
		if bytes.HasSuffix(window, marker) {
			return nil
		}
	}
	return errNoSync
}

// conn is the stream after the handshake: the initial payload first, then
// what the handshake's reader had buffered, then the socket; RC4 both ways
// unless only the handshake was encrypted.
type conn struct {
	net.Conn
	r   io.Reader
	wmu sync.Mutex
	enc *rc4.Cipher // nil: the stream is plain
	buf []byte      // encrypted copy of the last write; guarded by wmu
}

func newConn(raw net.Conn, br *bufio.Reader, ia []byte, method uint32, enc, dec *rc4.Cipher) net.Conn {
	buffered, _ := br.Peek(br.Buffered())
	stream := io.MultiReader(bytes.NewReader(bytes.Clone(buffered)), raw)
	if method != cryptoRC4 {
		enc = nil
	} else {
		stream = &rc4Reader{stream, dec}
	}
	if len(ia) > 0 {
		stream = io.MultiReader(bytes.NewReader(ia), stream) // decrypted already
	}
	return &conn{Conn: raw, r: stream, enc: enc}
}

// Read is not safe for concurrent use, like the peer's single reader.
func (c *conn) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c *conn) Write(p []byte) (int, error) {
	n, err := c.WriteBuffers(net.Buffers{p})
	return int(n), err
}

// WriteBuffers sends bufs in one write, as writev does on a plain socket:
// a peer message's header would otherwise leave as a packet of its own.
func (c *conn) WriteBuffers(bufs net.Buffers) (int64, error) {
	if c.enc == nil {
		return bufs.WriteTo(c.Conn)
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.buf = c.buf[:0]
	for _, b := range bufs {
		n := len(c.buf)
		c.buf = slices.Grow(c.buf, len(b))[:n+len(b)]
		c.enc.XORKeyStream(c.buf[n:], b) // never in place: b is the caller's
	}
	n, err := c.Conn.Write(c.buf)
	return int64(n), err
}

type rc4Reader struct {
	r io.Reader
	c *rc4.Cipher
}

func (d *rc4Reader) Read(p []byte) (int, error) {
	n, err := d.r.Read(p)
	d.c.XORKeyStream(p[:n], p[:n])
	return n, err
}
