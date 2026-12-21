package peer

import (
	"context"
	"errors"
	"fmt"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"sync/atomic"
	"time"

	"github.com/itxkarthik/swarmrail/internal/torrent"
)

const peerIDPrefix = "-SR0001-"

// ErrSelfConnection means the remote peer sent our own peer ID.
var ErrSelfConnection = errors.New("connected to ourselves")

// GeneratePeerID creates a 20-byte BitTorrent peer ID with SwarmRail's client prefix.
// PeerID identifies a client in the swarm (BEP 20).
type PeerID [20]byte

func GeneratePeerID() PeerID {
	var id PeerID
	copy(id[:], peerIDPrefix) // 8 bytes: "-SR0001-"

	// Fill the remaining 12 bytes with random printable characters. IntN
	// has no modulo bias, unlike byte%36.
	const chars = "abcdefghijklmnopqrstuvwxyz0123456789"
	for i := 8; i < len(id); i++ {
		id[i] = chars[rand.IntN(len(chars))]
	}
	return id
}

// countSetBits returns the number of true values in a bool slice.
func countSetBits(bits []bool) int {
	n := 0
	for _, b := range bits {
		if b {
			n++
		}
	}
	return n
}

// errKeyExchange marks a dial that failed in the MSE key exchange.
var errKeyExchange = errors.New("key exchange failed")

// DialFunc opens a connection to a peer over one transport.
type DialFunc func(ctx context.Context, ap netip.AddrPort) (net.Conn, error)

// DialTCP is the TCP DialFunc.
func DialTCP(ctx context.Context, ap netip.AddrPort) (net.Conn, error) {
	d := net.Dialer{Timeout: 10 * time.Second}
	return d.DialContext(ctx, "tcp", ap.String())
}

// Transports are the ways to reach peers. The zero value dials TCP. With
// both set, uTP goes first and TCP follows utpHead later if uTP has not
// connected by then, or at once when uTP fails; UTP alone dials only uTP.
type Transports struct{ TCP, UTP DialFunc }

// utpHead is uTP's head start over TCP.
const utpHead = time.Second

// dialDeadline bounds a whole dial, both transports and their handshakes;
// tests shorten it.
var dialDeadline = 20 * time.Second

// DialHandshake connects to one peer over tr and performs the handshake,
// after an MSE key exchange as enc says. With mse.Prefer a peer that
// hangs up on the key exchange, as one that knows no MSE does, is dialled
// again in plain over the same transport. A peer that answers with our
// own ID fails with ErrSelfConnection, and one serving another torrent
// with ErrInvalidHandshake; neither is tried over the other transport.
// When both fail it returns TCP's error. Errors name the failed stage. It
// cancels promptly with ctx.
func DialHandshake(ctx context.Context, infoHash torrent.InfoHash, ap netip.AddrPort, localPeerID PeerID, enc mse.Policy, tr Transports) (net.Conn, PeerID, Reserved, error) {
	ctx, cancel := context.WithTimeout(ctx, dialDeadline)
	defer cancel()
	attempt := func(ctx context.Context, dial DialFunc) dialResult {
		conn, id, r, err := dialHandshake(ctx, dial, infoHash, ap, localPeerID, enc)
		if retryPlain(ctx, enc, err) {
			conn, id, r, err = dialHandshake(ctx, dial, infoHash, ap, localPeerID, mse.Disable)
		}
		return dialResult{conn, id, r, err}
	}
	switch {
	case tr.UTP == nil && tr.TCP == nil:
		return attempt(ctx, DialTCP).values()
	case tr.UTP == nil:
		return attempt(ctx, tr.TCP).values()
	case tr.TCP == nil:
		return attempt(ctx, tr.UTP).values()
	}
	return race(ctx, tr, attempt)
}

type dialResult struct {
	conn net.Conn
	id   PeerID
	r    Reserved
	err  error
}

func (d dialResult) values() (net.Conn, PeerID, Reserved, error) { return d.conn, d.id, d.r, d.err }

// race runs attempt over uTP, then TCP: the first success, or failure not
// worth the other transport, ends it; the loser is cancelled and its
// connection, if it gets one, closed.
func race(ctx context.Context, tr Transports, attempt func(context.Context, DialFunc) dialResult) (net.Conn, PeerID, Reserved, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		dialResult
		tcp bool
	}
	results := make(chan result, 2)
	start := func(dial DialFunc, tcp bool) { go func() { results <- result{attempt(ctx, dial), tcp} }() }
	var connected atomic.Bool // uTP is up: TCP waits for its handshake to fail
	start(func(ctx context.Context, ap netip.AddrPort) (net.Conn, error) {
		c, err := tr.UTP(ctx, ap)
		if err == nil {
			connected.Store(true)
		}
		return c, err
	}, false)
	running, tcpStarted := 1, false
	startTCP := func() {
		if !tcpStarted {
			tcpStarted = true
			running++
			start(tr.TCP, true)
		}
	}
	head := time.NewTimer(utpHead)
	defer head.Stop()
	var tcpErr error
	for running > 0 {
		select {
		case <-head.C:
			if !connected.Load() {
				startTCP()
			}
		case res := <-results:
			running--
			if res.err == nil || !retryable(res.err) {
				if running > 0 {
					go func() {
						if res := <-results; res.conn != nil {
							res.conn.Close()
						}
					}()
				}
				return res.values()
			}
			if res.tcp {
				tcpErr = res.err
			} else {
				startTCP() // uTP failed first: TCP at once
			}
		}
	}
	return nil, PeerID{}, Reserved{}, tcpErr // uTP's failure always starts TCP
}

// retryable reports whether a failure over one transport is worth trying
// over the other: not when the peer is ourselves or serves another
// torrent, which the other transport would only repeat.
func retryable(err error) bool {
	return !errors.Is(err, ErrSelfConnection) && !errors.Is(err, ErrInvalidHandshake)
}

// retryPlain reports whether a dial that failed with err is worth one more
// try without encryption: the peer hung up on the key exchange, as one
// that knows no MSE does. A peer silent until the deadline would be as
// silent in plain.
func retryPlain(ctx context.Context, enc mse.Policy, err error) bool {
	return enc == mse.Prefer && errors.Is(err, errKeyExchange) &&
		!errors.Is(err, os.ErrDeadlineExceeded) && ctx.Err() == nil
}

func dialHandshake(ctx context.Context, dial DialFunc, infoHash torrent.InfoHash, ap netip.AddrPort, localPeerID PeerID, enc mse.Policy) (net.Conn, PeerID, Reserved, error) {
	raw, err := dial(ctx, ap)
	if err != nil {
		return nil, PeerID{}, Reserved{}, fmt.Errorf("dial: %w", err)
	}
	stopCancel := context.AfterFunc(ctx, func() { raw.Close() })
	conn, err := mse.Initiate(raw, infoHash, enc)
	if err != nil {
		stopCancel()
		raw.Close()
		return nil, PeerID{}, Reserved{}, fmt.Errorf("encryption: %w: %w", errKeyExchange, err)
	}
	remoteID, reserved, err := Handshake(conn, infoHash, localPeerID)
	cancelStopped := stopCancel()
	if err != nil {
		conn.Close()
		return nil, PeerID{}, Reserved{}, fmt.Errorf("handshake: %w", err)
	}
	if !cancelStopped && ctx.Err() != nil {
		conn.Close()
		return nil, PeerID{}, Reserved{}, fmt.Errorf("handshake: %w", ctx.Err())
	}
	if remoteID == localPeerID {
		conn.Close()
		return nil, PeerID{}, Reserved{}, fmt.Errorf("handshake: %w", ErrSelfConnection)
	}
	return conn, remoteID, reserved, nil
}

// Dial connects to one peer, performs the handshake and launches the
// connection with opts. See DialHandshake for errors and cancellation.
func Dial(ctx context.Context, tf *torrent.TorrentFile, ap netip.AddrPort, localPeerID PeerID, opts Options) (*PeerConnection, error) {
	conn, remoteID, reserved, err := DialHandshake(ctx, tf.InfoHash, ap, localPeerID, opts.Encryption, opts.Transports)
	if err != nil {
		return nil, err
	}

	// Configure before starting so the remote's bitfield cannot race with
	// initialisation.
	pc := NewPeerConnection(conn, remoteID)
	pc.SetExtensions(reserved)
	pc.ConfigureTorrent(len(tf.PieceHashes), tf.PieceLength, tf.Length)
	pc.SetBitfield(make([]bool, len(tf.PieceHashes)))
	// No wait for the remote's bitfield: a peer with no pieces may never
	// send one (BEP 3), and the manager reads state after attaching.
	pc.Launch(opts)
	return pc, nil
}
