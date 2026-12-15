package peer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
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

// DialHandshake connects to one peer and performs the handshake. A peer
// that answers with our own ID fails with ErrSelfConnection. Errors name the
// failed stage. It cancels promptly with ctx.
func DialHandshake(ctx context.Context, infoHash torrent.InfoHash, ap netip.AddrPort, localPeerID PeerID) (net.Conn, PeerID, Reserved, error) {
	dialer := net.Dialer{Timeout: 10 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", ap.String())
	if err != nil {
		return nil, PeerID{}, Reserved{}, fmt.Errorf("dial: %w", err)
	}

	stopCancel := context.AfterFunc(ctx, func() { conn.Close() })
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
	conn, remoteID, reserved, err := DialHandshake(ctx, tf.InfoHash, ap, localPeerID)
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
