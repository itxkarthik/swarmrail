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

// Dial connects to one peer, performs the handshake, sends localBitfield's
// message first when it returns one (BEP 3), and waits briefly for the
// peer's bitfield or Have. A peer that answers with
// our own ID fails with ErrSelfConnection. Errors name the failed stage. Dial cancels promptly with ctx.
func Dial(ctx context.Context, tf *torrent.TorrentFile, ap netip.AddrPort, localPeerID PeerID, localBitfield func() *Message) (*PeerConnection, error) {
	dialer := net.Dialer{Timeout: 10 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", ap.String())
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}

	stopCancel := context.AfterFunc(ctx, func() { conn.Close() })
	remoteID, err := Handshake(conn, tf.InfoHash, localPeerID)
	cancelStopped := stopCancel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("handshake: %w", err)
	}
	if !cancelStopped && ctx.Err() != nil {
		conn.Close()
		return nil, fmt.Errorf("handshake: %w", ctx.Err())
	}
	if remoteID == localPeerID {
		conn.Close()
		return nil, fmt.Errorf("handshake: %w", ErrSelfConnection)
	}

	// Configure before starting so the remote's bitfield cannot race with
	// initialisation.
	pc := NewPeerConnection(conn, remoteID)
	pc.ConfigureTorrent(len(tf.PieceHashes), tf.PieceLength, tf.Length)
	pc.SetBitfield(make([]bool, len(tf.PieceHashes)))
	var first *Message
	if localBitfield != nil {
		first = localBitfield()
	}
	pc.Start(first)

	// BEP 3 peers with no pieces may send neither bitfield nor Have, so a
	// timeout is not an error: availability is learned from later Haves.
	select {
	case <-pc.StateChanged():
	case <-time.After(10 * time.Second):
	case <-pc.Done():
		return nil, errors.New("initial message: connection closed")
	case <-ctx.Done():
		pc.Close()
		return nil, fmt.Errorf("initial message: %w", ctx.Err())
	}
	return pc, nil
}
