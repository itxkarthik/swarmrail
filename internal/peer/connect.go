package peer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/itxkarthik/swarmrail/internal/torrent"
)

const peerIDPrefix = "-SR0001-"

// ErrSelfConnection means the remote peer sent our own peer ID.
var ErrSelfConnection = errors.New("connected to ourselves")

// ConnectFailure records where an outbound peer connection failed.
type ConnectFailure struct {
	Address string
	Stage   string
	Err     error
}

// ConnectReport summarizes one batch of outbound peer connection attempts.
type ConnectReport struct {
	Attempted  int
	Dialed     int
	Handshaken int
	Failures   []ConnectFailure
}

// GeneratePeerID creates a 20-byte BitTorrent peer ID with SwarmRail's client prefix.
func GeneratePeerID() [20]byte {
	var id [20]byte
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

// DialError reports which stage of an outbound connection failed.
type DialError struct {
	Stage string // "dial", "handshake" or "initial message"
	Err   error
}

func (e *DialError) Error() string { return e.Stage + ": " + e.Err.Error() }
func (e *DialError) Unwrap() error { return e.Err }

// Dial connects to one peer, performs the handshake, sends localBitfield's
// message first when it returns one (BEP 3), and waits briefly for the
// peer's bitfield or Have. Failures are *DialError; a peer that answers with
// our own ID fails with ErrSelfConnection. Dial cancels promptly with ctx.
func Dial(ctx context.Context, tf *torrent.TorrentFile, ap netip.AddrPort, localPeerID [20]byte, localBitfield func() *Message) (*PeerConnection, error) {
	dialer := net.Dialer{Timeout: 10 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", ap.String())
	if err != nil {
		return nil, &DialError{"dial", err}
	}

	stopCancel := context.AfterFunc(ctx, func() { conn.Close() })
	remoteID, err := Handshake(conn, tf.InfoHash, localPeerID)
	cancelStopped := stopCancel()
	if err != nil {
		conn.Close()
		return nil, &DialError{"handshake", err}
	}
	if !cancelStopped && ctx.Err() != nil {
		conn.Close()
		return nil, &DialError{"handshake", ctx.Err()}
	}
	if remoteID == localPeerID {
		conn.Close()
		return nil, &DialError{"handshake", ErrSelfConnection}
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
		return nil, &DialError{"initial message", fmt.Errorf("connection closed")}
	case <-ctx.Done():
		pc.Close()
		return nil, &DialError{"initial message", ctx.Err()}
	}
	return pc, nil
}

// ConnectToPeersWithContext dials every peer concurrently with Dial and
// returns the connections that succeeded once all attempts have finished.
func ConnectToPeersWithContext(ctx context.Context, tf *torrent.TorrentFile, peers []netip.AddrPort, localPeerID [20]byte, localBitfield func() *Message) ([]*PeerConnection, ConnectReport) {
	var (
		mu          sync.Mutex
		connections []*PeerConnection
		wg          sync.WaitGroup
		report      = ConnectReport{Attempted: len(peers)}
	)
	for _, p := range peers {
		wg.Go(func() {
			pc, err := Dial(ctx, tf, p, localPeerID, localBitfield)
			mu.Lock()
			defer mu.Unlock()
			var dialErr *DialError
			if errors.As(err, &dialErr) {
				if dialErr.Stage != "dial" {
					report.Dialed++
				}
				if dialErr.Stage == "initial message" {
					report.Handshaken++
				}
				report.Failures = append(report.Failures, ConnectFailure{Address: p.String(), Stage: dialErr.Stage, Err: dialErr.Err})
				return
			}
			report.Dialed++
			report.Handshaken++
			connections = append(connections, pc)
		})
	}
	wg.Wait()
	return connections, report
}
