package session

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/itxkarthik/swarmrail/internal/mse"
	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

const maxInboundHandshakes = 64

// inboundDeadline bounds an inbound peer's whole identification: the MSE
// key exchange and the BitTorrent handshake together. Tests shorten it.
var inboundDeadline = 10 * time.Second

type ListenerSnapshot struct {
	Address          string
	Running          bool
	Accepted         uint64
	Rejected         uint64
	ActiveHandshakes int
	LastError        string
	AcceptError      string // last failed Accept; rejected peers only set LastError
}

// Inbound is what a running torrent needs to take an inbound peer.
type Inbound struct {
	Torrent *torrent.TorrentFile
	Manager *piece.Manager
	Options peer.Options
}

// Directory names the torrents a Router may hand peers to.
type Directory interface {
	// Running returns the info hashes of running torrents: the ones an
	// encrypted peer may ask for.
	Running() [][20]byte
	// Inbound returns a torrent's, false unless it is running now.
	Inbound(ih torrent.InfoHash) (Inbound, bool)
}

// Router accepts peers on any number of listeners and hands each to the
// running torrent its handshake asks for.
type Router struct {
	peerID peer.PeerID
	enc    mse.Policy
	dir    Directory
	sem    chan struct{}

	mu       sync.Mutex
	serving  int
	snapshot ListenerSnapshot
}

func NewRouter(peerID peer.PeerID, enc mse.Policy, dir Directory) *Router {
	return &Router{peerID: peerID, enc: enc, dir: dir, sem: make(chan struct{}, maxInboundHandshakes)}
}

func (r *Router) Snapshot() ListenerSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshot
}

// Serve accepts peers on ln until ctx ends or ln fails for good, then
// closes ln and waits for the handshakes it started. Call it once per
// listener; the TCP one's address is the snapshot's.
func (r *Router) Serve(ctx context.Context, ln net.Listener) error {
	r.mu.Lock()
	r.serving++
	r.snapshot.Running = true
	if ln.Addr().Network() == "tcp" {
		r.snapshot.Address = ln.Addr().String()
	}
	r.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() }) // unblocks Accept
	var wg sync.WaitGroup
	defer func() {
		cancel()
		stop()
		_ = ln.Close()
		wg.Wait()
		r.mu.Lock()
		r.serving--
		r.snapshot.Running = r.serving > 0
		r.mu.Unlock()
	}()
	var backoff time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			r.recordError(err)
			// Out of file descriptors and the like pass: back off and keep
			// accepting, as net/http does. Anything else is permanent.
			var te interface{ Temporary() bool }
			if !errors.As(err, &te) || !te.Temporary() {
				return err
			}
			backoff = min(max(2*backoff, 5*time.Millisecond), time.Second)
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return nil
			}
			continue
		}
		backoff = 0
		select {
		case r.sem <- struct{}{}:
			wg.Go(func() { r.handle(ctx, conn) })
		default:
			r.reject(conn, errors.New("inbound handshake limit reached"))
		}
	}
}

func (r *Router) handle(ctx context.Context, conn net.Conn) {
	defer func() { <-r.sem }()
	r.mu.Lock()
	r.snapshot.ActiveHandshakes++
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.snapshot.ActiveHandshakes--
		r.mu.Unlock()
	}()

	stopCancel := context.AfterFunc(ctx, func() { _ = conn.Close() })
	in, stream, remoteID, reserved, err := r.identify(conn)
	if err != nil {
		stopCancel()
		r.reject(conn, err)
		return
	}
	if !stopCancel() && ctx.Err() != nil {
		r.reject(conn, ctx.Err())
		return
	}
	if remoteID == r.peerID {
		r.reject(conn, peer.ErrSelfConnection)
		return
	}
	if in.Manager.PeerCount() >= maxPeers {
		r.reject(conn, errors.New("peer limit reached"))
		return
	}
	tf := in.Torrent
	// The torrent may have stopped while we answered: its manager would
	// take a peer nobody serves.
	if _, ok := r.dir.Inbound(tf.InfoHash); !ok {
		r.reject(conn, errors.New("torrent stopped during the handshake"))
		return
	}
	connection := peer.NewInboundPeerConnection(stream, remoteID)
	connection.SetExtensions(reserved)
	connection.ConfigureTorrent(len(tf.PieceHashes), tf.PieceLength, tf.Length)
	connection.SetBitfield(make([]bool, len(tf.PieceHashes)))
	connection.Launch(in.Options)
	if in.Manager.AddPeers([]*peer.PeerConnection{connection}) != 1 {
		connection.Close()
		r.recordRejected(errors.New("duplicate or closed inbound peer"))
		return
	}
	r.mu.Lock()
	r.snapshot.Accepted++
	r.snapshot.LastError = ""
	r.mu.Unlock()
}

// identify runs the key exchange and the handshake under one deadline and
// finds the running torrent the peer asked for.
func (r *Router) identify(conn net.Conn) (in Inbound, stream net.Conn, remoteID peer.PeerID, reserved peer.Reserved, err error) {
	if err = conn.SetDeadline(time.Now().Add(inboundDeadline)); err != nil {
		return
	}
	stream, skey, err := mse.Accept(conn, r.dir.Running, r.enc)
	if err != nil {
		return
	}
	ih, remoteID, reserved, err := peer.ReadHandshake(stream)
	if err != nil {
		return
	}
	if skey != ([20]byte{}) && skey != ih {
		err = errors.New("handshake names another torrent than the key exchange")
		return
	}
	in, ok := r.dir.Inbound(ih)
	if !ok {
		err = errors.New("no running torrent for the handshake's info hash")
		return
	}
	if err = peer.WriteHandshake(stream, ih, r.peerID); err != nil {
		return
	}
	err = conn.SetDeadline(time.Time{})
	return
}

func (r *Router) reject(conn net.Conn, err error) {
	_ = conn.Close()
	r.recordRejected(err)
}

func (r *Router) recordRejected(err error) {
	r.mu.Lock()
	r.snapshot.Rejected++
	r.snapshot.LastError = err.Error()
	r.mu.Unlock()
}

func (r *Router) recordError(err error) {
	r.mu.Lock()
	r.snapshot.LastError = err.Error()
	r.snapshot.AcceptError = err.Error()
	r.mu.Unlock()
}
