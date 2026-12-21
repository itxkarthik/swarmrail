package session

import (
	"context"
	"errors"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"net"
	"sync"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

const maxInboundHandshakes = 64

type ListenerSnapshot struct {
	Address          string
	Running          bool
	Accepted         uint64
	Rejected         uint64
	ActiveHandshakes int
	LastError        string
	AcceptError      string // last failed Accept; rejected peers only set LastError
}

// PeerListener accepts peers for one torrent and injects validated connections
// into the active piece manager.
type PeerListener struct {
	listener net.Listener   // TCP
	extra    []net.Listener // more transports' (uTP), added before Run
	torrent  *torrent.TorrentFile
	peerID   peer.PeerID
	manager  *piece.Manager
	sem      chan struct{}
	opts     peer.Options // set before Run

	mu       sync.Mutex
	snapshot ListenerSnapshot
	wg       sync.WaitGroup
}

func NewPeerListener(address string, tf *torrent.TorrentFile, peerID peer.PeerID, manager *piece.Manager) (*PeerListener, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	return &PeerListener{
		listener: listener,
		torrent:  tf,
		peerID:   peerID,
		manager:  manager,
		opts:     peer.Options{First: manager.BitfieldMessage},
		sem:      make(chan struct{}, maxInboundHandshakes),
		snapshot: ListenerSnapshot{Address: listener.Addr().String()},
	}, nil
}

func (l *PeerListener) Addr() net.Addr { return l.listener.Addr() }

// SetOptions sets how accepted connections are launched; the default sends
// only the manager's bitfield. Call it before Run: our extended handshake
// names the listen port, known only once the listener exists.
func (l *PeerListener) SetOptions(opts peer.Options) { l.opts = opts }

// AddListener takes peers from ln too, as from the TCP listener; call it
// before Run, which closes ln on exit.
func (l *PeerListener) AddListener(ln net.Listener) { l.extra = append(l.extra, ln) }

// Close releases the listeners of a PeerListener that was never Run; Run
// closes them itself when its context ends.
func (l *PeerListener) Close() error {
	for _, ln := range l.extra {
		_ = ln.Close()
	}
	return l.listener.Close()
}

func (l *PeerListener) Port() uint16 {
	if address, ok := l.listener.Addr().(*net.TCPAddr); ok {
		return uint16(address.Port)
	}
	return 0
}

func (l *PeerListener) Snapshot() ListenerSnapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.snapshot
}

// Run accepts peers on every listener until ctx ends or one fails for
// good, then closes them all.
func (l *PeerListener) Run(ctx context.Context) error {
	l.mu.Lock()
	l.snapshot.Running = true
	l.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	all := append([]net.Listener{l.listener}, l.extra...)
	context.AfterFunc(ctx, func() { _ = l.Close() }) // unblocks every Accept
	defer func() {
		cancel()
		_ = l.Close()
		l.wg.Wait()
		l.mu.Lock()
		l.snapshot.Running = false
		l.mu.Unlock()
	}()
	errs := make(chan error, len(all))
	for _, ln := range all {
		go func() { errs <- l.accept(ctx, ln) }()
	}
	var first error
	for range all {
		if err := <-errs; err != nil && first == nil {
			first = err
			cancel()
		}
	}
	return first
}

func (l *PeerListener) accept(ctx context.Context, ln net.Listener) error {
	var backoff time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			l.recordError(err)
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
		case l.sem <- struct{}{}:
			l.wg.Add(1)
			go l.handle(ctx, conn)
		default:
			l.reject(conn, errors.New("inbound handshake limit reached"))
		}
	}
}

func (l *PeerListener) handle(ctx context.Context, conn net.Conn) {
	defer l.wg.Done()
	defer func() { <-l.sem }()
	l.mu.Lock()
	l.snapshot.ActiveHandshakes++
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.snapshot.ActiveHandshakes--
		l.mu.Unlock()
	}()

	stopCancel := context.AfterFunc(ctx, func() { _ = conn.Close() })
	stream, err := mse.Accept(conn, l.torrent.InfoHash, l.opts.Encryption)
	if err != nil {
		stopCancel()
		l.reject(conn, err)
		return
	}
	remoteID, reserved, err := peer.AcceptHandshake(stream, l.torrent.InfoHash, l.peerID)
	if err != nil {
		stopCancel()
		l.reject(conn, err)
		return
	}
	if !stopCancel() && ctx.Err() != nil {
		l.reject(conn, ctx.Err())
		return
	}
	if remoteID == l.peerID {
		l.reject(conn, peer.ErrSelfConnection)
		return
	}
	if l.manager.PeerCount() >= maxPeers {
		l.reject(conn, errors.New("peer limit reached"))
		return
	}
	connection := peer.NewInboundPeerConnection(stream, remoteID)
	connection.SetExtensions(reserved)
	connection.ConfigureTorrent(len(l.torrent.PieceHashes), l.torrent.PieceLength, l.torrent.Length)
	connection.SetBitfield(make([]bool, len(l.torrent.PieceHashes)))
	connection.Launch(l.opts)
	if l.manager.AddPeers([]*peer.PeerConnection{connection}) != 1 {
		connection.Close()
		l.recordRejected(errors.New("duplicate or closed inbound peer"))
		return
	}
	l.mu.Lock()
	l.snapshot.Accepted++
	l.snapshot.LastError = ""
	l.mu.Unlock()
}

func (l *PeerListener) reject(conn net.Conn, err error) {
	_ = conn.Close()
	l.recordRejected(err)
}

func (l *PeerListener) recordRejected(err error) {
	l.mu.Lock()
	l.snapshot.Rejected++
	l.snapshot.LastError = err.Error()
	l.mu.Unlock()
}

func (l *PeerListener) recordError(err error) {
	l.mu.Lock()
	l.snapshot.LastError = err.Error()
	l.snapshot.AcceptError = err.Error()
	l.mu.Unlock()
}
