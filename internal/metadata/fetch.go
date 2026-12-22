package metadata

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
	"github.com/itxkarthik/swarmrail/internal/session"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

const (
	fetchWorkers    = 8
	maxOutstanding  = 16 // metadata requests in flight per peer
	defaultTimeout  = 10 * time.Minute
	defaultPeerWait = 30 * time.Second
)

// perPieceAllowance is how long one peer may take per metadata piece, on
// top of PeerWait, in total: the idle timeout alone would let a peer drip
// junk pieces (checked only at the end) for the whole fetch.
var perPieceAllowance = time.Second

// maxPeerTotal caps one peer's whole transfer whatever metadata_size it
// claims: 16 MiB at about 100 KB/s still fits.
var maxPeerTotal = 3 * time.Minute

// idleWait is how long a worker waits when the book has no due address.
var idleWait = time.Second

// ErrNoPeer ends a Fetch that ran out of time; later peers may do better.
var ErrNoPeer = errors.New("no peer sent the metadata")

// DialFunc opens a handshaken connection to ap and returns the remote's
// reserved bytes.
type DialFunc func(ctx context.Context, ap netip.AddrPort) (net.Conn, peer.Reserved, error)

// Config sets up Fetch.
type Config struct {
	InfoHash torrent.InfoHash
	Book     *session.AddrBook // where peers come from; others may keep adding to it
	Dial     DialFunc
	Timeout  time.Duration      // whole fetch; 0 = 10 minutes
	PeerWait time.Duration      // longest silence from one peer (dial, then between pieces); 0 = 30 seconds
	Progress func(tried int)    // optional; called from the workers
	Limit    *ratelimit.Limiter // charged once for the dictionary, which does not wait for it; nil is unlimited
}

// outcome is how one peer's attempt ended.
type outcome int

const (
	failed outcome = iota
	badHash
	fetched
)

// Fetch downloads and verifies the info dictionary for cfg.InfoHash from the
// peers in cfg.Book, several at once. Each peer assembles the whole
// dictionary on its own, so a bad piece is always pinned on one peer. The
// first verified result wins and stops every other attempt; a peer whose
// result fails the hash is banned, others that fail are backed off. It
// returns ctx's error if ctx ends, or a timeout error.
func Fetch(ctx context.Context, cfg Config) ([]byte, error) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultTimeout
	}
	if cfg.PeerWait <= 0 {
		cfg.PeerWait = defaultPeerWait
	}
	work, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	result := make(chan []byte, 1)
	var tried atomic.Int64
	var wg sync.WaitGroup
	for range fetchWorkers {
		wg.Go(func() {
			for work.Err() == nil {
				candidates := cfg.Book.Candidates(1)
				if len(candidates) == 0 {
					select {
					case <-work.Done():
					case <-time.After(idleWait):
					}
					continue
				}
				ap := candidates[0]
				if cfg.Progress != nil {
					cfg.Progress(int(tried.Add(1)))
				}
				info, o := fetchFrom(work, cfg, ap)
				switch o {
				case fetched:
					select {
					case result <- info:
					default:
					}
					cancel()
				case badHash:
					cfg.Book.BanIP(ap.Addr())
				default:
					cfg.Book.Failed(ap)
				}
			}
		})
	}
	wg.Wait()
	select {
	case info := <-result:
		// Charged afterwards, for the copy used: waiting for the limit could
		// outlast the timeout, and each peer's copy would stall the rest.
		cfg.Limit.Take(len(info))
		return info, nil
	default:
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, fmt.Errorf("%w within %v", ErrNoPeer, cfg.Timeout)
}

// fetchFrom gets the whole info dictionary from one peer.
// PeerWait bounds the dial and each wait for the next metadata piece, so a
// slow peer with a large info dict still finishes; perPieceAllowance caps
// the whole transfer.
func fetchFrom(ctx context.Context, cfg Config, ap netip.AddrPort) ([]byte, outcome) {
	dialCtx, cancel := context.WithTimeout(ctx, cfg.PeerWait)
	conn, reserved, err := cfg.Dial(dialCtx, ap)
	cancel()
	if err != nil {
		return nil, failed
	}
	start := time.Now() // after the dial, so a slow dial leaves the full cap
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	_ = conn.SetDeadline(time.Now().Add(cfg.PeerWait))
	if !reserved.Extended() {
		return nil, failed
	}
	if reserved.Fast() {
		// BEP 6: with Fast on, an availability message is mandatory.
		if peer.WriteMessage(conn, &peer.Message{ID: peer.MsgHaveNone}) != nil {
			return nil, failed
		}
	}
	hello := peer.ExtHandshake{M: map[string]int{"ut_metadata": int(peer.ExtMetadataID)}}
	if peer.WriteMessage(conn, hello.Message()) != nil {
		return nil, failed
	}
	a := assembly{conn: conn}
	for {
		msg, err := peer.ReadMessage(conn)
		if err != nil {
			return nil, failed
		}
		if msg == nil || msg.ID != peer.MsgExtended || len(msg.Payload) == 0 {
			continue
		}
		got := a.received
		done, err := a.handle(msg.Payload)
		if err != nil {
			return nil, failed
		}
		if a.received > got { // progress: another PeerWait, within the total cap
			deadline := time.Now().Add(cfg.PeerWait)
			allowed := min(cfg.PeerWait+time.Duration(len(a.got))*perPieceAllowance, maxPeerTotal)
			if total := start.Add(allowed); total.Before(deadline) {
				deadline = total
			}
			_ = conn.SetDeadline(deadline)
		}
		if done {
			info := bytes.Join(a.pieces, nil)
			if sha1.Sum(info) != cfg.InfoHash {
				return nil, badHash
			}
			return info, fetched
		}
	}
}

// assembly is one peer's metadata download.
type assembly struct {
	conn     net.Conn
	remoteID uint8    // the peer's ut_metadata ID; 0 until its handshake
	size     int      // metadata_size from the peer's handshake
	pieces   [][]byte // received pieces; memory follows data, not the claim
	asked    []bool
	got      []bool
	nextAsk  int
	inFlight int
	received int
}

// handle applies one extended message; done reports the dictionary is
// complete. Any error ends this peer's attempt.
func (a *assembly) handle(payload []byte) (done bool, err error) {
	switch payload[0] {
	case 0:
		if a.remoteID != 0 {
			return false, nil // a later handshake cannot resize the transfer
		}
		h, err := peer.ParseExtHandshake(payload[1:])
		if err != nil {
			return false, err
		}
		id := h.M["ut_metadata"]
		if id == 0 {
			return false, errors.New("peer does not offer ut_metadata")
		}
		if h.MetadataSize < 1 || h.MetadataSize > MaxSize {
			return false, fmt.Errorf("metadata_size %d outside 1..%d", h.MetadataSize, MaxSize)
		}
		a.remoteID = uint8(id)
		a.size = h.MetadataSize
		n := NumPieces(h.MetadataSize)
		a.pieces = make([][]byte, n)
		a.asked, a.got = make([]bool, n), make([]bool, n)
		return false, a.askMore()
	case peer.ExtMetadataID:
		if a.remoteID == 0 {
			return false, errors.New("ut_metadata before the handshake")
		}
		m, err := DecodeMsg(payload[1:])
		if err != nil {
			return false, err
		}
		switch m.Type {
		case MsgReject:
			return false, errors.New("peer rejected a metadata request")
		case MsgRequest:
			return false, nil // we hold no metadata to serve
		}
		if m.Piece >= len(a.asked) || !a.asked[m.Piece] || a.got[m.Piece] {
			return false, fmt.Errorf("unrequested metadata piece %d", m.Piece)
		}
		start := m.Piece * PieceSize
		end := min(start+PieceSize, a.size)
		if m.TotalSize != a.size || len(m.Data) != end-start {
			return false, fmt.Errorf("metadata piece %d: %d bytes of %d total", m.Piece, len(m.Data), m.TotalSize)
		}
		a.pieces[m.Piece] = bytes.Clone(m.Data)
		a.got[m.Piece] = true
		a.received++
		a.inFlight--
		if a.received == len(a.got) {
			return true, nil
		}
		return false, a.askMore()
	}
	return false, nil // another extension
}

// askMore keeps maxOutstanding requests in flight.
func (a *assembly) askMore() error {
	for a.inFlight < maxOutstanding && a.nextAsk < len(a.asked) {
		req := EncodeMsg(Msg{Type: MsgRequest, Piece: a.nextAsk})
		if err := peer.WriteMessage(a.conn, peer.BuildExtended(a.remoteID, req)); err != nil {
			return err
		}
		a.asked[a.nextAsk] = true
		a.nextAsk++
		a.inFlight++
	}
	return nil
}
