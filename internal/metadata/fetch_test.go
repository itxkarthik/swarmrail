package metadata

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"io"
	"net"
	"net/netip"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
	"github.com/itxkarthik/swarmrail/internal/session"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// behaviour scripts a fake metadata peer.
type behaviour int

const (
	good behaviour = iota
	slowGood
	wrongHash
	rejects
	noMetadata
	huge
	sizeMismatch
	hangs
	reversed
	noFast // BEP 10 only; hangs up on any Fast message
)

// testInfo is three metadata pieces of made-up info bytes.
var testInfo = bytes.Repeat([]byte("0123456789"), (2*PieceSize+100)/10)

type fakePeer struct {
	ln     net.Listener
	closed chan struct{} // closed when the fetcher's connection ends
}

// startFake serves one connection with behaviour b.
func startFake(t *testing.T, ih torrent.InfoHash, b behaviour) *fakePeer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakePeer{ln: ln, closed: make(chan struct{})}
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(f.closed)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		serveFake(conn, ih, b)
	})
	t.Cleanup(func() {
		ln.Close()
		wg.Wait()
	})
	return f
}

func serveFake(conn net.Conn, ih torrent.InfoHash, b behaviour) {
	if b == noFast {
		in := make([]byte, 68)
		if _, err := io.ReadFull(conn, in); err != nil {
			return
		}
		out := append([]byte("\x13BitTorrent protocol"), 0, 0, 0, 0, 0, 0x10, 0, 0)
		out = append(append(out, ih[:]...), bytes.Repeat([]byte{9}, 20)...)
		if _, err := conn.Write(out); err != nil {
			return
		}
	} else if _, _, err := peer.AcceptHandshake(conn, ih, [20]byte{byte(b) + 100}); err != nil {
		return
	}
	info := testInfo
	if b == wrongHash {
		info = bytes.Repeat([]byte("x"), len(testInfo))
	}
	h := peer.ExtHandshake{M: map[string]int{"ut_metadata": 3}, MetadataSize: len(info)}
	switch b {
	case noMetadata:
		h.M = map[string]int{"ut_pex": 4}
	case huge:
		h.MetadataSize = MaxSize + 1
	}
	if b != noFast {
		_ = peer.WriteMessage(conn, &peer.Message{ID: peer.MsgHaveNone})
	}
	_ = peer.WriteMessage(conn, h.Message())
	var held []int
	for {
		msg, err := peer.ReadMessage(conn)
		if err != nil {
			return
		}
		if b == noFast && msg != nil && msg.ID >= peer.MsgSuggest && msg.ID <= peer.MsgAllowedFast {
			return
		}
		if msg == nil || msg.ID != peer.MsgExtended || msg.Payload[0] != 3 { // the ID we advertised
			continue
		}
		m, err := DecodeMsg(msg.Payload[1:])
		if err != nil || m.Type != MsgRequest {
			continue
		}
		reply := func(p int) {
			r := Msg{Type: MsgData, Piece: p, TotalSize: len(info), Data: info[p*PieceSize : min((p+1)*PieceSize, len(info))]}
			if b == sizeMismatch {
				r.TotalSize++
			}
			_ = peer.WriteMessage(conn, peer.BuildExtended(peer.ExtMetadataID, EncodeMsg(r)))
		}
		switch b {
		case hangs:
		case rejects:
			_ = peer.WriteMessage(conn, peer.BuildExtended(peer.ExtMetadataID, EncodeMsg(Msg{Type: MsgReject, Piece: m.Piece})))
		case reversed:
			if held = append(held, m.Piece); len(held) == NumPieces(len(info)) {
				for _, p := range slices.Backward(held) {
					reply(p)
				}
			}
		case slowGood:
			time.Sleep(300 * time.Millisecond)
			reply(m.Piece)
		default:
			reply(m.Piece)
		}
	}
}

// fetchConfig maps the fakes to 10.0.0.1, 10.0.0.2, … in the book, so bans
// tell them apart.
func fetchConfig(ih torrent.InfoHash, fakes ...*fakePeer) (Config, []netip.AddrPort) {
	book := session.NewAddrBook(time.Now)
	real := map[netip.AddrPort]netip.AddrPort{}
	var addrs []netip.AddrPort
	for i, f := range fakes {
		ap := netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, 0, byte(i + 1)}), 1)
		real[ap] = f.ln.Addr().(*net.TCPAddr).AddrPort()
		addrs = append(addrs, ap)
	}
	book.Add(addrs, session.SourceTracker)
	return Config{
		InfoHash: ih,
		Book:     book,
		Dial: func(ctx context.Context, ap netip.AddrPort) (net.Conn, peer.Reserved, error) {
			conn, _, r, err := peer.DialHandshake(ctx, ih, real[ap], [20]byte{7}, mse.Disable, peer.Transports{}) // the fake peers speak plain
			return conn, r, err
		},
		Timeout: 5 * time.Second,
	}, addrs
}

func TestFetchSkipsBadPeers(t *testing.T) {
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, addrs := fetchConfig(ih,
		startFake(t, ih, wrongHash),
		startFake(t, ih, rejects),
		startFake(t, ih, noMetadata),
		startFake(t, ih, slowGood))
	info, err := Fetch(context.Background(), cfg)
	if err != nil || !bytes.Equal(info, testInfo) {
		t.Fatalf("Fetch = %d bytes, %v; want the info", len(info), err)
	}
	if cfg.Book.Add(addrs[:1], session.SourceTracker) != 0 {
		t.Fatal("wrong-hash peer was not banned")
	}
	if cfg.Book.Len() != len(addrs) {
		t.Fatalf("book has %d entries", cfg.Book.Len())
	}
}

func TestFetchOutOfOrderPieces(t *testing.T) {
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, _ := fetchConfig(ih, startFake(t, ih, reversed))
	if info, err := Fetch(context.Background(), cfg); err != nil || !bytes.Equal(info, testInfo) {
		t.Fatalf("Fetch = %d bytes, %v", len(info), err)
	}
}

func TestFetchRefusesHugeMetadata(t *testing.T) {
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, addrs := fetchConfig(ih, startFake(t, ih, huge), startFake(t, ih, sizeMismatch), startFake(t, ih, slowGood))
	if info, err := Fetch(context.Background(), cfg); err != nil || !bytes.Equal(info, testInfo) {
		t.Fatalf("Fetch = %d bytes, %v", len(info), err)
	}
	if cfg.Book.Add(addrs[:2], session.SourceTracker) != 0 {
		t.Fatal("a failed peer was banned or forgotten; only a wrong hash bans")
	}
}

func TestFetchCancelsOtherWorkers(t *testing.T) {
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	fakes := []*fakePeer{startFake(t, ih, slowGood)}
	for range 7 {
		fakes = append(fakes, startFake(t, ih, hangs))
	}
	cfg, _ := fetchConfig(ih, fakes...)
	if _, err := Fetch(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	for i, f := range fakes {
		select {
		case <-f.closed:
		case <-time.After(time.Second):
			t.Fatalf("peer %d still connected after Fetch returned", i)
		}
	}
}

func TestFetchTimeout(t *testing.T) {
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, _ := fetchConfig(ih, startFake(t, ih, hangs), startFake(t, ih, hangs))
	cfg.Timeout = 200 * time.Millisecond
	_, err := Fetch(context.Background(), cfg)
	if err == nil || err.Error() != fmt.Sprintf("no peer sent the metadata within %v", cfg.Timeout) {
		t.Fatalf("Fetch error = %v", err)
	}
}

func TestFetchCancel(t *testing.T) {
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, _ := fetchConfig(ih, startFake(t, ih, hangs))
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	if _, err := Fetch(ctx, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("Fetch error = %v, want context.Canceled", err)
	}
}

func TestFetchNoPeersWaitsForTimeout(t *testing.T) {
	cfg, _ := fetchConfig(torrent.InfoHash{1})
	cfg.Timeout = 100 * time.Millisecond
	if _, err := Fetch(context.Background(), cfg); err == nil {
		t.Fatal("Fetch with an empty book succeeded")
	}
}

func TestFetchWithoutFast(t *testing.T) {
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, _ := fetchConfig(ih, startFake(t, ih, noFast))
	cfg.Timeout = 2 * time.Second
	if info, err := Fetch(context.Background(), cfg); err != nil || !bytes.Equal(info, testInfo) {
		t.Fatalf("Fetch = %d bytes, %v", len(info), err)
	}
}

// PeerWait bounds the silence between pieces, not the whole transfer: a
// slow peer with a large info dict must still finish.
func TestFetchSlowPeerWithinIdleTimeout(t *testing.T) {
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, _ := fetchConfig(ih, startFake(t, ih, slowGood)) // 3 pieces, 300 ms apart
	cfg.PeerWait = 500 * time.Millisecond
	cfg.Timeout = 3 * time.Second
	if info, err := Fetch(context.Background(), cfg); err != nil || !bytes.Equal(info, testInfo) {
		t.Fatalf("Fetch = %d bytes, %v", len(info), err)
	}
}

// A peer that keeps the gaps short but drips pieces forever is still cut
// off: each peer gets PeerWait plus perPieceAllowance per piece in total.
func TestFetchCapsDripFeedingPeer(t *testing.T) {
	defer func(d time.Duration) { perPieceAllowance = d }(perPieceAllowance)
	perPieceAllowance = 10 * time.Millisecond
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, _ := fetchConfig(ih, startFake(t, ih, slowGood)) // 3 pieces, 300 ms apart: ~900 ms
	cfg.PeerWait = 400 * time.Millisecond                 // cap: 400 + 3×10 ms
	cfg.Timeout = 1500 * time.Millisecond
	if _, err := Fetch(context.Background(), cfg); err == nil {
		t.Fatal("a peer past its total allowance was waited for")
	}
}

// The total cap counts from after the dial: a slow dial must not leave a
// working peer a deadline already in the past.
func TestFetchSlowDialKeepsFullCap(t *testing.T) {
	defer func(d time.Duration) { perPieceAllowance = d }(perPieceAllowance)
	perPieceAllowance = 100 * time.Millisecond
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, _ := fetchConfig(ih, startFake(t, ih, slowGood)) // pieces 300 ms apart
	dial := cfg.Dial
	cfg.Dial = func(ctx context.Context, ap netip.AddrPort) (net.Conn, peer.Reserved, error) {
		time.Sleep(700 * time.Millisecond)
		return dial(ctx, ap)
	}
	cfg.PeerWait = 800 * time.Millisecond // cap after the dial: 800 + 3×100 ms, transfer ~900 ms
	cfg.Timeout = 3 * time.Second
	if info, err := Fetch(context.Background(), cfg); err != nil || !bytes.Equal(info, testInfo) {
		t.Fatalf("Fetch = %d bytes, %v", len(info), err)
	}
}

// The per-peer total has a fixed ceiling: a peer cannot buy itself more
// time by claiming a huge metadata_size.
func TestFetchPeerTotalHasCeiling(t *testing.T) {
	defer func(d time.Duration) { maxPeerTotal = d }(maxPeerTotal)
	maxPeerTotal = 500 * time.Millisecond
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	cfg, _ := fetchConfig(ih, startFake(t, ih, slowGood)) // ~900 ms in all
	cfg.PeerWait = 400 * time.Millisecond                 // gaps of 300 ms pass; per-piece allowance is 1 s
	cfg.Timeout = 1500 * time.Millisecond
	if _, err := Fetch(context.Background(), cfg); err == nil {
		t.Fatal("a peer past the fixed ceiling was waited for")
	}
}

// A peer's claimed metadata_size costs nothing until it sends the pieces:
// eight workers each told 16 MiB must not hold 128 MiB.
func TestClaimedSizeNotAllocatedUpFront(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	go io.Copy(io.Discard, server) // swallow our requests
	a := &assembly{conn: client}
	hs := peer.ExtHandshake{M: map[string]int{"ut_metadata": 3}, MetadataSize: MaxSize}
	payload := hs.Message().Payload // extended ID 0: the handshake
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, err := a.handle(payload); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Fatalf("a 16 MiB claim allocated %d bytes before any piece arrived", grew)
	}
}

// The dictionary is charged to the limit once, and never waits for it: with
// several peers sending a copy each, waiting could outlast the whole fetch,
// and charging every copy would stall other downloads as many times longer.
func TestFetchChargesLimitWithoutWaiting(t *testing.T) {
	ih := torrent.InfoHash(sha1.Sum(testInfo))
	var fakes []*fakePeer
	for range fetchWorkers {
		fakes = append(fakes, startFake(t, ih, good))
	}
	cfg, _ := fetchConfig(ih, fakes...)
	cfg.Limit = ratelimit.New(int64(len(testInfo) / 10)) // ten seconds a copy
	cfg.Timeout = 3 * time.Second
	info, err := Fetch(t.Context(), cfg)
	if err != nil || !bytes.Equal(info, testInfo) {
		t.Fatalf("Fetch = %d bytes, %v", len(info), err)
	}
	if d := cfg.Limit.Delay(1); d < 8*time.Second || d > 11*time.Second {
		t.Fatalf("other downloads wait %v for the bytes fetched, want about 10s", d)
	}
}
