package peer

import (
	"context"
	"errors"
	"fmt"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"io"
	"net"
	"net/netip"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/torrent"
)

func TestGeneratePeerID_Length(t *testing.T) {
	id := GeneratePeerID()
	if id == ([20]byte{}) {
		t.Fatal("expected a non-zero peer ID")
	}
}

func TestGeneratePeerID_Prefix(t *testing.T) {
	id := GeneratePeerID()
	prefix := string(id[:8])
	if prefix != "-SR0001-" {
		t.Fatalf("expected prefix '-SR0001-', got %q", prefix)
	}
}

func TestGeneratePeerID_Uniqueness(t *testing.T) {
	seen := make(map[[20]byte]bool)
	for range 100 {
		id := GeneratePeerID()
		if seen[id] {
			t.Fatal("duplicate peer ID generated")
		}
		seen[id] = true
	}
}

func TestGeneratePeerID_Printable(t *testing.T) {
	id := GeneratePeerID()
	for i := 8; i < 20; i++ {
		b := id[i]
		if (b < 'a' || b > 'z') && (b < '0' || b > '9') {
			t.Fatalf("byte %d is not alphanumeric: %q (0x%02x)", i, b, b)
		}
	}
}

func TestCountSetBits_AllFalse(t *testing.T) {
	n := countSetBits([]bool{false, false, false})
	if n != 0 {
		t.Fatalf("expected 0, got %d", n)
	}
}

func TestCountSetBits_AllTrue(t *testing.T) {
	n := countSetBits([]bool{true, true, true, true, true})
	if n != 5 {
		t.Fatalf("expected 5, got %d", n)
	}
}

func TestCountSetBits_Mixed(t *testing.T) {
	n := countSetBits([]bool{true, false, true, true, false, false, false, true})
	if n != 4 {
		t.Fatalf("expected 4, got %d", n)
	}
}

func TestCountSetBits_Empty(t *testing.T) {
	n := countSetBits([]bool{})
	if n != 0 {
		t.Fatalf("expected 0, got %d", n)
	}
}

// startFullMockPeer starts a TCP listener that responds to the full
// ConnectToPeers flow: handshake → bitfield → interested.
// Returns the address and the infoHash the mock peer expects.
func startFullMockPeer(t *testing.T) (net.Addr, [20]byte, func()) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	// Generate a deterministic infoHash for this mock peer
	var infoHash [20]byte
	copy(infoHash[:], []byte("testinfohash12345678"))

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		// Read client handshake
		buf := make([]byte, 68)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}

		// Send valid handshake
		resp := make([]byte, 68)
		resp[0] = 19
		copy(resp[1:], []byte("BitTorrent protocol"))
		copy(resp[28:], infoHash[:])
		copy(resp[48:], []byte("mockpeeridd12345678"))
		if _, err := conn.Write(resp); err != nil {
			return
		}

		// Give client time to start goroutine pair before sending bitfield
		time.Sleep(50 * time.Millisecond)

		// Send bitfield (all pieces: 0xFF repeated)
		bitfieldLen := 4 // 32 pieces = 4 bytes
		bitfield := make([]byte, bitfieldLen)
		for i := range bitfield {
			bitfield[i] = 0xFF
		}
		if err := WriteMessage(conn, &Message{ID: MsgBitfield, Payload: bitfield}); err != nil {
			return
		}

		// Wait for Interested from client
		msg, err := ReadMessage(conn)
		if err != nil || msg == nil {
			return
		}
		_ = msg // We just verify it arrived; don't need to do anything with it
	}()

	return listener.Addr(), infoHash, func() { listener.Close() }
}

func TestConnectToPeers_SinglePeer(t *testing.T) {
	addr, infoHash, cleanup := startFullMockPeer(t)
	defer cleanup()

	torrentFile := &torrent.TorrentFile{
		InfoHash:    infoHash,
		PieceHashes: make([][20]byte, 32), // 32 pieces
		PieceLength: 16384,
		Length:      524288,
		Name:        "test.torrent",
	}

	peers := []netip.AddrPort{
		netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(addr.(*net.TCPAddr).Port)),
	}

	results := connectAll(torrentFile, peers)

	if len(results) != 1 {
		t.Fatalf("expected 1 connection, got %d", len(results))
	}

	pc := results[0]
	if pc == nil {
		t.Fatal("got nil PeerConnection")
	}
	select { // Dial does not wait for the remote's bitfield
	case <-pc.StateChanged():
	case <-time.After(2 * time.Second):
		t.Fatal("no bitfield from peer")
	}
	if pc.Bitfield() == nil {
		t.Fatal("expected bitfield to be set")
	}
	if len(pc.Bitfield()) != 32 {
		t.Fatalf("expected 32 piece bitfield, got %d", len(pc.Bitfield()))
	}
	for i, has := range pc.Bitfield() {
		if !has {
			t.Fatalf("expected all pieces set, piece %d was false", i)
		}
	}

	// Clean up
	pc.Close()
}

func TestConnectToPeersWithIDUsesAnnouncedPeerID(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer listener.Close()

	var infoHash [20]byte
	copy(infoHash[:], []byte("testinfohash12345678"))
	var announcedPeerID [20]byte
	copy(announcedPeerID[:], []byte("-SR0001-abcdefghijkl"))
	receivedPeerID := make(chan [20]byte, 1)

	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()

		handshake := make([]byte, 68)
		if _, readErr := io.ReadFull(conn, handshake); readErr != nil {
			return
		}
		var got [20]byte
		copy(got[:], handshake[48:68])
		receivedPeerID <- got

		response := make([]byte, 68)
		response[0] = 19
		copy(response[1:], []byte("BitTorrent protocol"))
		copy(response[28:], infoHash[:])
		copy(response[48:], []byte("mockpeeridd12345678"))
		if _, writeErr := conn.Write(response); writeErr != nil {
			return
		}
		_ = WriteMessage(conn, &Message{ID: MsgBitfield, Payload: []byte{0x80}})
		_, _ = ReadMessage(conn)
	}()

	tf := &torrent.TorrentFile{
		InfoHash:    infoHash,
		PieceHashes: make([][20]byte, 1),
		PieceLength: 16384,
		Length:      16384,
		Name:        "test.torrent",
	}
	addr := listener.Addr().(*net.TCPAddr)
	pc, err := Dial(context.Background(), tf, addr.AddrPort(), announcedPeerID, Options{Encryption: mse.Disable})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer pc.Close()
	if got := <-receivedPeerID; got != announcedPeerID {
		t.Fatalf("handshake peer ID = %q, want announced ID %q", got, announcedPeerID)
	}
}

func TestConnectToPeers_SkipUnreachable(t *testing.T) {
	torrentFile := &torrent.TorrentFile{
		InfoHash:    [20]byte{},
		PieceHashes: make([][20]byte, 1),
		PieceLength: 16384,
		Length:      16384,
		Name:        "test.torrent",
	}

	// Peer on a port nothing is listening on
	peers := []netip.AddrPort{
		netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), 1),
	}

	results := connectAll(torrentFile, peers)

	if len(results) != 0 {
		t.Fatalf("expected 0 connections for unreachable peer, got %d", len(results))
	}
}

func TestConnectToPeers_MultiplePeers(t *testing.T) {
	addr1, infoHash1, cleanup1 := startFullMockPeer(t)
	defer cleanup1()

	addr2, infoHash2, cleanup2 := startFullMockPeer(t)
	defer cleanup2()

	if infoHash1 != infoHash2 {
		t.Fatal("mock peer infoHash mismatch — test design bug")
	}

	torrentFile := &torrent.TorrentFile{
		InfoHash:    infoHash1,
		PieceHashes: make([][20]byte, 32),
		PieceLength: 16384,
		Length:      524288,
		Name:        "test.torrent",
	}

	peers := []netip.AddrPort{
		netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(addr1.(*net.TCPAddr).Port)),
		netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(addr2.(*net.TCPAddr).Port)),
	}

	results := connectAll(torrentFile, peers)

	if len(results) != 2 {
		t.Fatalf("expected 2 connections, got %d", len(results))
	}

	for i, pc := range results {
		if pc == nil {
			t.Fatalf("connection %d is nil", i)
		}
		if len(pc.Bitfield()) != 32 {
			t.Fatalf("connection %d: expected 32 pieces, got %d", i, len(pc.Bitfield()))
		}
		pc.Close()
	}
}

func TestConnectToPeers_MixedReachability(t *testing.T) {
	addr, infoHash, cleanup := startFullMockPeer(t)
	defer cleanup()

	torrentFile := &torrent.TorrentFile{
		InfoHash:    infoHash,
		PieceHashes: make([][20]byte, 32),
		PieceLength: 16384,
		Length:      524288,
		Name:        "test.torrent",
	}

	// One reachable, one unreachable
	peers := []netip.AddrPort{
		netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(addr.(*net.TCPAddr).Port)),
		netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), 1),
		netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), 2),
	}

	results := connectAll(torrentFile, peers)
	_ = fmt.Sprintf("Connected to %d of %d peers", len(results), len(peers))

	// Only the reachable peer should be in results
	if len(results) != 1 {
		t.Fatalf("expected 1 connection (1 reachable, 2 unreachable), got %d", len(results))
	}
	results[0].Close()
}

func TestConnectToPeers_EmptyPeers(t *testing.T) {
	torrentFile := &torrent.TorrentFile{
		InfoHash:    [20]byte{},
		PieceHashes: make([][20]byte, 1),
		PieceLength: 16384,
		Length:      16384,
		Name:        "test.torrent",
	}

	results := connectAll(torrentFile, []netip.AddrPort{})
	if len(results) != 0 {
		t.Fatalf("expected 0 connections for empty peers, got %d", len(results))
	}
}

func TestConnectToPeersSendsBitfieldFirstAndNoInterested(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var infoHash [20]byte
	copy(infoHash[:], "testinfohash12345678")

	received := make(chan []MessageID, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, _, err := AcceptHandshake(conn, infoHash, [20]byte{7}); err != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		var ids []MessageID
		for {
			msg, err := ReadMessage(conn)
			if err != nil {
				break
			}
			if msg != nil {
				ids = append(ids, msg.ID)
			}
		}
		received <- ids
	}()

	tf := &torrent.TorrentFile{InfoHash: infoHash, PieceHashes: make([][20]byte, 8), PieceLength: 4, Length: 32}
	addr := listener.Addr().(*net.TCPAddr)
	bitfield := func(bool) *Message { return &Message{ID: MsgBitfield, Payload: []byte{0x80}} }
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if pc, err := Dial(ctx, tf, addr.AddrPort(), [20]byte{8}, Options{First: bitfield, Encryption: mse.Disable}); err == nil {
		defer pc.Close()
	}

	select {
	case ids := <-received:
		// The remote negotiates BEP 10, so our extended handshake follows.
		if len(ids) != 2 || ids[0] != MsgBitfield || ids[1] != MsgExtended {
			t.Fatalf("remote received %v, want [bitfield extended]", ids)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("remote did not finish reading")
	}
}

func TestConnectToPeersRejectsSelfConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var infoHash [20]byte
	localID := [20]byte{5}
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _, _ = AcceptHandshake(conn, infoHash, localID) // echoes our own ID back
		time.Sleep(100 * time.Millisecond)
	}()

	tf := &torrent.TorrentFile{InfoHash: infoHash, PieceHashes: make([][20]byte, 1), PieceLength: 1, Length: 1}
	addr := listener.Addr().(*net.TCPAddr)
	pc, err := Dial(context.Background(), tf, addr.AddrPort(), localID, Options{Encryption: mse.Disable})
	if pc != nil || !errors.Is(err, ErrSelfConnection) {
		t.Fatalf("Dial = %v, %v; want nil, ErrSelfConnection", pc, err)
	}
}

// The random suffix must use every alphabet character equally often; byte%36
// over-weights the first four by 12.5%.
func TestGeneratePeerIDAlphabetUniform(t *testing.T) {
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	counts := make(map[byte]int)
	const ids = 20000
	for range ids {
		id := GeneratePeerID()
		for _, c := range id[8:] {
			counts[c]++
		}
	}
	mean := float64(ids*12) / float64(len(alphabet))
	for i := range len(alphabet) {
		c := alphabet[i]
		if dev := (float64(counts[c]) - mean) / mean; dev > 0.08 || dev < -0.08 {
			t.Errorf("%q appears %d times, %.1f%% from the mean %.0f", c, counts[c], dev*100, mean)
		}
	}
}

// connectAll dials peers with a fresh peer ID and no bitfield.
func connectAll(tf *torrent.TorrentFile, peers []netip.AddrPort) []*PeerConnection {
	var connections []*PeerConnection
	for _, ap := range peers {
		if pc, err := Dial(context.Background(), tf, ap, GeneratePeerID(), Options{Encryption: mse.Disable}); err == nil {
			connections = append(connections, pc)
		}
	}
	return connections
}

// A peer with no pieces may stay silent after the handshake (BEP 3); Dial
// must hand it over at once so a seed can serve it without delay.
func TestDialReturnsPromptlyFromSilentPeer(t *testing.T) {
	infoHash := torrent.InfoHash{7}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, _, err := AcceptHandshake(conn, infoHash, PeerID{9}); err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, conn) // silent until closed
	}()
	tf := &torrent.TorrentFile{InfoHash: infoHash, PieceHashes: make([][20]byte, 1), PieceLength: 16384, Length: 16384}
	start := time.Now()
	pc, err := Dial(t.Context(), tf, listener.Addr().(*net.TCPAddr).AddrPort(), PeerID{8}, Options{Encryption: mse.Disable})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Dial took %v with a silent peer", d)
	}
}

// #42: with mse.Prefer, a peer that knows no MSE closes on the key
// exchange and is redialled in plain; mse.Require gives up on it. A peer
// that requires encryption gets it from Prefer and refuses Disable.
func TestDialHandshakeEncryption(t *testing.T) {
	ih := torrent.InfoHash{1}
	serve := func(t *testing.T, accept func(net.Conn) (net.Conn, error)) (netip.AddrPort, *atomic.Int32) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		var conns atomic.Int32
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				conns.Add(1)
				go func() {
					defer c.Close()
					if s, err := accept(c); err == nil {
						if _, _, err := AcceptHandshake(s, ih, PeerID{9}); err == nil {
							io.Copy(io.Discard, s)
						}
					}
				}()
			}
		}()
		return netip.MustParseAddrPort(ln.Addr().String()), &conns
	}
	plainOnly := func(c net.Conn) (net.Conn, error) { return c, nil }
	mseOnly := func(c net.Conn) (net.Conn, error) {
		conn, _, err := mse.Accept(c, func() [][20]byte { return [][20]byte{ih} }, mse.Require)
		return conn, err
	}
	for name, c := range map[string]struct {
		server func(net.Conn) (net.Conn, error)
		policy mse.Policy
		ok     bool
		conns  int32
	}{
		"plain peer, prefer":  {plainOnly, mse.Prefer, true, 2},
		"plain peer, require": {plainOnly, mse.Require, false, 1},
		"MSE peer, prefer":    {mseOnly, mse.Prefer, true, 1},
		"MSE peer, disable":   {mseOnly, mse.Disable, false, 1},
	} {
		t.Run(name, func(t *testing.T) {
			ap, conns := serve(t, c.server)
			conn, id, _, err := DialHandshake(t.Context(), ih, ap, PeerID{8}, c.policy, Transports{})
			if (err == nil) != c.ok {
				t.Fatalf("err %v, want success %v", err, c.ok)
			}
			if err == nil {
				defer conn.Close()
				if id != (PeerID{9}) {
					t.Fatalf("remote id %x", id)
				}
			}
			if got := conns.Load(); got != c.conns {
				t.Fatalf("%d connections, want %d", got, c.conns)
			}
		})
	}
}

// A peer that hangs up on the key exchange may only speak plain: retry.
// One that stays silent until the deadline will be as silent in plain:
// a retry would only double the wait.
func TestRetryPlain(t *testing.T) {
	ctx := t.Context()
	hungUp := fmt.Errorf("encryption: %w: %w", errKeyExchange, io.EOF)
	silent := fmt.Errorf("encryption: %w: %w", errKeyExchange, os.ErrDeadlineExceeded)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	for name, c := range map[string]struct {
		ctx  context.Context
		enc  mse.Policy
		err  error
		want bool
	}{
		"hung up, prefer":  {ctx, mse.Prefer, hungUp, true},
		"hung up, require": {ctx, mse.Require, hungUp, false},
		"silent":           {ctx, mse.Prefer, silent, false},
		"handshake failed": {ctx, mse.Prefer, ErrInvalidHandshake, false},
		"cancelled":        {cancelled, mse.Prefer, hungUp, false},
	} {
		if got := retryPlain(c.ctx, c.enc, c.err); got != c.want {
			t.Errorf("%s: retry %v, want %v", name, got, c.want)
		}
	}
}
