package session

import (
	"context"
	"crypto/sha1"
	"encoding/binary"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"net"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/udpmux"
	"github.com/itxkarthik/swarmrail/internal/utp"
)

func TestPeerListenerAcceptsInboundPeer(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "inbound", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
	manager := piece.NewManager(tf, nil)
	localID := [20]byte{2}
	listener, err := newTestListener("127.0.0.1:0", tf, localID, manager)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- listener.Run(ctx) }()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	remoteID := [20]byte{3}
	if _, _, err := peer.Handshake(conn, tf.InfoHash, remoteID); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(time.Second)
	for len(manager.Peers()) != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	peers := manager.Peers()
	if len(peers) != 1 || peers[0].Direction() != peer.DirectionInbound {
		t.Fatalf("peers = %#v, want one inbound peer", peers)
	}
	snapshot := listener.Snapshot()
	if snapshot.Accepted != 1 || snapshot.Rejected != 0 {
		t.Fatalf("snapshot = %+v", snapshot)
	}

	conn.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestPeerListenerRejectsSelfConnection(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "self", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
	manager := piece.NewManager(tf, nil)
	localID := [20]byte{2}
	listener, err := newTestListener("127.0.0.1:0", tf, localID, manager)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- listener.Run(ctx) }()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = peer.Handshake(conn, tf.InfoHash, localID)
	conn.Close()
	deadline := time.Now().Add(time.Second)
	for listener.Snapshot().Rejected != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(manager.Peers()) != 0 || listener.Snapshot().Rejected != 1 {
		t.Fatalf("peers=%d snapshot=%+v", len(manager.Peers()), listener.Snapshot())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestPeerListenerCancellationClosesPendingHandshake(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "cancel", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
	listener, err := newTestListener("127.0.0.1:0", tf, [20]byte{2}, piece.NewManager(tf, nil))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- listener.Run(ctx) }()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	deadline := time.Now().Add(time.Second)
	for listener.Snapshot().ActiveHandshakes != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("listener shutdown waited for handshake deadline")
	}
}

func TestInboundPeerCompletesWaitingDownload(t *testing.T) {
	data := []byte("data")
	tf := &torrent.TorrentFile{Name: "inbound.bin", Length: 4, PieceLength: 4, PieceHashes: [][20]byte{sha1.Sum(data)}, InfoHash: [20]byte{1}}
	manager := piece.NewManager(tf, nil)
	listener, err := newTestListener("127.0.0.1:0", tf, [20]byte{2}, manager)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	listenerDone := make(chan error, 1)
	go func() { listenerDone <- listener.Run(ctx) }()
	downloadDone := make(chan error, 1)
	store := piece.NewMemStorage(tf.Length)
	go func() { downloadDone <- manager.Run(ctx, store, nil) }()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, _, err := peer.Handshake(conn, tf.InfoHash, [20]byte{3}); err != nil {
		t.Fatal(err)
	}
	if err := peer.WriteMessage(conn, &peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}}); err != nil {
		t.Fatal(err)
	}
	if err := peer.WriteMessage(conn, &peer.Message{ID: peer.MsgUnchoke}); err != nil {
		t.Fatal(err)
	}
	for {
		msg, err := peer.ReadMessage(conn)
		if err != nil {
			t.Fatal(err)
		}
		if msg == nil || msg.ID != peer.MsgRequest {
			continue
		}
		index := binary.BigEndian.Uint32(msg.Payload[0:4])
		begin := binary.BigEndian.Uint32(msg.Payload[4:8])
		if err := peer.WriteMessage(conn, peer.BuildPiece(index, begin, data)); err != nil {
			t.Fatal(err)
		}
		break
	}
	select {
	case err := <-downloadDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("inbound peer did not complete waiting download")
	}
	written := make([]byte, tf.Length)
	if _, err := store.ReadAt(written, 0); err != nil || string(written) != string(data) {
		t.Fatalf("written payload = %q, err=%v", written, err)
	}
	cancel()
	if err := <-listenerDone; err != nil {
		t.Fatal(err)
	}
}

func TestInboundPeerReceivesBitfieldFirst(t *testing.T) {
	data := []byte("data")
	tf := &torrent.TorrentFile{Name: "seed.bin", Length: 4, PieceLength: 4, PieceHashes: [][20]byte{sha1.Sum(data)}, InfoHash: [20]byte{1}}
	manager := piece.NewManager(tf, nil)
	manager.SetCompleted([]bool{true})
	listener, err := newTestListener("127.0.0.1:0", tf, [20]byte{2}, manager)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- listener.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, _, err := peer.Handshake(conn, tf.InfoHash, [20]byte{3}); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	msg, err := peer.ReadMessage(conn)
	if err != nil {
		t.Fatal(err)
	}
	// peer.Handshake negotiates Fast, and we hold every piece: BEP 6
	// replaces the full bitfield with HaveAll.
	if msg.ID != peer.MsgHaveAll {
		t.Fatalf("first message = %+v, want HaveAll", msg)
	}
}

// The client listens on ":port": one socket takes peers of both families
// (BEP 7), so IPv6 peers can reach us as well as IPv4 ones.
func TestPeerListenerAcceptsBothFamilies(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "dual", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
	manager := piece.NewManager(tf, nil)
	listener, err := newTestListener(":0", tf, [20]byte{2}, manager)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- listener.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()
	port := listener.Addr().(*net.TCPAddr).Port
	for i, host := range []string{"127.0.0.1", "::1"} {
		conn, err := net.Dial("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			if host == "::1" {
				t.Skipf("no IPv6 loopback: %v", err)
			}
			t.Fatal(err)
		}
		defer conn.Close()
		if _, _, err := peer.Handshake(conn, tf.InfoHash, [20]byte{byte(3 + i)}); err != nil {
			t.Fatalf("%s: %v", host, err)
		}
	}
	deadline := time.Now().Add(time.Second)
	for listener.Snapshot().Accepted != 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := listener.Snapshot().Accepted; got != 2 {
		t.Fatalf("accepted %d, want one IPv4 and one IPv6 peer", got)
	}
}

// #42: the listener takes encrypted and plain peers by default, and only
// encrypted ones when encryption is required.
func TestPeerListenerEncryption(t *testing.T) {
	for name, c := range map[string]struct {
		listener, dialer mse.Policy
		ok               bool
	}{
		"encrypted peer":          {mse.Prefer, mse.Require, true},
		"plain peer":              {mse.Prefer, mse.Disable, true},
		"plain peer, required":    {mse.Require, mse.Disable, false},
		"encrypted peer, refused": {mse.Disable, mse.Require, false},
	} {
		t.Run(name, func(t *testing.T) {
			tf := &torrent.TorrentFile{Name: "enc", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
			manager := piece.NewManager(tf, nil)
			listener, err := newTestListener("127.0.0.1:0", tf, [20]byte{2}, manager)
			if err != nil {
				t.Fatal(err)
			}
			listener.SetOptions(peer.Options{Encryption: c.listener})
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- listener.Run(ctx) }()
			defer func() { cancel(); <-done }()

			ap := netip.MustParseAddrPort(listener.Addr().String())
			conn, _, _, err := peer.DialHandshake(ctx, tf.InfoHash, ap, [20]byte{3}, c.dialer, peer.Transports{})
			if (err == nil) != c.ok {
				t.Fatalf("dial: %v, want success %v", err, c.ok)
			}
			if err != nil {
				return
			}
			defer conn.Close()
			waitFor(t, func() bool { return len(manager.Peers()) == 1 })
		})
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
	}
}

// utpSocket is a uTP socket on its own UDP port, run until the test ends;
// it returns the socket and the loopback address it is reached on.
func utpSocket(t *testing.T) (*utp.Socket, netip.AddrPort) {
	t.Helper()
	ep, err := udpmux.Open(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := utp.NewSocket(ep, ep.Port())
	ep.Route(utp.Valid, s.Handle)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { ep.Run(ctx); close(done) }()
	t.Cleanup(func() { s.Close(); cancel(); <-done })
	return s, netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), ep.Port())
}

// runListener runs a listener for tf until the test ends, taking uTP too.
func runListener(t *testing.T, tf *torrent.TorrentFile, manager *piece.Manager) (*testListener, netip.AddrPort) {
	t.Helper()
	listener, err := newTestListener("127.0.0.1:0", tf, [20]byte{2}, manager)
	if err != nil {
		t.Fatal(err)
	}
	server, utpAddr := utpSocket(t)
	listener.AddListener(server.Listener())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- listener.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	return listener, utpAddr
}

func TestListenerAcceptsUTP(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "utp", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
	manager := piece.NewManager(tf, nil)
	_, utpAddr := runListener(t, tf, manager)
	client, _ := utpSocket(t)
	conn, err := client.DialContext(t.Context(), utpAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, _, err := peer.Handshake(conn, tf.InfoHash, [20]byte{3}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return len(manager.Peers()) == 1 })
	if pc := manager.Peers()[0]; pc.Direction() != peer.DirectionInbound || pc.Transport() != "utp" {
		t.Fatalf("peer %s over %q, want inbound over utp", pc.Direction(), pc.Transport())
	}
}

// One peer reaching us over TCP and over uTP is one session.
func TestOneSessionAcrossTransports(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "both", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
	manager := piece.NewManager(tf, nil)
	listener, utpAddr := runListener(t, tf, manager)
	remoteID := [20]byte{3}
	tcp, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	if _, _, err := peer.Handshake(tcp, tf.InfoHash, remoteID); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return manager.PeerCount() == 1 })
	client, _ := utpSocket(t)
	conn, err := client.DialContext(t.Context(), utpAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, _, err := peer.Handshake(conn, tf.InfoHash, remoteID); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { s := listener.Snapshot(); return s.Accepted+s.Rejected == 2 })
	if n := manager.PeerCount(); n != 1 {
		t.Fatalf("%d sessions with one peer over two transports", n)
	}
}

// testListener is a Router serving one torrent on a TCP listener and any
// added ones, as the single-torrent listener did.
type testListener struct {
	r     *Router
	dir   *testDir
	ih    torrent.InfoHash
	tcp   net.Listener
	extra []net.Listener
}

func newTestListener(addr string, tf *torrent.TorrentFile, id peer.PeerID, m *piece.Manager) (*testListener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	dir := &testDir{
		in:      map[torrent.InfoHash]Inbound{tf.InfoHash: {Torrent: tf, Manager: m, Options: peer.Options{First: m.BitfieldMessage}}},
		running: map[torrent.InfoHash]bool{tf.InfoHash: true},
	}
	return &testListener{r: NewRouter(id, 0, dir), dir: dir, ih: tf.InfoHash, tcp: ln}, nil
}

func (l *testListener) SetOptions(o peer.Options) {
	in := l.dir.in[l.ih]
	in.Options = o
	l.dir.in[l.ih] = in
	l.r.enc = o.Encryption
}

func (l *testListener) AddListener(ln net.Listener) { l.extra = append(l.extra, ln) }
func (l *testListener) Addr() net.Addr              { return l.tcp.Addr() }
func (l *testListener) Snapshot() ListenerSnapshot  { return l.r.Snapshot() }

func (l *testListener) Run(ctx context.Context) error {
	all := append([]net.Listener{l.tcp}, l.extra...)
	errs := make(chan error, len(all))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, ln := range all {
		go func() { errs <- l.r.Serve(ctx, ln) }()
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
