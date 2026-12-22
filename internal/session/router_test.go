package session

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/mse"
	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// testDir is a Directory of fixed torrents whose running state tests flip;
// lookup, when set, runs before each Inbound lookup with its count.
type testDir struct {
	mu      sync.Mutex
	in      map[torrent.InfoHash]Inbound
	running map[torrent.InfoHash]bool
	calls   int
	lookup  func(call int)
}

func newTestDir(tfs ...*torrent.TorrentFile) *testDir {
	d := &testDir{in: map[torrent.InfoHash]Inbound{}, running: map[torrent.InfoHash]bool{}}
	for _, tf := range tfs {
		m := piece.NewManager(tf, nil)
		d.in[tf.InfoHash] = Inbound{Torrent: tf, Manager: m, Options: peer.Options{First: m.BitfieldMessage}}
		d.running[tf.InfoHash] = true
	}
	return d
}

func (d *testDir) set(ih torrent.InfoHash, running bool) {
	d.mu.Lock()
	d.running[ih] = running
	d.mu.Unlock()
}

func (d *testDir) Running() [][20]byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out [][20]byte
	for ih, ok := range d.running {
		if ok {
			out = append(out, ih)
		}
	}
	return out
}

func (d *testDir) Inbound(ih torrent.InfoHash) (Inbound, bool) {
	d.mu.Lock()
	d.calls++
	f, n := d.lookup, d.calls
	d.mu.Unlock()
	if f != nil {
		f(n)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	in, ok := d.in[ih]
	return in, ok && d.running[ih]
}

func (d *testDir) manager(ih torrent.InfoHash) *piece.Manager { return d.in[ih].Manager }

func routerTorrent(b byte) *torrent.TorrentFile {
	return &torrent.TorrentFile{Name: "t", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{b}}
}

// serveRouter runs r on a TCP listener and a uTP one until the test ends
// and returns the TCP address and the uTP dialer for it.
func serveRouter(t *testing.T, r *Router) (tcp string, dialUTP func() (net.Conn, error)) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server, utpAddr := utpSocket(t)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, l := range []net.Listener{ln, server.Listener()} {
		wg.Go(func() { _ = r.Serve(ctx, l) })
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
	// A socket per dial: the manager takes one peer per address.
	return ln.Addr().String(), func() (net.Conn, error) {
		client, _ := utpSocket(t)
		return client.DialContext(context.Background(), utpAddr)
	}
}

// closedByPeer reports whether c is closed from the far side within d.
func closedByPeer(c net.Conn, d time.Duration) bool {
	_ = c.SetReadDeadline(time.Now().Add(d))
	_, err := io.ReadAll(c)
	var ne net.Error
	return !errors.As(err, &ne) || !ne.Timeout()
}

func TestRouterPlainAndMSE(t *testing.T) {
	A, B := routerTorrent(0xA), routerTorrent(0xB)
	dir := newTestDir(A, B)
	tcp, dialUTP := serveRouter(t, NewRouter([20]byte{1}, mse.Prefer, dir))
	id := byte(10)
	for _, transport := range []string{"tcp", "utp"} {
		for _, tf := range []*torrent.TorrentFile{A, B} {
			for _, encrypt := range []bool{false, true} {
				var c net.Conn
				var err error
				if transport == "tcp" {
					c, err = net.Dial("tcp", tcp)
				} else {
					c, err = dialUTP()
				}
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				if encrypt {
					if c, err = mse.Initiate(c, tf.InfoHash, mse.Prefer); err != nil {
						t.Fatalf("%s MSE: %v", transport, err)
					}
				}
				id++
				if _, _, err := peer.Handshake(c, tf.InfoHash, [20]byte{id}); err != nil {
					t.Fatalf("%s %x encrypted=%v: %v", transport, tf.InfoHash[0], encrypt, err)
				}
			}
		}
	}
	waitFor(t, func() bool {
		return dir.manager(A.InfoHash).PeerCount() == 4 && dir.manager(B.InfoHash).PeerCount() == 4
	})
}

func refused(t *testing.T, dir *testDir, ih torrent.InfoHash, encrypt bool) {
	t.Helper()
	r := NewRouter([20]byte{1}, mse.Prefer, dir)
	tcp, _ := serveRouter(t, r)
	c, err := net.Dial("tcp", tcp)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if encrypt {
		if c, err = mse.Initiate(c, ih, mse.Prefer); err != nil {
			waitFor(t, func() bool { return r.Snapshot().Rejected == 1 })
			return // refused during the key exchange
		}
	}
	if _, _, err := peer.Handshake(c, ih, [20]byte{9}); err == nil {
		t.Fatal("handshake answered for a torrent that must be refused")
	}
	waitFor(t, func() bool { return r.Snapshot().Rejected == 1 })
	for _, in := range dir.in {
		if n := in.Manager.PeerCount(); n != 0 {
			t.Fatalf("a manager got %d peers", n)
		}
	}
}

func TestRouterUnknownRefused(t *testing.T) {
	for _, enc := range []bool{false, true} {
		refused(t, newTestDir(routerTorrent(0xA)), [20]byte{0xC}, enc)
	}
}

func TestRouterNotRunningRefused(t *testing.T) {
	for _, enc := range []bool{false, true} {
		A := routerTorrent(0xA)
		dir := newTestDir(A)
		dir.set(A.InfoHash, false)
		refused(t, dir, A.InfoHash, enc)
	}
}

func shortDeadline(t *testing.T, d time.Duration) {
	old := inboundDeadline
	inboundDeadline = d
	t.Cleanup(func() { inboundDeadline = old })
}

func TestRouterSilentClosed(t *testing.T) {
	shortDeadline(t, 200*time.Millisecond)
	r := NewRouter([20]byte{1}, mse.Prefer, newTestDir(routerTorrent(0xA)))
	tcp, _ := serveRouter(t, r)
	c, err := net.Dial("tcp", tcp)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if !closedByPeer(c, time.Second) {
		t.Fatal("a silent connection was still open after 1 s")
	}
	waitFor(t, func() bool { return r.Snapshot().ActiveHandshakes == 0 })
}

// slowStart delays its first write: a key exchange that finishes late.
type slowStart struct {
	net.Conn
	once sync.Once
	wait time.Duration
}

func (s *slowStart) Write(p []byte) (int, error) {
	s.once.Do(func() { time.Sleep(s.wait) })
	return s.Conn.Write(p)
}

// The key exchange and the handshake share one deadline: finishing MSE
// late leaves only what is left of it for the handshake.
func TestRouterDeadlineIsShared(t *testing.T) {
	shortDeadline(t, 300*time.Millisecond)
	A := routerTorrent(0xA)
	tcp, _ := serveRouter(t, NewRouter([20]byte{1}, mse.Prefer, newTestDir(A)))
	raw, err := net.Dial("tcp", tcp)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	start := time.Now()
	c, err := mse.Initiate(&slowStart{Conn: raw, wait: 200 * time.Millisecond}, A.InfoHash, mse.Prefer)
	if err != nil {
		t.Fatal(err)
	}
	// Stall: no BitTorrent handshake.
	if !closedByPeer(c, time.Second) {
		t.Fatal("never closed")
	}
	if d := time.Since(start); d > 450*time.Millisecond {
		t.Fatalf("closed after %v: the handshake got a fresh deadline", d)
	}
}

func pausedDuring(t *testing.T, call int) {
	A := routerTorrent(0xA)
	dir := newTestDir(A)
	dir.lookup = func(n int) {
		if n == call {
			dir.set(A.InfoHash, false)
		}
	}
	r := NewRouter([20]byte{1}, mse.Prefer, dir)
	tcp, _ := serveRouter(t, r)
	c, err := net.Dial("tcp", tcp)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, _, _ = peer.Handshake(c, A.InfoHash, [20]byte{9})
	if !closedByPeer(c, time.Second) {
		t.Fatal("connection kept open for a stopped torrent")
	}
	waitFor(t, func() bool { return r.Snapshot().Rejected == 1 })
	if n := dir.manager(A.InfoHash).PeerCount(); n != 0 {
		t.Fatalf("stopped torrent got %d peers", n)
	}
}

// A torrent stopped once its handshake was read is refused.
func TestRouterPausedMidHandshake(t *testing.T) { pausedDuring(t, 1) }

// One stopped after we answered, before the hand-off, is refused too.
func TestRouterPausedAfterHandshake(t *testing.T) { pausedDuring(t, 2) }
