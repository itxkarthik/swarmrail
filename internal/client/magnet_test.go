package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/magnet"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/udpmux"
)

// infoTorrent is a 4-piece torrent with real info bytes, so it can be
// served over BEP 9.
func infoTorrent(t *testing.T, name string) (*torrent.TorrentFile, []byte) {
	t.Helper()
	const pieceLen = 16 << 10
	payload := make([]byte, 4*pieceLen)
	rand.Read(payload)
	var hashes []byte
	for i := 0; i < len(payload); i += pieceLen {
		h := sha1.Sum(payload[i : i+pieceLen])
		hashes = append(hashes, h[:]...)
	}
	info, err := bencode.Marshal(map[string]any{
		"length": len(payload), "name": name, "piece length": pieceLen, "pieces": string(hashes),
	})
	if err != nil {
		t.Fatal(err)
	}
	tf, err := torrent.ParseInfo(info)
	if err != nil {
		t.Fatal(err)
	}
	return tf, payload
}

func seedCache(t *testing.T, dir string, tf *torrent.TorrentFile) {
	t.Helper()
	raw, err := torrent.MarshalMetainfo(tf)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(CachePath(dir, tf.InfoHash), raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestOpenMagnetNoSources(t *testing.T) {
	dir := t.TempDir()
	_, err := OpenMagnet(t.Context(), magnet.Link{InfoHash: torrent.InfoHash{1}}, TorrentConfig{OutputDir: dir}, &Shared{}, nil)
	want := "cannot fetch magnet metadata: no trackers or peers in the link, and the DHT is off"
	if err == nil || err.Error() != want {
		t.Fatalf("error = %v, want %q", err, want)
	}
	if names := dirNames(t, dir); len(names) != 0 {
		t.Fatalf("output dir has %v", names)
	}
}

func TestOpenMagnetUsesValidCache(t *testing.T) {
	dir := t.TempDir()
	tf, _ := infoTorrent(t, "cached.bin")
	tf.AnnounceTiers, tf.Announce = [][]string{{"udp://cached:1"}}, "udp://cached:1"
	tf.URLList = []string{"https://cached/ws"}
	seedCache(t, dir, tf)
	got, err := OpenMagnet(t.Context(), magnet.Link{InfoHash: tf.InfoHash}, TorrentConfig{OutputDir: dir}, &Shared{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.InfoHash != tf.InfoHash || !reflect.DeepEqual(got.AnnounceTiers, tf.AnnounceTiers) || !reflect.DeepEqual(got.URLList, tf.URLList) {
		t.Fatalf("got %+v", got)
	}
}

func TestOpenMagnetLinkTrackersReplaceCached(t *testing.T) {
	dir := t.TempDir()
	tf, _ := infoTorrent(t, "cached.bin")
	tf.AnnounceTiers, tf.Announce = [][]string{{"udp://cached:1"}}, "udp://cached:1"
	tf.URLList = []string{"https://cached/ws"}
	seedCache(t, dir, tf)
	link := magnet.Link{InfoHash: tf.InfoHash, Trackers: []string{"udp://link:1", "udp://link:2"}}
	got, err := OpenMagnet(t.Context(), link, TorrentConfig{OutputDir: dir}, &Shared{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := [][]string{{"udp://link:1"}, {"udp://link:2"}}; !reflect.DeepEqual(got.AnnounceTiers, want) || got.Announce != "udp://link:1" {
		t.Fatalf("tiers = %v announce %q, want %v", got.AnnounceTiers, got.Announce, want)
	}
	if !reflect.DeepEqual(got.URLList, tf.URLList) {
		t.Fatalf("URLList = %v, want the cached one", got.URLList)
	}
}

// seedOnLoopback starts a seeder of tf and returns its address.
func seedOnLoopback(t *testing.T, tf *torrent.TorrentFile, payload []byte) netip.AddrPort {
	t.Helper()
	seed := newSeeder(t, tf, payload, Config{Port: 0})
	seed.Start(t.Context())
	t.Cleanup(func() { seed.Close() })
	return netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), seed.Stats().Port)
}

func TestOpenMagnetIgnoresMismatchedCache(t *testing.T) {
	dir := t.TempDir()
	tf, payload := infoTorrent(t, "real.bin")
	other, _ := infoTorrent(t, "other.bin")
	raw, _ := torrent.MarshalMetainfo(other)
	if err := os.WriteFile(CachePath(dir, tf.InfoHash), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	addr := seedOnLoopback(t, tf, payload)
	got, err := OpenMagnet(t.Context(), magnet.Link{InfoHash: tf.InfoHash, Peers: []netip.AddrPort{addr}}, TorrentConfig{OutputDir: dir}, &Shared{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.InfoHash != tf.InfoHash {
		t.Fatalf("hash = %s", got.InfoHash)
	}
	if data, _ := os.ReadFile(CachePath(dir, tf.InfoHash)); !bytes.Equal(data, raw) {
		t.Fatal("the file that is not ours to change was changed")
	}
}

// eventTracker records announce events and hands out one hanging peer.
type eventTracker struct {
	mu     sync.Mutex
	events []string
	ports  []string
}

func (et *eventTracker) seen() []string {
	et.mu.Lock()
	defer et.mu.Unlock()
	return append([]string(nil), et.events...)
}

func newEventTracker(t *testing.T) (*eventTracker, string) {
	t.Helper()
	hang, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var conns sync.WaitGroup
	go func() {
		for {
			c, err := hang.Accept()
			if err != nil {
				return
			}
			conns.Go(func() { // accept, then say nothing until closed
				defer c.Close()
				buf := make([]byte, 1)
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
				}
			})
		}
	}()
	t.Cleanup(func() {
		hang.Close()
		conns.Wait()
	})
	port := hang.Addr().(*net.TCPAddr).Port
	et := &eventTracker{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/announce" { // the scrape for counts
			http.NotFound(w, r)
			return
		}
		et.mu.Lock()
		et.events = append(et.events, r.URL.Query().Get("event"))
		et.ports = append(et.ports, r.URL.Query().Get("port"))
		et.mu.Unlock()
		peers := binary.BigEndian.AppendUint16([]byte{127, 0, 0, 1}, uint16(port))
		body, _ := bencode.Marshal(map[string]any{"interval": 1800, "peers": string(peers)})
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return et, srv.URL + "/announce"
}

func TestOpenMagnetCancelLeavesNoFiles(t *testing.T) {
	dir := t.TempDir()
	et, url := newEventTracker(t)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		waitUntil(t, "started announce", func() bool { return len(et.seen()) > 0 })
		time.Sleep(50 * time.Millisecond) // let the fetch reach the hanging peer
		cancel()
	}()
	_, err := OpenMagnet(ctx, magnet.Link{InfoHash: torrent.InfoHash{2}, Trackers: []string{url}}, TorrentConfig{OutputDir: dir}, &Shared{}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if names := dirNames(t, dir); len(names) != 0 {
		t.Fatalf("output dir has %v after a cancelled fetch", names)
	}
	if got := et.seen(); !reflect.DeepEqual(got, []string{"started", "stopped"}) {
		t.Fatalf("tracker saw %q, want started then stopped", got)
	}
}

func TestOpenMagnetTimeoutSendsStopped(t *testing.T) {
	defer func(d time.Duration) { magnetFetchTimeout = d }(magnetFetchTimeout)
	magnetFetchTimeout = time.Second
	et, url := newEventTracker(t)
	_, err := OpenMagnet(t.Context(), magnet.Link{InfoHash: torrent.InfoHash{3}, Trackers: []string{url}}, TorrentConfig{OutputDir: t.TempDir()}, &Shared{}, nil)
	if err == nil || !strings.Contains(err.Error(), "no peer sent the metadata within 1s") {
		t.Fatalf("error = %v, want the timeout", err)
	}
	if got := et.seen(); !reflect.DeepEqual(got, []string{"started", "stopped"}) {
		t.Fatalf("tracker saw %q, want started then stopped", got)
	}
}

func TestMagnetEndToEnd(t *testing.T) {
	tf, payload := infoTorrent(t, "e2e.bin")
	addr := seedOnLoopback(t, tf, payload)
	dir := t.TempDir()
	link := magnet.Link{InfoHash: tf.InfoHash, Peers: []netip.AddrPort{addr}}
	var tried sync.Map
	got, err := OpenMagnet(t.Context(), link, TorrentConfig{OutputDir: dir}, &Shared{}, func(n int) { tried.Store(n, true) })
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tried.Load(1); !ok {
		t.Fatal("progress never reported a peer")
	}
	if left := dirNames(t, dir); len(left) != 0 { // the session keeps the metadata, in its own folder
		t.Fatalf("the fetch left %v in the download folder", left)
	}
	store := piece.NewMemStorage(got.Length)
	leech, err := New(t.Context(), got, Config{OutputDir: dir, Storage: store, NoSeed: true, Peers: link.Peers})
	if err != nil {
		t.Fatal(err)
	}
	defer leech.Close()
	leech.Start(t.Context())
	if err := waitDone(t, leech, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(payload))
	if _, err := store.ReadAt(buf, 0); err != nil || string(buf) != string(payload) {
		t.Fatalf("payload mismatch (err=%v)", err)
	}
}

// With -port 0 there is no port yet while fetching; announcing 0 makes many
// trackers refuse us.
func TestOpenMagnetNeverAnnouncesPortZero(t *testing.T) {
	defer func(d time.Duration) { magnetFetchTimeout = d }(magnetFetchTimeout)
	magnetFetchTimeout = 300 * time.Millisecond
	et, url := newEventTracker(t)
	OpenMagnet(t.Context(), magnet.Link{InfoHash: torrent.InfoHash{4}, Trackers: []string{url}}, TorrentConfig{OutputDir: t.TempDir()}, &Shared{Port: 0}, nil)
	et.mu.Lock()
	defer et.mu.Unlock()
	if len(et.ports) == 0 || slices.Contains(et.ports, "0") {
		t.Fatalf("announced ports %q", et.ports)
	}
}

// A metadata fetch counts against the session's download limit.
func TestMagnetFetchChargesGlobalLimit(t *testing.T) {
	tf, payload := infoTorrent(t, "limited.bin")
	link := magnet.Link{InfoHash: tf.InfoHash, Peers: []netip.AddrPort{seedOnLoopback(t, tf, payload)}}
	down := ratelimit.New(1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := OpenMagnet(ctx, link, TorrentConfig{OutputDir: t.TempDir()}, &Shared{Down: down}, nil); err != nil {
		t.Fatal(err)
	}
	if d := down.Delay(1); d < time.Duration(len(tf.Info)/2)*time.Second {
		t.Fatalf("the limit was charged only %v at 1 B/s for %d bytes", d, len(tf.Info))
	}
}

// startDHT runs a DHT node on a shared UDP endpoint on a free port until
// the test ends.
func startDHT(t *testing.T, bootstrap ...string) *dht.Server {
	t.Helper()
	ep, err := udpmux.Open(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	d, err := dht.New(dht.Config{Bootstrap: bootstrap}, ep)
	if err != nil {
		t.Fatal(err)
	}
	ep.Route(dht.IsPacket, d.HandlePacket)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{}, 2)
	go func() { ep.Run(ctx); done <- struct{}{} }()
	go func() { d.Run(ctx); done <- struct{}{} }()
	t.Cleanup(func() { cancel(); <-done; <-done })
	return d
}

// A magnet with no trackers and no peers gets its metadata through the
// DHT, from a seeder that announced itself there.
func TestMagnetThroughDHT(t *testing.T) {
	defer func(d time.Duration) { magnetFetchTimeout = d }(magnetFetchTimeout)
	magnetFetchTimeout = 10 * time.Second
	seedDHT := startDHT(t)
	leechDHT := startDHT(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(int(seedDHT.Port()))))
	waitUntil(t, "the seeder's node to hear from the leecher's", func() bool { return seedDHT.Nodes() >= 1 })

	tf, payload := infoTorrent(t, "dht.bin")
	seed := newSeeder(t, tf, payload, Config{DHT: seedDHT})
	seed.Start(t.Context())
	t.Cleanup(func() { seed.Close() })
	waitUntil(t, "the seeder's announce", func() bool {
		peers, _ := leechDHT.Peers(t.Context(), dht.ID(tf.InfoHash), 0, 0)
		return len(peers) > 0
	})

	link := magnet.Link{InfoHash: tf.InfoHash}
	got, err := OpenMagnet(t.Context(), link, TorrentConfig{OutputDir: t.TempDir()}, &Shared{DHT: leechDHT}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.InfoHash != tf.InfoHash {
		t.Fatalf("fetched %v", got.InfoHash)
	}
}

// BEP 27: a private torrent never touches the DHT, and sends no PORT.
func TestPrivateTorrentSkipsDHT(t *testing.T) {
	d := startDHT(t)
	tf, payload := infoTorrent(t, "private.bin")
	tf.Private = true
	seed := newSeeder(t, tf, payload, Config{DHT: d})
	if seed.dht() != nil || seed.peerOptions(nil).DHTPort != 0 || seed.Stats().DHT {
		t.Fatal("private torrent uses the DHT")
	}
}
