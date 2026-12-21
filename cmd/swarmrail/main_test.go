package main

import (
	"context"
	"errors"
	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/client"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

func TestFlagsRejectNegativeSeedRatio(t *testing.T) {
	for _, args := range [][]string{{"-seed-ratio", "-1", "x.torrent"}, {"-seed-time", "-1s", "x.torrent"}} {
		if _, err := parseFlags(args, io.Discard); err == nil || !strings.Contains(err.Error(), "negative") {
			t.Fatalf("%v: err = %v, want a negative-value error", args, err)
		}
	}
	o, err := parseFlags([]string{"-seed-ratio", "1.5", "-seed-time", "2m", "-no-seed", "x.torrent"}, io.Discard)
	if err != nil || o.cfg.SeedRatio != 1.5 || o.cfg.SeedTime != 2*time.Minute || !o.cfg.NoSeed || o.torrentPath != "x.torrent" {
		t.Fatalf("parsed %+v, err %v", o, err)
	}
}

func TestFlagsPortMap(t *testing.T) {
	if o, err := parseFlags([]string{"x.torrent"}, io.Discard); err != nil || !o.cfg.PortMap || filepath.Base(o.cfg.PortMapKey) != "pcp.key" {
		t.Fatalf("default: PortMap %v, key %q, err %v", o.cfg.PortMap, o.cfg.PortMapKey, err)
	}
	if o, err := parseFlags([]string{"-no-portmap", "x.torrent"}, io.Discard); err != nil || o.cfg.PortMap {
		t.Fatalf("-no-portmap: PortMap %v, err %v", o.cfg.PortMap, err)
	}
}

func TestProgressLineShowsSeedingRatio(t *testing.T) {
	prev := &client.Stats{Uploaded: 1_000_000}
	s := &client.Stats{State: client.StateSeeding, TotalLength: 2_000_000, Uploaded: 3_000_000}
	got := progressLine(s, prev, time.Second)
	for _, want := range []string{"Seeding", "ratio 1.50", "up 2.0 MB/s"} {
		if !strings.Contains(got, want) {
			t.Fatalf("progressLine = %q, missing %q", got, want)
		}
	}
}

func TestLineClearerStartsRecordsOnCleanLine(t *testing.T) {
	var b strings.Builder
	if _, err := (lineClearer{&b}).Write([]byte("level=WARN\n")); err != nil {
		t.Fatal(err)
	}
	if got := b.String(); got != "\r\x1b[Klevel=WARN\n" {
		t.Fatalf("wrote %q", got)
	}
}

// Off a terminal (a log file, a service) there are no escape codes and no
// line per second: only state changes and the final line are written.
func TestStatusOutputOffTerminal(t *testing.T) {
	down := &client.Stats{State: client.StateDownloading, TotalLength: 100}
	seed := &client.Stats{State: client.StateSeeding, TotalLength: 100}
	if got := statusOutput(false, false, down, down); got != "" {
		t.Fatalf("unchanged state wrote %q", got)
	}
	for _, got := range []string{statusOutput(false, false, seed, down), statusOutput(false, true, seed, seed)} {
		if !strings.HasPrefix(got, "Seeding") || !strings.HasSuffix(got, "\n") || strings.ContainsAny(got, "\r\x1b") {
			t.Fatalf("off-terminal line = %q", got)
		}
	}
	if got := statusOutput(true, false, down, down); !strings.HasPrefix(got, "\r") || !strings.HasSuffix(got, "\x1b[K") {
		t.Fatalf("terminal redraw = %q", got)
	}
}

// Test helpers (httptest servers, *testing.T) must not ship in the binary.
func TestBinaryDoesNotLinkTestingPackages(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for _, dep := range strings.Fields(string(out)) {
		if dep == "testing" || dep == "net/http/httptest" {
			t.Errorf("swarmrail links %s", dep)
		}
	}
}

// Ctrl-C while the payload is being opened and checked is a clean stop, not
// "Error: context canceled" with exit status 1.
// A torrent with no tracker relies on the DHT; when the DHT cannot listen,
// run says so rather than wait forever with no source.
func TestRunTrackerlessWithoutDHTFails(t *testing.T) {
	taken, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		t.Skip(err)
	}
	defer taken.Close()
	port := taken.LocalAddr().(*net.UDPAddr).Port
	dir := t.TempDir()
	data, err := bencode.Marshal(map[string]any{
		"info": map[string]any{"name": "x.bin", "length": int64(4), "piece length": int64(4),
			"pieces": string(make([]byte, 20))},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "x.torrent")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	oldArgs := os.Args
	t.Cleanup(func() { os.Args = oldArgs })
	os.Args = []string{"swarmrail", "-output", dir, "-port", strconv.Itoa(port), "-no-portmap", "-no-lsd", path}
	if err := run(); !errors.Is(err, errNoSources) {
		t.Fatalf("run = %v, want %v", err, errNoSources)
	}
}

// LSD alone is a source: a trackerless public torrent with -no-dht may
// still find a seeder on the LAN.
func TestRunTrackerlessWithLSDStarts(t *testing.T) {
	dir := t.TempDir()
	data, err := bencode.Marshal(map[string]any{
		"info": map[string]any{"name": "x.bin", "length": int64(4), "piece length": int64(4),
			"pieces": string(make([]byte, 20))},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "x.torrent")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	oldArgs, oldNotify := os.Args, signalNotifyContext
	t.Cleanup(func() { os.Args, signalNotifyContext = oldArgs, oldNotify })
	os.Args = []string{"swarmrail", "-output", dir, "-port", "0", "-no-dht", "-no-portmap", path}
	signalNotifyContext = func(parent context.Context) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(parent)
		time.AfterFunc(300*time.Millisecond, cancel) // later than the source checks, so their error would show
		return ctx, cancel
	}
	if err := run(); err != nil {
		t.Fatalf("run = %v, want a start", err)
	}
}

func TestRunCtrlCDuringCheckIsClean(t *testing.T) {
	dir := t.TempDir()
	data, err := bencode.Marshal(map[string]any{
		"announce": "http://127.0.0.1:1/announce",
		"info": map[string]any{"name": "x.bin", "length": int64(4), "piece length": int64(4),
			"pieces": string(make([]byte, 20))},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "x.torrent")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	oldArgs, oldNotify := os.Args, signalNotifyContext
	t.Cleanup(func() { os.Args, signalNotifyContext = oldArgs, oldNotify })
	os.Args = []string{"swarmrail", "-output", dir, "-port", "0", "-no-dht", "-no-portmap", path}
	signalNotifyContext = func(parent context.Context) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(parent)
		cancel() // Ctrl-C before the check finishes
		return ctx, cancel
	}
	if err := run(); err != nil {
		t.Fatalf("run after Ctrl-C = %v, want nil", err)
	}
}

// With the DHT a public torrent needs no tracker; a private one always
// does (BEP 27), and so does any torrent with -no-dht.
func TestHasSourcesDHT(t *testing.T) {
	public, private := &torrent.TorrentFile{}, &torrent.TorrentFile{Private: true}
	if !hasSources(public, nil, true) || hasSources(public, nil, false) || hasSources(private, nil, true) {
		t.Fatal("DHT sources misjudged")
	}
}

func TestParseRate(t *testing.T) {
	for in, want := range map[string]int64{
		"0": 0, "1500": 1500, "500K": 500_000, "500k": 500_000, "500KB": 500_000,
		"2M": 2_000_000, "1.5MB": 1_500_000, "1G": 1_000_000_000, " 3m ": 3_000_000,
	} {
		if got, err := parseRate(in); err != nil || got != want {
			t.Errorf("%q: %d (err %v), want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "-1", "fast", "2X", "1e3", "K", "NaN", "Inf", "99999999999G"} {
		if got, err := parseRate(in); err == nil {
			t.Errorf("%q: accepted as %d", in, got)
		}
	}
}

func TestFlagsRateLimits(t *testing.T) {
	o, err := parseFlags([]string{"-max-down", "2M", "-max-up", "500K", "x.torrent"}, io.Discard)
	if err != nil || o.cfg.MaxDown != 2_000_000 || o.cfg.MaxUp != 500_000 {
		t.Fatalf("limits %d/%d, err %v", o.cfg.MaxDown, o.cfg.MaxUp, err)
	}
	if _, err := parseFlags([]string{"-max-down", "lots", "x.torrent"}, io.Discard); err == nil {
		t.Fatal("bad -max-down accepted")
	}
}

func TestFlagsEncryption(t *testing.T) {
	if o, err := parseFlags([]string{"x.torrent"}, io.Discard); err != nil || o.cfg.Encryption != mse.Prefer {
		t.Fatalf("default: %v, err %v", o.cfg.Encryption, err)
	}
	if o, err := parseFlags([]string{"-encryption", "require", "x.torrent"}, io.Discard); err != nil || o.cfg.Encryption != mse.Require {
		t.Fatalf("require: %v, err %v", o.cfg.Encryption, err)
	}
	if _, err := parseFlags([]string{"-encryption", "maybe", "x.torrent"}, io.Discard); err == nil {
		t.Fatal("bad -encryption accepted")
	}
}

func TestFlagsLSD(t *testing.T) {
	if o, err := parseFlags([]string{"x.torrent"}, io.Discard); err != nil || !o.cfg.LSD {
		t.Fatalf("default: LSD %v, err %v", o.cfg.LSD, err)
	}
	if o, err := parseFlags([]string{"-no-lsd", "x.torrent"}, io.Discard); err != nil || o.cfg.LSD {
		t.Fatalf("-no-lsd: LSD %v, err %v", o.cfg.LSD, err)
	}
}

func TestFlagsDHT(t *testing.T) {
	if o, err := parseFlags([]string{"x.torrent"}, io.Discard); err != nil || !o.dht {
		t.Fatalf("default: dht %v, err %v", o.dht, err)
	}
	if o, err := parseFlags([]string{"-no-dht", "x.torrent"}, io.Discard); err != nil || o.dht {
		t.Fatalf("-no-dht: dht %v, err %v", o.dht, err)
	}
}

func TestLoadTorrentMagnet(t *testing.T) {
	cfg := client.Config{OutputDir: t.TempDir()}
	_, _, err := loadTorrent(t.Context(), "magnet:?xt=urn:btih:"+strings.Repeat("ab", 20), cfg, false, io.Discard, false)
	if err == nil || !strings.Contains(err.Error(), "the DHT is off") {
		t.Fatalf("magnet without sources: %v", err)
	}
	if _, _, err := loadTorrent(t.Context(), "magnet:?dn=x", cfg, false, io.Discard, false); err == nil || !strings.Contains(err.Error(), "info hash") {
		t.Fatalf("magnet without a hash: %v", err)
	}
	_, _, err = loadTorrent(t.Context(), filepath.Join(t.TempDir(), "missing.torrent"), cfg, false, io.Discard, false)
	if err == nil || !strings.Contains(err.Error(), "reading torrent file") {
		t.Fatalf("missing file: %v", err)
	}
}

func TestUsageMentionsMagnet(t *testing.T) {
	var out strings.Builder
	parseFlags(nil, &out)
	if !strings.Contains(out.String(), "Usage: swarmrail [flags] <torrent-file|magnet-link>") {
		t.Fatalf("usage = %q", out.String())
	}
}

func TestLoadTorrentMagnetKeepsLinkPeers(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // no fetch: only the parse result matters
	_, peers, _ := loadTorrent(ctx, "magnet:?xt=urn:btih:"+strings.Repeat("ab", 20)+"&x.pe=127.0.0.1:1", client.Config{OutputDir: t.TempDir()}, false, io.Discard, false)
	if len(peers) != 1 || peers[0].String() != "127.0.0.1:1" {
		t.Fatalf("peers = %v", peers)
	}
}

// A cached magnet whose metadata has no trackers, opened from a link with
// no tr= or x.pe=, has no way to find peers: fail instead of waiting forever.
func TestLoadTorrentCachedMagnetWithoutSources(t *testing.T) {
	dir := t.TempDir()
	info, err := bencode.Marshal(map[string]any{"length": 1, "name": "a", "piece length": 16384, "pieces": strings.Repeat("x", 20)})
	if err != nil {
		t.Fatal(err)
	}
	tf, err := torrent.ParseInfo(info)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := torrent.MarshalMetainfo(tf)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(client.CachePath(dir, tf.InfoHash), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, err = loadTorrent(t.Context(), "magnet:?xt=urn:btih:"+tf.InfoHash.String(), client.Config{OutputDir: dir}, false, io.Discard, false)
	if err == nil || !strings.Contains(err.Error(), "no tracker") {
		t.Fatalf("err = %v, want the no-tracker error", err)
	}
}

// Errors can carry a torrent's raw name; printing them must not let escape
// codes in it reach the terminal.
func TestPrintErrorStripsControlCharacters(t *testing.T) {
	var out strings.Builder
	printError(&out, errors.New("payload \"x\x1b[2J\" is already there"))
	if strings.ContainsRune(out.String(), '\x1b') || !strings.HasPrefix(out.String(), "Error: ") {
		t.Fatalf("printed %q", out.String())
	}
}

// -port 0 gives the listener and the DHT one port number, so the router
// can map both.
func TestFreePortServesTCPAndUDP(t *testing.T) {
	port, err := freePort()
	if err != nil {
		t.Fatal(err)
	}
	addr := net.JoinHostPort("", strconv.Itoa(port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("TCP %d: %v", port, err)
	}
	defer ln.Close()
	pc, err := net.ListenPacket("udp", addr)
	if err != nil {
		t.Fatalf("UDP %d: %v", port, err)
	}
	pc.Close()
}

func TestFlagsUTP(t *testing.T) {
	if o, err := parseFlags([]string{"x.torrent"}, io.Discard); err != nil || !o.utp {
		t.Fatalf("uTP off by default (err %v)", err)
	}
	if o, err := parseFlags([]string{"-no-utp", "x.torrent"}, io.Discard); err != nil || o.utp {
		t.Fatalf("-no-utp left uTP on (err %v)", err)
	}
	for _, c := range []struct {
		args         []string
		udp, utpSock bool
	}{
		{[]string{"-port", "0", "x.torrent"}, true, true},
		{[]string{"-port", "0", "-no-utp", "x.torrent"}, true, false},
		{[]string{"-port", "0", "-no-utp", "-no-dht", "x.torrent"}, false, false},
	} {
		o, err := parseFlags(c.args, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		var node atomic.Pointer[dht.Server]
		stop := startUDP(t.Context(), &o, &node)
		if (o.cfg.UDP != nil) != c.udp || (o.cfg.UTP != nil) != c.utpSock {
			t.Errorf("%v: UDP endpoint %v, uTP socket %v", c.args, o.cfg.UDP != nil, o.cfg.UTP != nil)
		}
		stop()
	}
}
