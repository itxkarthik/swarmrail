package main

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/client"
	"github.com/itxkarthik/swarmrail/internal/mse"
)

func TestFlagsRejectNegativeSeedRatio(t *testing.T) {
	for _, args := range [][]string{{"-seed-ratio", "-1", "x.torrent"}, {"-seed-time", "-1s", "x.torrent"}} {
		if _, err := parseFlags(args, io.Discard); err == nil || !strings.Contains(err.Error(), "negative") {
			t.Fatalf("%v: err = %v, want a negative-value error", args, err)
		}
	}
	o, err := parseFlags([]string{"-seed-ratio", "1.5", "-seed-time", "2m", "-no-seed", "x.torrent"}, io.Discard)
	if err != nil || o.cfg.SeedRatio != 1.5 || o.cfg.SeedTime != 2*time.Minute || !o.cfg.NoSeed || !slices.Equal(o.sources, []string{"x.torrent"}) {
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

func TestSummaryLine(t *testing.T) {
	st := func(down, up uint64) *client.Stats { return &client.Stats{Transferred: down, Uploaded: up} }
	prev := []client.Entry{{State: client.StateDownloading, Stats: st(0, 1_000_000)}, {State: client.StateSeeding, Stats: st(0, 0)}}
	list := []client.Entry{{State: client.StateDownloading, Stats: st(500_000, 1_000_000)}, {State: client.StateSeeding, Stats: st(0, 2_000_000)},
		{State: client.StateQueued}, {State: client.StatePaused}}
	if got, want := summaryLine(list, prev, time.Second), "2 active · 1 queued · ↓ 500 KB/s · ↑ 2.0 MB/s"; got != want {
		t.Fatalf("summaryLine = %q, want %q", got, want)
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
// line per second: only a line per torrent state change.
func TestStateLinesOffTerminal(t *testing.T) {
	a, b := client.ID{1}, client.ID{2}
	states := map[client.ID]client.State{}
	got := stateLines([]client.Entry{{ID: a, Name: "a", State: client.StateDownloading}, {ID: b, Name: "b\x1b[2J", State: client.StateQueued}}, states)
	if len(got) != 2 || got[0] != "a: Downloading" || strings.ContainsRune(got[1], '\x1b') {
		t.Fatalf("first lines %q", got)
	}
	got = stateLines([]client.Entry{{ID: a, Name: "a", State: client.StateDownloading}, {ID: b, Name: "b", State: client.StateError, Err: errors.New("disk full")}}, states)
	if len(got) != 1 || got[0] != "b: Error: disk full" {
		t.Fatalf("after one change %q", got)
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
	isolate(t)
	os.Args = []string{"swarmrail", "-output", dir, "-port", strconv.Itoa(port), "-no-portmap", "-no-lsd", path}
	if err := run(); !errors.Is(err, client.ErrNoSources) {
		t.Fatalf("run = %v, want %v", err, client.ErrNoSources)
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
	isolate(t)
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
	isolate(t)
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

func TestUsageMentionsMagnet(t *testing.T) {
	var out strings.Builder
	parseFlags([]string{"-h"}, &out)
	if !strings.Contains(out.String(), "Usage: swarmrail [flags] [torrent-file|magnet-link ...]") {
		t.Fatalf("usage = %q", out.String())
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

func TestFlagsUTP(t *testing.T) {
	if o, err := parseFlags([]string{"x.torrent"}, io.Discard); err != nil || !o.utp {
		t.Fatalf("uTP off by default (err %v)", err)
	}
	if o, err := parseFlags([]string{"-no-utp", "x.torrent"}, io.Discard); err != nil || o.utp {
		t.Fatalf("-no-utp left uTP on (err %v)", err)
	}
}

// isolate gives run a state directory of the test's own.
func isolate(t *testing.T) string {
	t.Helper()
	dir, old := t.TempDir(), userConfigDir
	userConfigDir = func() (string, error) { return dir, nil }
	t.Cleanup(func() { userConfigDir = old })
	return dir
}

// Only the flags typed on the command line replace saved settings; a
// first run takes every flag's value.
func TestParseFlagsVisited(t *testing.T) {
	o, err := parseFlags([]string{"-max-seeds", "2", "-no-dht", "-output", "/dl", "a.torrent", "b.torrent"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	saved := client.Settings{Port: 7000, MaxSeeds: 9, MaxDownloads: 4, SaveDir: "/x", DHT: true, LSD: true, UTP: true, Encryption: "require", MaxUp: 5}
	want := saved
	want.MaxSeeds, want.DHT, want.SaveDir = 2, false, "/dl"
	if got := o.merge(saved, true); got != want {
		t.Fatalf("over saved settings: %+v\nwant %+v", got, want)
	}
	first := o.merge(client.Settings{}, false)
	if first.Port != 6881 || first.MaxDownloads != 3 || first.MaxSeeds != 2 || first.DHT || !first.UTP || !first.LSD ||
		!first.PortMap || first.Encryption != "prefer" || first.SaveDir != "/dl" {
		t.Fatalf("first run: %+v", first)
	}
	if !slices.Equal(o.sources, []string{"a.torrent", "b.torrent"}) {
		t.Fatalf("sources %v", o.sources)
	}
}

func TestDefaultSaveDir(t *testing.T) {
	home := t.TempDir()
	wd, _ := os.Getwd()
	if got := defaultSaveDir(home); got != wd {
		t.Fatalf("no Downloads folder: %q, want the current directory %q", got, wd)
	}
	os.Mkdir(filepath.Join(home, "Downloads"), 0o755)
	if got := defaultSaveDir(home); got != filepath.Join(home, "Downloads") {
		t.Fatalf("with Downloads: %q", got)
	}
}

func TestLockedMessage(t *testing.T) {
	dir := isolate(t)
	s, err := client.NewSession(t.Context(), client.SessionConfig{StateDir: filepath.Join(dir, "swarmrail")})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	oldArgs := os.Args
	t.Cleanup(func() { os.Args = oldArgs })
	os.Args = []string{"swarmrail", "-port", "0", "-no-portmap", "-no-dht", "-no-lsd"}
	var out strings.Builder
	if code := report(&out, run()); code != 1 || out.String() != "SwarmRail is already running; add it from the TUI\n" {
		t.Fatalf("exit %d, printed %q", code, out.String())
	}
}

type fakeLister struct{ lists [][]client.Entry }

func (f *fakeLister) List() []client.Entry {
	l := f.lists[0]
	if len(f.lists) > 1 {
		f.lists = f.lists[1:]
	}
	return l
}

// With -no-seed the command exits once its own torrents are downloaded;
// torrents restored from earlier runs do not hold it open.
func TestNoSeedExitsForOwnSources(t *testing.T) {
	own, restored := client.ID{1}, client.ID{2}
	full := &client.Stats{PiecesDone: 4, PiecesTotal: 4}
	half := &client.Stats{PiecesDone: 2, PiecesTotal: 4}
	f := &fakeLister{lists: [][]client.Entry{
		{{ID: own, State: client.StateDownloading, Stats: half}, {ID: restored, State: client.StateDownloading, Stats: half}},
		{{ID: own, State: client.StateFinished, Stats: full}, {ID: restored, State: client.StateDownloading, Stats: half}},
	}}
	tick := make(chan time.Time)
	done := make(chan error, 1)
	go func() { done <- watch(t.Context(), f, []client.ID{own}, true, io.Discard, false, tick) }()
	select {
	case err := <-done:
		t.Fatalf("returned while its torrent was downloading: %v", err)
	case tick <- time.Now():
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not exit once its torrent finished")
	}
	failed := &fakeLister{lists: [][]client.Entry{{{ID: own, Name: "x", State: client.StateError, Err: errors.New("disk full")}}}}
	if err := watch(t.Context(), failed, []client.ID{own}, true, io.Discard, false, nil); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("own torrent failed: %v", err)
	}
}
