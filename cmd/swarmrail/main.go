package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"io"
	"log/slog"
	"math"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/itxkarthik/swarmrail/internal/client"
	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/magnet"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tui"
	"github.com/itxkarthik/swarmrail/internal/udpmux"
	"github.com/itxkarthik/swarmrail/internal/utp"
)

type options struct {
	torrentPath string
	tui         bool
	dht         bool
	utp         bool
	cfg         client.Config
}

// maxRate bounds -max-down and -max-up: anything above is a typo.
const maxRate = 1e12

// parseRate reads a rate in bytes per second: a decimal number with an
// optional K, M or G suffix (powers of 1000, as the TUI shows speeds) and
// an optional B, e.g. 500K or 1.5MB; 0 is unlimited.
func parseRate(s string) (int64, error) {
	num := strings.TrimSuffix(strings.ToUpper(strings.TrimSpace(s)), "B")
	mult := 1.0
	if n := len(num); n > 0 {
		if i := strings.IndexByte("KMG", num[n-1]); i >= 0 {
			mult, num = math.Pow(1000, float64(i+1)), num[:n-1]
		}
	}
	v, err := strconv.ParseFloat(num, 64)
	// Digits and one dot only: ParseFloat alone would take 1e3, Inf and NaN.
	if err != nil || strings.Trim(num, "0123456789.") != "" || v*mult > maxRate {
		return 0, fmt.Errorf("invalid rate %q: want bytes per second up to 1000G, e.g. 500K or 2M", s)
	}
	return int64(math.Round(v * mult)), nil
}

// parseFlags reads the command line; usage and errors go to out.
func parseFlags(args []string, out io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("swarmrail", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.IntVar(&o.cfg.Port, "port", 6881, "listen port for incoming connections (0 picks a free port)")
	fs.StringVar(&o.cfg.OutputDir, "output", "", "output directory (default: current directory)")
	fs.BoolVar(&o.tui, "tui", false, "terminal UI mode")
	fs.BoolVar(&o.cfg.Preallocate, "preallocate", false, "reserve the full download size on disk before starting")
	fs.Float64Var(&o.cfg.SeedRatio, "seed-ratio", 0, "stop seeding once uploaded reaches this multiple of the torrent size (0 = no limit)")
	fs.DurationVar(&o.cfg.SeedTime, "seed-time", 0, "stop seeding after this long, e.g. 2h (0 = no limit)")
	fs.BoolVar(&o.cfg.NoSeed, "no-seed", false, "exit as soon as the download completes")
	noPortMap := fs.Bool("no-portmap", false, "do not open the listen port on the router (PCP, NAT-PMP, UPnP)")
	noDHT := fs.Bool("no-dht", false, "do not use the DHT to find peers (never used on private torrents)")
	noUTP := fs.Bool("no-utp", false, "connect to peers over TCP only, not uTP")
	noLSD := fs.Bool("no-lsd", false, "do not announce on or search the local network (never used on private torrents)")
	fs.Func("encryption", "peer connection encryption (MSE): prefer, require or disable (default prefer)", func(s string) (err error) {
		o.cfg.Encryption, err = mse.ParsePolicy(s)
		return err
	})
	fs.Func("max-down", "cap the download rate in bytes per second, e.g. 500K or 2M (default: unlimited)", func(s string) (err error) {
		o.cfg.MaxDown, err = parseRate(s)
		return err
	})
	fs.Func("max-up", "cap the upload rate in bytes per second, e.g. 500K or 2M (default: unlimited)", func(s string) (err error) {
		o.cfg.MaxUp, err = parseRate(s)
		return err
	})
	fs.Usage = func() {
		fmt.Fprintln(out, "Usage: swarmrail [flags] <torrent-file|magnet-link>\n\nSeeds after downloading until Ctrl-C or a -seed-* limit.\n\nFlags:")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return o, err
		}
		return o, errUsage
	}
	switch {
	case fs.NArg() < 1:
		fs.Usage()
		return o, errUsage
	case o.cfg.Port < 0 || o.cfg.Port > 65535:
		return o, fmt.Errorf("invalid listen port %d: must be between 0 and 65535", o.cfg.Port)
	case o.cfg.SeedRatio < 0:
		return o, fmt.Errorf("-seed-ratio must not be negative, got %v", o.cfg.SeedRatio)
	case o.cfg.SeedTime < 0:
		return o, fmt.Errorf("-seed-time must not be negative, got %v", o.cfg.SeedTime)
	}
	o.cfg.PortMap, o.cfg.LSD, o.dht, o.utp = !*noPortMap, !*noLSD, !*noDHT, !*noUTP
	if dir, err := os.UserCacheDir(); err == nil && o.cfg.PortMap {
		o.cfg.PortMapKey = filepath.Join(dir, "swarmrail", "pcp.key")
	}
	o.torrentPath = fs.Arg(0)
	return o, nil
}

func run() (err error) {
	o, err := parseFlags(os.Args[1:], os.Stderr)
	if err != nil {
		return err
	}
	ctx, stop := signalNotifyContext(context.Background())
	defer stop()

	tty := isTerminal(os.Stderr)
	if !o.tui {
		var w io.Writer = os.Stderr
		if tty {
			w = lineClearer{os.Stderr}
		}
		o.cfg.Logger = slog.New(slog.NewTextHandler(w, nil))
	}
	keepState := o.cfg.Port != 0 // a random port is a new DHT node each run
	if o.cfg.Port == 0 && (o.dht || o.utp) {
		// One number for TCP and UDP, so the router maps both.
		if o.cfg.Port, err = freePort(); err != nil {
			return err
		}
	}
	// node is the DHT the shared UDP socket hands DHT datagrams to: it may
	// start after the socket (once a magnet's metadata is known) or stop
	// before it (a private torrent).
	var node atomic.Pointer[dht.Server]
	defer startUDP(ctx, &o, &node)()
	// The DHT node outlives the torrent: stopped first of the deferred, it
	// saves its state.
	var stopDHT func()
	defer func() {
		if stopDHT != nil {
			stopDHT()
		}
	}()
	isMagnet := strings.HasPrefix(o.torrentPath, "magnet:")
	if o.dht && isMagnet {
		o.cfg.DHT, stopDHT = startDHT(ctx, o.cfg, &node, keepState)
	}
	tf, peers, err := loadTorrent(ctx, o.torrentPath, o.cfg, o.dht, os.Stderr, tty)
	if err != nil {
		if ctx.Err() != nil { // Ctrl-C while fetching metadata: a clean stop
			return nil
		}
		return err
	}
	switch {
	case tf.Private && stopDHT != nil: // fetched as a magnet: BEP 27 says no DHT from here on
		stopDHT()
		o.cfg.DHT, stopDHT = nil, nil
	case o.dht && !tf.Private && o.cfg.DHT == nil:
		o.cfg.DHT, stopDHT = startDHT(ctx, o.cfg, &node, keepState)
	}
	if o.cfg.DHT == nil && !hasSources(tf, peers, o.cfg.LSD) { // the DHT it relied on did not start
		return errNoSources
	}
	o.cfg.Peers = peers
	fmt.Fprintf(os.Stderr, "Opening %s: checking any data already on disk (Ctrl-C stops)...\n", torrent.Printable(tf.Name))
	t, err := client.New(ctx, tf, o.cfg)
	if err != nil {
		if ctx.Err() != nil { // Ctrl-C during the check: a clean stop, as later on
			return nil
		}
		return err
	}
	defer func() { err = errors.Join(err, t.Close()) }()

	if o.tui {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		t.Start(ctx)
		tuiErr := tui.Run(t, cancel)
		cancel()
		return errors.Join(tuiErr, t.Wait())
	}

	t.Start(ctx)
	s := t.Stats()
	fmt.Printf("%s: %d/%d pieces on disk, listening on port %d\n", torrent.Printable(tf.Name), s.PiecesDone, s.PiecesTotal, s.Port)
	done := make(chan error, 1)
	go func() { done <- t.Wait() }()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	prev := s
	for {
		select {
		case err := <-done:
			fmt.Fprint(os.Stderr, statusOutput(tty, true, t.Stats(), prev))
			return err
		case <-tick.C:
			s := t.Stats()
			fmt.Fprint(os.Stderr, statusOutput(tty, false, s, prev))
			prev = s
		}
	}
}

// startUDP opens the listen port's shared UDP socket when the DHT or uTP
// is on, setting o.cfg.UDP and, for uTP, o.cfg.UTP: uTP datagrams go to
// the uTP socket, bencoded ones to the DHT node node holds at the time.
// Without the socket it logs why and goes on over TCP. stop closes it.
func startUDP(ctx context.Context, o *options, node *atomic.Pointer[dht.Server]) (stop func()) {
	if !o.dht && !o.utp {
		return func() {}
	}
	ep, err := udpmux.Open(o.cfg.Port, o.cfg.Logger)
	if err != nil {
		if o.cfg.Logger != nil {
			o.cfg.Logger.Warn("UDP off: cannot listen", "port", o.cfg.Port, "err", err)
		}
		return func() {}
	}
	if o.utp {
		o.cfg.UTP = utp.NewSocket(ep, ep.Port())
		ep.Route(utp.Valid, o.cfg.UTP.Handle)
	}
	ep.Route(dht.IsPacket, func(b []byte, from netip.AddrPort) {
		if n := node.Load(); n != nil {
			n.HandlePacket(b, from)
		}
	})
	o.cfg.UDP = ep
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { ep.Run(ctx); close(done) }()
	sock := o.cfg.UTP
	return func() {
		if sock != nil {
			sock.Close()
		}
		cancel()
		<-done
	}
}

// startDHT runs a DHT node on the shared UDP socket cfg.UDP, fed through
// node, until ctx ends or stop is called; stop waits for it to save its
// state, when keepState. Without the socket it returns nil.
func startDHT(ctx context.Context, cfg client.Config, node *atomic.Pointer[dht.Server], keepState bool) (_ *dht.Server, stop func()) {
	if cfg.UDP == nil {
		return nil, nil
	}
	statePath := ""
	if dir, err := os.UserCacheDir(); err == nil && keepState {
		// One file per port: two copies running on different ports are
		// different nodes and must not share an ID.
		statePath = filepath.Join(dir, "swarmrail", fmt.Sprintf("dht-%d.dat", cfg.Port))
	}
	d, err := dht.New(dht.Config{StatePath: statePath, Bootstrap: dht.DefaultBootstrap, Logger: cfg.Logger}, cfg.UDP)
	if err != nil {
		return nil, nil
	}
	node.Store(d)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { d.Run(ctx); close(done) }()
	return d, func() { cancel(); <-done; node.CompareAndSwap(d, nil) }
}

// freePort finds a port number free for both TCP and UDP. shortcut:
// another program may take it before we listen; -port then fails clearly.
func freePort() (int, error) {
	for range 20 {
		ln, err := net.Listen("tcp", ":0")
		if err != nil {
			return 0, err
		}
		port := ln.Addr().(*net.TCPAddr).Port
		pc, err := net.ListenPacket("udp", ln.Addr().String())
		ln.Close()
		if err == nil {
			pc.Close()
			return port, nil
		}
	}
	return 0, errors.New("no port free for both TCP and UDP")
}

// loadTorrent reads a .torrent file, or for a magnet link opens its cached
// metadata or fetches it, reporting progress to out. peers are the link's
// x.pe addresses. With useDHT or cfg.LSD a public torrent needs no other
// source.
func loadTorrent(ctx context.Context, arg string, cfg client.Config, useDHT bool, out io.Writer, tty bool) (_ *torrent.TorrentFile, peers []netip.AddrPort, _ error) {
	if !strings.HasPrefix(arg, "magnet:") {
		data, err := os.ReadFile(arg)
		if err != nil {
			return nil, nil, fmt.Errorf("reading torrent file: %w", err)
		}
		tf, err := torrent.Parse(data)
		if err != nil {
			return nil, nil, fmt.Errorf("parsing torrent file: %w", err)
		}
		if !hasSources(tf, nil, useDHT || cfg.LSD) {
			return nil, nil, errNoSources
		}
		return tf, nil, nil
	}
	link, err := magnet.Parse(arg)
	if err != nil {
		return nil, nil, err
	}
	name := torrent.Printable(link.Name)
	if name == "" {
		name = link.InfoHash.String()
	}
	var mu sync.Mutex
	shown := 0
	progress := func(tried int) { // workers call this concurrently
		mu.Lock()
		defer mu.Unlock()
		if tried <= shown {
			return
		}
		shown = tried
		line := fmt.Sprintf("Fetching metadata for %s: %d peers tried", name, tried)
		if tty {
			fmt.Fprint(out, "\r"+line+"\x1b[K")
		} else {
			fmt.Fprintln(out, line)
		}
	}
	tf, err := client.OpenMagnet(ctx, link, cfg, progress)
	mu.Lock()
	if tty && shown > 0 {
		fmt.Fprintln(out)
	}
	mu.Unlock()
	if err == nil && !hasSources(tf, link.Peers, useDHT || cfg.LSD) { // cached metadata without trackers
		return nil, nil, errNoSources
	}
	return tf, link.Peers, err
}

var errNoSources = errors.New("torrent has no tracker announce URL or webseed URL, and cannot use the DHT or local peer discovery")

// hasSources reports whether a download of tf can find any peer or data.
// discover says the DHT or LSD will search for peers: never for a private
// torrent (BEP 27).
func hasSources(tf *torrent.TorrentFile, peers []netip.AddrPort, discover bool) bool {
	return len(tf.AnnounceTiers) > 0 || len(tf.URLList) > 0 || len(tf.HTTPSeeds) > 0 || len(peers) > 0 || discover && !tf.Private
}

// statusOutput is what to write each second for s. On a terminal it
// redraws one status line. Elsewhere (a log file, a service) it writes a
// plain line only when the state changes, and on the final call: no escape
// codes and no line per second.
func statusOutput(tty, final bool, s, prev *client.Stats) string {
	line := progressLine(s, prev, time.Second)
	switch {
	case tty && final:
		return "\r" + line + "\x1b[K\n"
	case tty:
		return "\r" + line + "\x1b[K"
	case final || s.State != prev.State:
		return line + "\n"
	}
	return ""
}

// isTerminal reports whether f is a terminal rather than a file or pipe.
func isTerminal(f *os.File) bool {
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

// progressLine is one status line, with rates measured since prev.
func progressLine(s, prev *client.Stats, elapsed time.Duration) string {
	rate := func(now, before uint64) string {
		if now < before {
			return "0 B/s"
		}
		return humanBytes(uint64(float64(now-before)/elapsed.Seconds())) + "/s"
	}
	up := rate(s.Uploaded, prev.Uploaded)
	switch s.State {
	case client.StateDownloading:
		pct := 0.0
		if s.TotalLength > 0 {
			pct = float64(s.Completed) / float64(s.TotalLength) * 100
		}
		return fmt.Sprintf("Downloading %5.1f%%  %d/%d pieces  down %s  up %s  %d sources",
			pct, s.PiecesDone, s.PiecesTotal, rate(s.Transferred, prev.Transferred), up, len(s.Sources))
	default:
		ratio := 0.0
		if s.TotalLength > 0 {
			ratio = float64(s.Uploaded) / float64(s.TotalLength)
		}
		return fmt.Sprintf("%s  uploaded %s  ratio %.2f  up %s  %d peers", s.State, humanBytes(s.Uploaded), ratio, up, len(s.Sources))
	}
}

func humanBytes(b uint64) string {
	switch {
	case b >= 1_000_000_000:
		return fmt.Sprintf("%.1f GB", float64(b)/1e9)
	case b >= 1_000_000:
		return fmt.Sprintf("%.1f MB", float64(b)/1e6)
	case b >= 1_000:
		return fmt.Sprintf("%.0f KB", float64(b)/1e3)
	}
	return fmt.Sprintf("%d B", b)
}

// lineClearer clears the progress line before each log record, so a
// record starts at column 0 instead of after the progress text.
type lineClearer struct{ w io.Writer }

func (c lineClearer) Write(p []byte) (int, error) {
	if _, err := io.WriteString(c.w, "\r\x1b[K"); err != nil {
		return 0, err
	}
	return c.w.Write(p)
}

var signalNotifyContext = func(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
}

// errUsage reports invalid command-line arguments after usage was printed.
var errUsage = errors.New("invalid arguments")

func main() {
	if err := run(); err != nil {
		switch {
		case errors.Is(err, flag.ErrHelp):
			os.Exit(0)
		case errors.Is(err, errUsage):
			os.Exit(2)
		}
		printError(os.Stderr, err)
		os.Exit(1)
	}
}

// printError writes err for the user. Errors can quote a torrent's name,
// which is untrusted, so control characters are replaced.
func printError(w io.Writer, err error) {
	fmt.Fprintf(w, "Error: %s\n", torrent.Printable(err.Error()))
}
