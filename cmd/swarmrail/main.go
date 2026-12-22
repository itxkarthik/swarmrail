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
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/itxkarthik/swarmrail/internal/client"
	"github.com/itxkarthik/swarmrail/internal/magnet"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tui"
)

type options struct {
	torrentPath string
	tui         bool
	dht         bool
	utp         bool
	cfg         config
}

// config is what the flags set, for the session and its torrent.
type config struct {
	OutputDir      string
	Port           int
	Preallocate    bool
	SeedRatio      float64
	SeedTime       time.Duration
	NoSeed         bool
	MaxDown, MaxUp int64
	Encryption     mse.Policy
	PortMap        bool
	PortMapKey     string
	LSD            bool
	Logger         *slog.Logger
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
	dhtState := ""
	if dir, err := os.UserCacheDir(); err == nil && o.cfg.Port != 0 {
		// One file per port: two copies running on different ports are
		// different nodes and must not share an ID. A random port is a new
		// node each run.
		dhtState = filepath.Join(dir, "swarmrail", fmt.Sprintf("dht-%d.dat", o.cfg.Port))
	}
	ctx, cancel := context.WithCancel(ctx) // the TUI's quit
	defer cancel()
	s, err := client.NewSession(ctx, client.SessionConfig{
		Port: o.cfg.Port, Encryption: o.cfg.Encryption, DHT: o.dht, LSD: o.cfg.LSD, UTP: o.utp,
		PortMap: o.cfg.PortMap, PortMapKey: o.cfg.PortMapKey, DHTState: dhtState,
		MaxDown: o.cfg.MaxDown, MaxUp: o.cfg.MaxUp, Logger: o.cfg.Logger,
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	tf, peers, err := loadTorrent(ctx, o.torrentPath, s, o.cfg.OutputDir, o.dht || o.cfg.LSD, os.Stderr, tty)
	if err != nil {
		if ctx.Err() != nil { // Ctrl-C while fetching metadata: a clean stop
			return nil
		}
		return err
	}
	if !s.UsesDHT() && !hasSources(tf, peers, o.cfg.LSD) { // the DHT it relied on did not start
		return errNoSources
	}
	fmt.Fprintf(os.Stderr, "Opening %s: checking any data already on disk (Ctrl-C stops)...\n", torrent.Printable(tf.Name))
	id, err := s.AddTorrent(ctx, tf, client.TorrentConfig{
		OutputDir: o.cfg.OutputDir, Preallocate: o.cfg.Preallocate,
		SeedRatio: o.cfg.SeedRatio, SeedTime: o.cfg.SeedTime, NoSeed: o.cfg.NoSeed, Peers: peers,
	})
	if err != nil {
		if ctx.Err() != nil { // Ctrl-C during the check: a clean stop, as later on
			return nil
		}
		return err
	}
	stats := func() *client.Stats { st, _ := s.Torrent(id); return st }

	if o.tui {
		tuiErr := tui.Run(sessionTorrent{s, id}, cancel)
		cancel()
		return errors.Join(tuiErr, s.Wait(id))
	}

	st := stats()
	fmt.Printf("%s: %d/%d pieces on disk, listening on port %d\n", torrent.Printable(tf.Name), st.PiecesDone, st.PiecesTotal, st.Port)
	done := make(chan error, 1)
	go func() { done <- s.Wait(id) }()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	prev := st
	for {
		select {
		case err := <-done:
			fmt.Fprint(os.Stderr, statusOutput(tty, true, stats(), prev))
			return err
		case <-tick.C:
			st := stats()
			fmt.Fprint(os.Stderr, statusOutput(tty, false, st, prev))
			prev = st
		}
	}
}

// sessionTorrent is the TUI's view of the session's one torrent; the
// speed limits it changes are the session's.
type sessionTorrent struct {
	s  *client.Session
	id client.ID
}

func (a sessionTorrent) Stats() *client.Stats {
	st, _ := a.s.Torrent(a.id)
	return st
}

func (a sessionTorrent) Reannounce() (time.Duration, bool) { return a.s.Reannounce(a.id) }
func (a sessionTorrent) Limits() (down, up int64)          { return a.s.GlobalLimits() }
func (a sessionTorrent) SetLimits(down, up int64)          { a.s.SetGlobalLimits(down, up) }

// loadTorrent reads a .torrent file, or for a magnet link opens its cached
// metadata in dir or fetches it through s, reporting progress to out.
// peers are the link's x.pe addresses. With discover (the DHT or LSD) a
// public torrent needs no other source.
func loadTorrent(ctx context.Context, arg string, s *client.Session, dir string, discover bool, out io.Writer, tty bool) (_ *torrent.TorrentFile, peers []netip.AddrPort, _ error) {
	if !strings.HasPrefix(arg, "magnet:") {
		data, err := os.ReadFile(arg)
		if err != nil {
			return nil, nil, fmt.Errorf("reading torrent file: %w", err)
		}
		tf, err := torrent.Parse(data)
		if err != nil {
			return nil, nil, fmt.Errorf("parsing torrent file: %w", err)
		}
		if !hasSources(tf, nil, discover) {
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
	tf, err := s.OpenMagnet(ctx, link, client.TorrentConfig{OutputDir: dir}, progress)
	mu.Lock()
	if tty && shown > 0 {
		fmt.Fprintln(out)
	}
	mu.Unlock()
	if err == nil && !hasSources(tf, link.Peers, discover) { // cached metadata without trackers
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
