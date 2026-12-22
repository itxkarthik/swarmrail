package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/itxkarthik/swarmrail/internal/client"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tui"
)

type options struct {
	sources                []string
	tui                    bool
	dht                    bool
	utp                    bool
	giveUpAfter            time.Duration
	maxDownloads, maxSeeds int
	cfg                    config
	set                    map[string]bool // the flags given on the command line
}

// config is what the flags set, for the session and this command's
// torrents.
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
	o := options{set: map[string]bool{}}
	fs := flag.NewFlagSet("swarmrail", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.IntVar(&o.cfg.Port, "port", 6881, "listen port for incoming connections (0 picks a free port each run)")
	fs.StringVar(&o.cfg.OutputDir, "output", "", "default folder for downloads (first run: ~/Downloads, else the current directory)")
	fs.BoolVar(&o.tui, "tui", false, "terminal UI mode")
	fs.BoolVar(&o.cfg.Preallocate, "preallocate", false, "reserve the full download size on disk before starting")
	fs.Float64Var(&o.cfg.SeedRatio, "seed-ratio", 0, "stop seeding once uploaded reaches this multiple of the torrent size (0 = no limit)")
	fs.DurationVar(&o.cfg.SeedTime, "seed-time", 0, "stop seeding after this long, e.g. 2h (0 = no limit)")
	fs.BoolVar(&o.cfg.NoSeed, "no-seed", false, "do not seed this command's torrents, and exit once they are downloaded; without a torrent, exit once the session's are")
	fs.DurationVar(&o.giveUpAfter, "give-up-after", 0, "with -no-seed, exit with an error if the downloads take longer than this, e.g. 2h, not counting the check of data already on disk (0 = no limit)")
	fs.IntVar(&o.maxDownloads, "max-downloads", 3, "torrents downloading at once (0 = no limit)")
	fs.IntVar(&o.maxSeeds, "max-seeds", 5, "torrents seeding at once (0 = no limit)")
	noPortMap := fs.Bool("no-portmap", false, "do not open the listen port on the router (PCP, NAT-PMP, UPnP)")
	noDHT := fs.Bool("no-dht", false, "do not use the DHT to find peers (never used on private torrents)")
	noUTP := fs.Bool("no-utp", false, "connect to peers over TCP only, not uTP")
	noLSD := fs.Bool("no-lsd", false, "do not announce on or search the local network (never used on private torrents)")
	fs.Func("encryption", "peer connection encryption (MSE): prefer, require or disable (default prefer)", func(s string) (err error) {
		o.cfg.Encryption, err = mse.ParsePolicy(s)
		return err
	})
	fs.Func("max-down", "cap the total download rate in bytes per second, e.g. 500K or 2M (default: unlimited)", func(s string) (err error) {
		o.cfg.MaxDown, err = parseRate(s)
		return err
	})
	fs.Func("max-up", "cap the total upload rate in bytes per second, e.g. 500K or 2M (default: unlimited)", func(s string) (err error) {
		o.cfg.MaxUp, err = parseRate(s)
		return err
	})
	fs.Usage = func() {
		fmt.Fprint(out, "Usage: swarmrail [flags] [torrent-file|magnet-link ...]\n\n"+
			"Adds the torrents given to the session and runs every torrent in it until Ctrl-C.\n"+
			"The session, its queue and the settings below keep across runs; a setting\n"+
			"given on the command line replaces the saved one.\n\nFlags:\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return o, err
		}
		return o, errUsage
	}
	switch {
	case o.cfg.Port < 0 || o.cfg.Port > 65535:
		return o, fmt.Errorf("invalid listen port %d: must be between 0 and 65535", o.cfg.Port)
	case o.cfg.SeedRatio < 0:
		return o, fmt.Errorf("-seed-ratio must not be negative, got %v", o.cfg.SeedRatio)
	case o.cfg.SeedTime < 0:
		return o, fmt.Errorf("-seed-time must not be negative, got %v", o.cfg.SeedTime)
	case o.giveUpAfter < 0:
		return o, fmt.Errorf("-give-up-after must not be negative, got %v", o.giveUpAfter)
	case o.giveUpAfter > 0 && (!o.cfg.NoSeed || o.tui):
		return o, errors.New("-give-up-after needs -no-seed, without -tui")
	case o.maxDownloads < 0 || o.maxSeeds < 0:
		return o, errors.New("-max-downloads and -max-seeds must not be negative")
	}
	if o.cfg.OutputDir != "" {
		abs, err := filepath.Abs(o.cfg.OutputDir)
		if err != nil {
			return o, err
		}
		o.cfg.OutputDir = abs
	}
	o.cfg.PortMap, o.cfg.LSD, o.dht, o.utp = !*noPortMap, !*noLSD, !*noDHT, !*noUTP
	if dir, err := os.UserCacheDir(); err == nil && o.cfg.PortMap {
		o.cfg.PortMapKey = filepath.Join(dir, "swarmrail", "pcp.key")
	}
	fs.Visit(func(f *flag.Flag) { o.set[f.Name] = true })
	o.sources = fs.Args()
	for _, src := range o.sources {
		if strings.HasPrefix(src, "-") { // parsing stopped at the first torrent
			return o, fmt.Errorf("%s comes after a torrent: put flags first (a file of that name is ./%s)", src, src)
		}
	}
	return o, nil
}

// merge is the session's settings: the saved ones (ok: there were some)
// with the flags given on this command line over them, or on a first run
// every flag's value, defaults included.
func (o options) merge(saved client.Settings, ok bool) client.Settings {
	flags := client.Settings{MaxDown: o.cfg.MaxDown, MaxUp: o.cfg.MaxUp, MaxDownloads: o.maxDownloads, MaxSeeds: o.maxSeeds,
		SaveDir: o.cfg.OutputDir, Port: o.cfg.Port, Encryption: o.cfg.Encryption.String(),
		DHT: o.dht, LSD: o.cfg.LSD, UTP: o.utp, PortMap: o.cfg.PortMap}
	st := flags
	if ok {
		st = saved
		for name := range o.set {
			switch name {
			case "max-down":
				st.MaxDown = flags.MaxDown
			case "max-up":
				st.MaxUp = flags.MaxUp
			case "max-downloads":
				st.MaxDownloads = flags.MaxDownloads
			case "max-seeds":
				st.MaxSeeds = flags.MaxSeeds
			case "output":
				st.SaveDir = flags.SaveDir
			case "port":
				st.Port = flags.Port
			case "encryption":
				st.Encryption = flags.Encryption
			case "no-dht":
				st.DHT = flags.DHT
			case "no-lsd":
				st.LSD = flags.LSD
			case "no-utp":
				st.UTP = flags.UTP
			case "no-portmap":
				st.PortMap = flags.PortMap
			}
		}
	}
	if st.SaveDir == "" {
		home, _ := os.UserHomeDir()
		st.SaveDir = defaultSaveDir(home)
	}
	return st
}

// defaultSaveDir is home's Downloads folder if it has one, else the
// current directory.
func defaultSaveDir(home string) string {
	if home != "" {
		d := filepath.Join(home, "Downloads")
		if fi, err := os.Stat(d); err == nil && fi.IsDir() {
			return d
		}
	}
	if wd, err := os.Getwd(); err == nil {
		return wd
	}
	return "."
}

// userConfigDir is where the session's state directory lives; tests
// replace it.
var userConfigDir = os.UserConfigDir

// stateDir is the session's state directory, created if missing.
func stateDir() (string, error) {
	dir, err := userConfigDir()
	if err != nil {
		return "", err
	}
	dir = filepath.Join(dir, "swarmrail")
	return dir, os.MkdirAll(dir, 0o700)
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
	dir, err := stateDir()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Warning: this session will not be kept: %s\n", torrent.Printable(err.Error()))
		dir = ""
	}
	ctx, cancel := context.WithCancel(ctx) // the TUI's quit
	defer cancel()
	s, err := client.NewSession(ctx, client.SessionConfig{StateDir: dir, Merge: o.merge,
		PortMapKey: o.cfg.PortMapKey, Logger: o.cfg.Logger})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	defaults := client.TorrentConfig{OutputDir: s.Settings().SaveDir, Preallocate: o.cfg.Preallocate,
		SeedRatio: o.cfg.SeedRatio, SeedTime: o.cfg.SeedTime, NoSeed: o.cfg.NoSeed}
	var own []client.ID
	var failed []error
	for _, src := range o.sources {
		fmt.Fprintf(os.Stderr, "Adding %s: checking any data already on disk (Ctrl-C stops)...\n", client.SourceName(src))
		id, err := s.Add(ctx, src, defaults)
		switch {
		case errors.Is(err, client.ErrExists):
			fmt.Fprintf(os.Stderr, "%s is already in the session\n", client.SourceName(src))
			if err := o.applyToExisting(s, id); err != nil {
				return err
			}
		case err != nil && ctx.Err() != nil: // Ctrl-C during the check: a clean stop
			return errors.Join(failed...)
		case err != nil:
			failed = append(failed, fmt.Errorf("%s: %w", client.SourceName(src), err))
			continue
		}
		own = append(own, id)
		if o.cfg.NoSeed { // the command ends with these: they do not wait behind older ones
			if err := s.RunNow(id); err != nil {
				return err
			}
		}
	}
	if len(failed) > 0 {
		if !o.tui && len(s.List()) == 0 {
			return errors.Join(failed...) // nothing to run
		}
		for _, err := range failed {
			printError(os.Stderr, err)
		}
		defer func() { err = errors.Join(append(failed, err)...) }()
	}
	if o.tui {
		return tui.Run(s, defaults, cancel)
	}
	if len(o.sources) == 0 {
		own = unfinished(s.List())
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	if o.giveUpAfter > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeoutCause(ctx, o.giveUpAfter, fmt.Errorf("%w after %v; run it again to go on", errGaveUp, o.giveUpAfter))
		defer stop()
	}
	return watch(ctx, s, own, o.cfg.NoSeed, os.Stderr, tty, tick.C)
}

var errGaveUp = errors.New("downloads unfinished: gave up")

// applyToExisting gives torrent id, added earlier, this command's seed
// flags, if any were typed, and says which flags cannot apply.
func (o options) applyToExisting(s *client.Session, id client.ID) error {
	if o.set["output"] || o.set["preallocate"] {
		fmt.Fprintln(os.Stderr, "It keeps its folder: --output and --preallocate only apply to torrents being added")
	}
	if !o.set["seed-ratio"] && !o.set["seed-time"] && !o.set["no-seed"] {
		return nil
	}
	return s.SetSeedLimits(id, o.cfg.SeedRatio, o.cfg.SeedTime, o.cfg.NoSeed)
}

// lister is what watch needs of a session.
type lister interface{ List() []client.Entry }

// watch reports the session until ctx ends (an error only if -give-up-after
// ended it), or with noSeed until every torrent in own is past downloading;
// others do not hold it. On a terminal it redraws one summary line, with a
// line for each torrent an error stops or whose data is being checked;
// elsewhere (a log file, a service) it writes a line per torrent state
// change.
func watch(ctx context.Context, s lister, own []client.ID, noSeed bool, out io.Writer, tty bool, tick <-chan time.Time) error {
	states := map[client.ID]client.State{}
	var prev []client.Entry
	for {
		list := s.List()
		if tty {
			telling := slices.DeleteFunc(slices.Clone(list), func(e client.Entry) bool {
				return e.State != client.StateError && e.State != client.StateChecking
			})
			for _, line := range stateLines(telling, states) {
				fmt.Fprint(out, "\r\x1b[K"+line+"\n")
			}
			fmt.Fprint(out, "\r"+summaryLine(list, prev, time.Second)+"\x1b[K")
		} else {
			for _, line := range stateLines(list, states) {
				fmt.Fprintln(out, line)
			}
		}
		prev = list
		if done, err := pastDownloading(list, own); noSeed && done {
			if tty {
				fmt.Fprintln(out)
			}
			return err
		}
		select {
		case <-ctx.Done():
			if tty {
				fmt.Fprintln(out)
			}
			if err := context.Cause(ctx); errors.Is(err, errGaveUp) {
				if done, ownErr := pastDownloading(s.List(), own); done { // since the last tick
					return ownErr
				}
				return err
			}
			return nil
		case <-tick:
		}
	}
}

// hasData reports whether e has every piece, and not just by a saved state
// still being checked.
func hasData(e client.Entry) bool {
	return e.State != client.StateChecking && e.Stats != nil && e.Stats.PiecesTotal > 0 && e.Stats.PiecesDone == e.Stats.PiecesTotal
}

// unfinished are the torrents of list still to download, in turn.
func unfinished(list []client.Entry) []client.ID {
	var out []client.ID
	for _, e := range list {
		if e.State != client.StatePaused && e.State != client.StateFinished && !hasData(e) {
			out = append(out, e.ID)
		}
	}
	return out
}

// pastDownloading reports whether every torrent in own has its data, has
// finished, is paused or stopped with an error for good, and the first such
// error.
func pastDownloading(list []client.Entry, own []client.ID) (bool, error) {
	byID := map[client.ID]client.Entry{}
	for _, e := range list {
		byID[e.ID] = e
	}
	var firstErr error
	for _, id := range own {
		e, ok := byID[id]
		switch {
		case !ok, e.State == client.StateFinished:
		case e.State == client.StateError && !e.Retrying:
			if firstErr == nil {
				firstErr = fmt.Errorf("%s: %w", e.Name, e.Err)
			}
		case hasData(e):
		case e.State == client.StatePaused: // it would wait for ever
			if firstErr == nil {
				firstErr = fmt.Errorf("%s is paused; resume it with p in the TUI (--tui)", e.Name)
			}
		default:
			return false, nil
		}
	}
	return true, firstErr
}

// summaryLine is "N active · M queued · ↓ rate · ↑ rate", with rates over
// elapsed since prev.
func summaryLine(list, prev []client.Entry, elapsed time.Duration) string {
	total := func(l []client.Entry) (down, up uint64) {
		for _, e := range l {
			if e.Stats != nil {
				down, up = down+e.Stats.Transferred, up+e.Stats.Uploaded
			}
		}
		return down, up
	}
	rate := func(now, before uint64) string {
		if now < before {
			return "0 B/s"
		}
		return humanBytes(uint64(float64(now-before)/elapsed.Seconds())) + "/s"
	}
	active, queued := 0, 0
	for _, e := range list {
		switch e.State {
		case client.StateDownloading, client.StateSeeding, client.StateSeedingIdle, client.StateFetching, client.StateChecking:
			active++
		case client.StateQueued:
			queued++
		}
	}
	down, up := total(list)
	pdown, pup := down, up
	if prev != nil {
		pdown, pup = total(prev)
	}
	return fmt.Sprintf("%d active · %d queued · ↓ %s · ↑ %s", active, queued, rate(down, pdown), rate(up, pup))
}

// stateLines are "name: state" for each torrent that is new or whose
// state changed since states, which it updates.
func stateLines(list []client.Entry, states map[client.ID]client.State) []string {
	var out []string
	for _, e := range list {
		if st, ok := states[e.ID]; ok && st == e.State {
			continue
		}
		states[e.ID] = e.State
		line := e.Name + ": " + e.State.String()
		if e.Err != nil {
			line += ": " + e.Err.Error()
		}
		out = append(out, torrent.Printable(line))
	}
	return out
}

// isTerminal reports whether f is a terminal rather than a file or pipe.
func isTerminal(f *os.File) bool {
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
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

// lockedMessage is what a second SwarmRail on the same state directory
// says.
const lockedMessage = "SwarmRail is already running; add it from the TUI"

func main() { os.Exit(report(os.Stderr, run())) }

// report tells the user how run went and returns the exit status.
func report(w io.Writer, err error) int {
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errUsage):
		return 2
	case errors.Is(err, client.ErrLocked):
		fmt.Fprintln(w, lockedMessage)
		return 1
	}
	printError(w, err)
	return 1
}

// printError writes err for the user, joined errors one to a line. Errors can quote a torrent's name,
// which is untrusted, so control characters are replaced.
func printError(w io.Writer, err error) {
	for line := range strings.Lines(err.Error()) {
		fmt.Fprintf(w, "Error: %s\n", torrent.Printable(strings.TrimSuffix(line, "\n")))
	}
}
