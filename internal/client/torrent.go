// Package client runs one torrent end to end: storage, peers, trackers,
// download, then seeding. The CLI and the TUI are front-ends over it.
package client

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/session"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tracker"
)

const (
	// statsEvery is how often Stats is refreshed.
	statsEvery = 250 * time.Millisecond
	// trackerEventTimeout bounds the completed and stopped announces, so an
	// unreachable tracker cannot hold up completion or shutdown.
	trackerEventTimeout = 2 * time.Second
)

// Config sets up a Torrent.
type Config struct {
	OutputDir   string // "" = current directory
	Port        int    // 0 picks a free port
	Preallocate bool
	SeedRatio   float64       // stop seeding once uploaded >= ratio x size; 0 = no limit
	SeedTime    time.Duration // stop seeding after this long; 0 = no limit
	NoSeed      bool          // stop as soon as the download completes
	Logger      *slog.Logger  // nil discards
	// Storage holds the payload; nil opens the files under OutputDir. The
	// Torrent closes it.
	Storage piece.Storage
}

// State is where a Torrent is in its life.
type State int

const (
	StateDownloading State = iota
	StateSeeding
	StateDone
)

func (s State) String() string {
	return [...]string{"Downloading", "Seeding", "Done"}[s]
}

// Stats is a read-only snapshot of a Torrent. Never modify one.
type Stats struct {
	Name, Status                                              string
	State                                                     State
	TotalLength, Completed, Downloaded, Uploaded, Transferred uint64
	PiecesDone, PiecesTotal                                   int
	Pieces                                                    []bool
	Sources                                                   []piece.SourceSnapshot
	Trackers                                                  []tracker.TrackerStatus
	Listener                                                  session.ListenerSnapshot
	Port                                                      uint16
	SeedingSince                                              time.Time
	Err                                                       error // why a Done torrent stopped; nil if it finished or was closed
}

// Torrent downloads one torrent, then seeds it until a seed limit is
// reached, NoSeed is set, or it is closed.
type Torrent struct {
	tf       *torrent.TorrentFile
	cfg      Config
	m        *piece.Manager
	store    piece.Storage
	listener *session.PeerListener
	swarm    *session.Swarm
	ann      *tracker.Announcer
	complete bool // every piece was on disk at New

	stats atomic.Pointer[Stats]

	start        sync.Once
	cancel       context.CancelFunc
	done         chan struct{} // closed when run returns
	err          error         // set before done closes
	seedingSince time.Time     // owned by run

	closeOnce sync.Once
	closeErr  error

	trackerErrs map[string]string // last error logged per tracker URL; owned by refresh
}

// New opens the payload, verifies any resume state against it and starts
// listening. Call Start to begin, and Close when done.
func New(tf *torrent.TorrentFile, cfg Config) (*Torrent, error) {
	if cfg.OutputDir == "" {
		cfg.OutputDir = "."
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	t := &Torrent{tf: tf, cfg: cfg, store: cfg.Storage, done: make(chan struct{})}
	if t.store == nil {
		// resume=true: never truncate a payload already on disk.
		fs, err := piece.OpenFileStorage(cfg.OutputDir, tf, true, cfg.Preallocate)
		if err != nil {
			return nil, fmt.Errorf("opening output files: %w", err)
		}
		t.store = fs
	}
	t.m = piece.NewManager(tf, nil)
	t.m.SetLogger(cfg.Logger)
	if state, report, err := piece.LoadVerifiedResume(cfg.OutputDir, tf, t.store); err == nil {
		t.m.SetCompleted(state.Completed)
		if report.ResetPieces > 0 {
			cfg.Logger.Info("resume: pieces failed verification and will be downloaded again", "pieces", report.ResetPieces)
		}
	} else if !os.IsNotExist(err) {
		cfg.Logger.Warn("ignoring invalid resume state", "err", err)
	}
	t.m.SetResumePath(piece.StateFilePath(cfg.OutputDir, tf.Name, tf.InfoHash))
	t.complete = t.m.CompletedBytes() == t.m.TotalLength()

	peerID := peer.GeneratePeerID()
	var err error
	t.listener, err = session.NewPeerListener(net.JoinHostPort("", strconv.Itoa(cfg.Port)), tf, peerID, t.m)
	if err != nil {
		t.store.Close()
		return nil, fmt.Errorf("listening for inbound peers on port %d: %w", cfg.Port, err)
	}
	book := session.NewAddrBook(time.Now)
	t.m.SetBanHook(book.BanIP)
	t.swarm = session.NewSwarm(book, t.m, func(ctx context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		return peer.Dial(ctx, tf, ap, peerID, t.m.BitfieldMessage)
	})
	t.ann = tracker.NewAnnouncer(tracker.AnnouncerConfig{
		Tiers:   tf.AnnounceTiers,
		Private: tf.Private,
		Request: func(ev tracker.AnnounceEvent) tracker.AnnounceRequest {
			return tracker.AnnounceRequest{
				InfoHash: tf.InfoHash, PeerID: peerID, Port: t.listener.Port(),
				Uploaded: t.m.UploadedBytes(), Downloaded: t.m.SessionDownloadedBytes(),
				Left: t.m.TotalLength() - t.m.CompletedBytes(), Event: ev,
			}
		},
		Peers: t.swarm.Add,
		// A seed is never starved: it drops other seeds, so zero peers is normal.
		Starved: func() bool {
			return t.m.PeerCount() == 0 && t.m.WebSeedCount() == 0 && t.m.CompletedBytes() < t.m.TotalLength()
		},
	})
	t.refresh(StateDownloading)
	return t, nil
}

// Start begins downloading or seeding in the background. It does nothing
// after the first call or after Close.
func (t *Torrent) Start(ctx context.Context) {
	t.start.Do(func() {
		ctx, t.cancel = context.WithCancel(ctx)
		go t.run(ctx)
	})
}

// Wait blocks until the Torrent stops on its own (seed limit, NoSeed, or a
// storage error) or is closed, and returns the error that stopped it.
func (t *Torrent) Wait() error {
	<-t.done
	return t.err
}

// Close stops the Torrent, tells the trackers it left, and closes its
// storage. Calling it again does nothing.
func (t *Torrent) Close() error {
	t.start.Do(func() { // never started
		t.cancel = func() {}
		t.listener.Close()
		close(t.done)
	})
	t.cancel()
	<-t.done
	t.closeOnce.Do(func() { t.closeErr = t.store.Close() })
	return t.closeErr
}

// Stats returns the latest snapshot. It never blocks.
func (t *Torrent) Stats() *Stats { return t.stats.Load() }

// Reannounce asks the trackers for peers now; see tracker.Announcer.
func (t *Torrent) Reannounce() (retryAfter time.Duration, ok bool) { return t.ann.Reannounce() }

// run owns every goroutine of a started Torrent.
func (t *Torrent) run(ctx context.Context) {
	defer close(t.done)
	var wg sync.WaitGroup
	wg.Go(func() { _ = t.listener.Run(ctx) })
	wg.Go(func() { t.swarm.Run(ctx) })
	wg.Go(func() { t.ann.Run(ctx) })
	completed := make(chan struct{}, 1)
	runErr := make(chan error, 1)
	go func() { runErr <- t.m.Run(ctx, t.store, func() { completed <- struct{}{} }) }()

	state := StateDownloading
	tick := time.NewTicker(statsEvery)
	defer tick.Stop()
	running := true
loop:
	for {
		select {
		case <-completed:
			state, t.seedingSince = StateSeeding, time.Now()
			if !t.complete {
				wg.Go(func() { t.event(ctx, tracker.EventCompleted) })
			}
			if t.cfg.NoSeed {
				break loop
			}
		case err := <-runErr:
			running = false
			if ctx.Err() == nil {
				t.err = err
			}
			break loop
		case <-tick.C:
			if state == StateSeeding && t.seedLimitReached() {
				break loop
			}
		case <-ctx.Done():
			break loop
		}
		t.refresh(state)
	}
	t.cancel()
	if running {
		<-runErr
	}
	wg.Wait() // includes the completed announce, so stopped comes after it
	for _, pc := range t.m.Peers() {
		pc.Close()
	}
	t.event(ctx, tracker.EventStopped)
	t.refresh(StateDone)
}

// event announces ev, even after ctx ends, for at most trackerEventTimeout.
func (t *Torrent) event(ctx context.Context, ev tracker.AnnounceEvent) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), trackerEventTimeout)
	defer cancel()
	t.ann.Event(ctx, ev)
}

func (t *Torrent) seedLimitReached() bool {
	ratio := t.cfg.SeedRatio > 0 && float64(t.m.UploadedBytes()) >= t.cfg.SeedRatio*float64(t.m.TotalLength())
	timeUp := t.cfg.SeedTime > 0 && time.Since(t.seedingSince) >= t.cfg.SeedTime
	return ratio || timeUp
}

func (t *Torrent) refresh(state State) {
	completed := t.m.Completed()
	t.stats.Store(&Stats{
		Name: t.m.TorrentName(), Status: t.m.Status(), State: state,
		TotalLength: t.m.TotalLength(), Completed: t.m.CompletedBytes(),
		Downloaded: t.m.SessionDownloadedBytes(), Uploaded: t.m.UploadedBytes(), Transferred: t.m.TransferredBytes(),
		PiecesDone: piece.CountCompleted(completed), PiecesTotal: len(completed), Pieces: completed,
		Sources: t.m.SourceSnapshots(), Trackers: t.ann.Snapshot(),
		Listener: t.listener.Snapshot(), Port: t.listener.Port(), SeedingSince: t.seedingSince,
		Err: t.errIfDone(state),
	})
	t.logTrackerErrors()
}

// errIfDone is t.err once run has finished with it; run sets t.err before
// its final refresh, from the same goroutine.
func (t *Torrent) errIfDone(state State) error {
	if state == StateDone {
		return t.err
	}
	return nil
}

// logTrackerErrors logs each tracker's error when it appears or changes,
// and once when the tracker recovers.
func (t *Torrent) logTrackerErrors() {
	if t.trackerErrs == nil {
		t.trackerErrs = map[string]string{}
	}
	for _, tr := range t.stats.Load().Trackers {
		msg := ""
		if tr.Err != nil {
			msg = tr.Err.Error()
		}
		if prev := t.trackerErrs[tr.URL]; msg != prev {
			if msg != "" {
				t.cfg.Logger.Warn("tracker announce failed", "tracker", tr.URL, "err", msg)
			} else {
				t.cfg.Logger.Info("tracker announce ok", "tracker", tr.URL)
			}
			t.trackerErrs[tr.URL] = msg
		}
	}
}
