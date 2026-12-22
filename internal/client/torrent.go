// Package client runs torrents end to end: storage, peers, trackers,
// download, then seeding. The CLI and the TUI are front-ends over it.
package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/metadata"
	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/pex"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/portmap"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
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
	// clientVersion is the "v" of our BEP 10 handshake.
	clientVersion = "SwarmRail 0.1"
)

// State is where a Torrent is in its life.
type State int

const (
	StateDownloading State = iota
	StateSeeding
	StateDone
	// A session's torrents, as Entry.State shows them, also:
	StateFetching    // a magnet fetching its metadata
	StateError       // stopped by an error; Entry.Err says why
	StateQueued      // waiting for a download or seed slot
	StatePaused      // stopped until resumed
	StateChecking    // verifying its data
	StateSeedingIdle // seeding, but too quiet to hold a slot
	StateFinished    // reached its seed limit
)

func (s State) String() string {
	return [...]string{"Downloading", "Seeding", "Done", "Fetching metadata", "Error", "Queued", "Paused",
		"Checking", "Seeding (idle)", "Finished"}[s]
}

// Stats is a read-only snapshot of a Torrent. Never modify one.
type Stats struct {
	Name                                          string // for display: control characters replaced
	State                                         State
	TotalLength, Completed, Uploaded, Transferred uint64
	PiecesDone, PiecesTotal                       int
	Pieces                                        []bool
	Sources                                       []piece.SourceSnapshot
	Trackers                                      []tracker.TrackerStatus
	Listener                                      session.ListenerSnapshot
	PortMap                                       portmap.Status
	DHT                                           bool // the DHT is used for this torrent
	DHTNodes                                      int
	Port                                          uint16
	SeedingSince                                  time.Time
	Seeded                                        time.Duration // seeding time over every run, SetSeedProgress's included
	Err                                           error         // why a Done torrent stopped; nil if it finished or was stopped
}

// Torrent is one torrent of a session. Open verifies its payload once;
// Start and Stop then run and stop its network side, as often as needed.
// A run downloads, then seeds until a seed limit is reached or NoSeed is
// set, and ends on its own then or on a storage error.
type Torrent struct {
	tf       *torrent.TorrentFile
	cfg      TorrentConfig
	sh       *Shared
	log      *slog.Logger
	m        *piece.Manager
	store    piece.Storage     // cfg.Storage, or the files, open only during a run
	checking atomic.Bool       // the next run has yet to check the files, or is at it
	book     *session.AddrBook // kept across runs: bans and failures stay known
	down, up *ratelimit.Limiter

	stats atomic.Pointer[Stats]

	life     sync.Mutex // serializes Start, Stop and Close
	closed   bool
	closeErr error

	mu   sync.Mutex
	cur  *netRun // the running half; nil while stopped
	last *netRun // the latest run, for Wait, Stop and Stats

	// Owned by the run goroutine; Start resets them between runs, and
	// others read them only after a run's done closes.
	complete     bool // every piece is on disk and was announced so
	err          error
	seedingSince time.Time
	seeded       time.Duration     // seeding time of earlier runs
	trackerErrs  map[string]string // last error logged per tracker URL; owned by refresh
	listenErr    string            // last listener error logged; owned by refresh
}

// netRun is one Start-to-stop of a Torrent's network side.
type netRun struct {
	cancel context.CancelFunc
	done   chan struct{} // closed once every goroutine and peer of the run is gone
	opts   peer.Options
	swarm  *session.Swarm
	ann    *tracker.Announcer
	// add feeds peers heard of (trackers, PEX, DHT, LSD) to this run's
	// swarm; it does nothing once the run is no longer the current one.
	add func([]netip.AddrPort, session.Source)
	// up0 and down0 are the byte counts at Start: trackers hear of each
	// run's transfers only, from its started event on.
	up0, down0 uint64
	finished   bool // it ended by NoSeed or a seed limit; read once done closes
}

// Open creates the payload's files where missing and verifies any resume
// state against them; they stay open only while the Torrent runs. Verifying
// can take minutes on a large payload; it stops when ctx ends.
// Call Start to begin, and Close when done.
func Open(ctx context.Context, tf *torrent.TorrentFile, cfg TorrentConfig, sh *Shared) (*Torrent, error) {
	return open(ctx, tf, cfg, sh, openOptions{})
}

type openOptions struct {
	saved     bool // from an earlier session: trust the state file until a run checks the payload
	mustExist bool // reopening: fail if a payload file is missing, instead of creating it
	verify    bool // hash every piece, whatever the state file says
}

// newTorrent is a Torrent with none of its pieces known.
func newTorrent(tf *torrent.TorrentFile, cfg TorrentConfig, sh *Shared) *Torrent {
	t := &Torrent{tf: tf, cfg: cfg, sh: sh, log: sh.Logger, store: cfg.Storage}
	if t.log == nil {
		t.log = slog.New(slog.DiscardHandler)
	}
	t.m = piece.NewManager(tf, nil)
	t.m.SetLogger(t.log)
	t.down, t.up = ratelimit.NewChild(sh.Down, cfg.MaxDown), ratelimit.NewChild(sh.Up, cfg.MaxUp)
	t.m.SetLimits(t.down, t.up)
	t.m.SetResumePath(piece.StateFilePath(cfg.OutputDir, tf.Name, tf.InfoHash))
	t.m.SetLocalID(sh.PeerID)
	t.book = session.NewAddrBook(time.Now)
	t.m.SetBanHook(t.book.BanIP)
	return t
}

// openSaved is a Torrent as its state file has it. Its payload is left
// alone until a run needs it: a finished one may have been moved, and
// checking a paused one would hold up the start.
func openSaved(tf *torrent.TorrentFile, cfg TorrentConfig, sh *Shared) *Torrent {
	t := newTorrent(tf, cfg, sh)
	if state, err := piece.LoadResume(piece.StateFilePath(cfg.OutputDir, tf.Name, tf.InfoHash), tf.InfoHash, len(tf.PieceHashes)); err == nil {
		t.m.SetCompleted(state.Completed)
	}
	t.checking.Store(true)
	t.complete = t.done()
	t.refresh(StateDownloading)
	return t
}

func open(ctx context.Context, tf *torrent.TorrentFile, cfg TorrentConfig, sh *Shared, o openOptions) (_ *Torrent, retErr error) {
	if cfg.OutputDir == "" {
		cfg.OutputDir = "."
	}
	t := newTorrent(tf, cfg, sh)
	log := t.log
	// Looked up before opening, which creates the files.
	_, statErr := os.Stat(filepath.Join(cfg.OutputDir, tf.Name))
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, statErr // can't tell whether a payload is there: don't guess
	}
	// With the caller's own storage, the files on disk are not the payload.
	payloadExisted := statErr == nil && cfg.Storage == nil
	// Without this torrent's state file, an existing payload is not known to
	// be ours: decide before changing a byte of it. Files holding only zeros
	// have nothing to lose; anything else must be a finished download (exact
	// sizes, and every piece below either matches or holds only zeros).
	hasState := hasResumeState(cfg.OutputDir, tf)
	// Files that do not exist yet: opening creates them. Until the state file
	// is written they are not known to be ours, so any failure removes them,
	// leaving the folder as it was found (and nothing for the next start to
	// read through).
	var created []string
	if cfg.Storage == nil {
		var err error
		if created, err = piece.CheckExisting(cfg.OutputDir, tf, false); err != nil {
			return nil, t.notOurs(err)
		}
		if o.mustExist && len(created) > 0 {
			return nil, missingError(created[0])
		}
	}
	defer func() {
		if retErr != nil {
			for _, p := range created {
				os.Remove(p)
			}
		}
	}()
	mustMatch := false
	if payloadExisted && !hasState {
		zero, err := piece.FilesAllZero(ctx, cfg.OutputDir, tf)
		if err != nil {
			return nil, err
		}
		if !zero {
			if _, err := piece.CheckExisting(cfg.OutputDir, tf, true); err != nil {
				return nil, t.notOurs(err)
			}
			mustMatch = true
		}
	}
	if t.store == nil {
		// resume=true: never truncate a payload already on disk.
		fs, err := openStorage(cfg.OutputDir, tf, true, cfg.Preallocate && !o.mustExist)
		if err != nil {
			return nil, fmt.Errorf("opening output files: %w", err)
		}
		t.store = fs
	}
	var state *piece.ResumeState
	var report piece.ResumeReport
	var err error
	stamps := piece.Stamps(cfg.OutputDir, tf) // before hashing: a file changed meanwhile will not match
	completed, fast := piece.LoadFastResume(cfg.OutputDir, tf)
	fast = fast && !o.verify
	switch {
	case fast:
		state = &piece.ResumeState{Completed: completed}
	case o.verify:
		if completed, err = piece.Recheck(ctx, tf, t.store); err != nil {
			t.store.Close()
			return nil, err
		}
		state = &piece.ResumeState{Completed: completed}
	default:
		state, report, err = piece.LoadVerifiedResume(ctx, cfg.OutputDir, tf, t.store)
	}
	switch {
	case ctx.Err() != nil:
		t.store.Close()
		return nil, ctx.Err()
	case err == nil:
		t.m.SetCompleted(state.Completed)
		if report.ResetPieces > 0 {
			log.Info("resume: pieces failed verification and will be downloaded again", "pieces", report.ResetPieces)
		}
	case hasState && payloadExisted || mustMatch:
		// No usable state file (older versions deleted it after a download,
		// or it is damaged): check every piece instead of downloading it all
		// again.
		if hasState {
			log.Warn("ignoring invalid resume state", "err", err)
		}
		completed, recheckErr := piece.Recheck(ctx, tf, t.store)
		if recheckErr != nil {
			t.store.Close()
			return nil, recheckErr
		}
		if mustMatch {
			// Only zeros or already-correct bytes may be written over: one
			// piece can match an unrelated file by chance (a zeroed region).
			safe, err := piece.UnmatchedAllZero(ctx, tf, t.store, completed)
			if err != nil {
				t.store.Close()
				return nil, err
			}
			if !safe {
				t.store.Close()
				return nil, t.notOurs(errNoMatch)
			}
		}
		t.m.SetCompleted(completed)
		log.Info("no resume state: checked the payload on disk", "pieces", piece.CountCompleted(completed))
	case hasState:
		log.Warn("ignoring invalid resume state", "err", err)
	}
	t.m.SetStamps(stamps)
	if !fast {
		// Written once the files are open, not on the first piece: the files
		// are ours from now on, even if this run ends before any piece, and
		// what was just hashed is not hashed again at the next start.
		if saveErr := piece.SaveResume(piece.StateFilePath(cfg.OutputDir, tf.Name, tf.InfoHash), tf.InfoHash, t.m.Completed(), stamps); saveErr != nil {
			t.store.Close()
			return nil, fmt.Errorf("writing resume state: %w", saveErr)
		}
	}
	created = nil // the state file now vouches for them
	if cfg.Storage == nil {
		if err := t.store.Close(); err != nil {
			return nil, fmt.Errorf("closing the payload: %w", err)
		}
		t.store = nil
	}
	t.complete = t.done()
	t.refresh(StateDownloading)
	return t, nil
}

// announcePort is the port IPv4 peers on the internet reach us on: the router's
// once it maps one. shortcut: a mapped port that differs from ours reaches
// trackers at their next regular announce, not at once; routers nearly
// always grant the port asked for.
func (t *Torrent) announcePort() uint16 {
	if s := t.portMapStatus(); s.State == portmap.StateMapped {
		return s.External.Port()
	}
	return t.sh.Port
}

// dht is the DHT this torrent uses: none on private torrents (BEP 27).
func (t *Torrent) dht() *dht.Server {
	if t.tf.Private {
		return nil
	}
	return t.sh.DHT
}

// useLSD reports whether tf is announced on the local network when LSD is
// on: never a private torrent (BEP 27).
func useLSD(tf *torrent.TorrentFile, on bool) bool { return on && !tf.Private }

// DHT lookups: one every dhtInterval, announcing us (BEP 5 has peers
// re-announce within 30 minutes), and one a minute while starved or until
// an announce is taken.
const (
	dhtInterval     = 15 * time.Minute
	dhtStarvedRetry = time.Minute
)

func (t *Torrent) dhtLoop(ctx context.Context, r *netRun) {
	var looked, announced time.Time
	tick := time.NewTicker(dhtStarvedRetry)
	defer tick.Stop()
	for {
		now := time.Now()
		announce := now.Sub(announced) >= dhtInterval // until a node takes it, retried every minute
		if announce || now.Sub(looked) >= dhtInterval || t.starved() {
			var port, port6 uint16
			if announce {
				port, port6 = t.announcePort(), t.sh.Port // no NAT on IPv6
			}
			peers, ok := t.dht().Peers(ctx, dht.ID(t.tf.InfoHash), port, port6)
			if ok {
				announced = now
			}
			looked = now
			r.add(peers, session.SourceDHT)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// pexInterval is how often peers hear about our connections (BEP 11).
var pexInterval = time.Minute

// errNoMatch: a payload with no state file holds data that is not the
// torrent's.
var errNoMatch = errors.New("its data does not match")

func (t *Torrent) notOurs(err error) error {
	return fmt.Errorf("%s is already there and is not this torrent's download (%w); move it away or choose another output folder", filepath.Join(t.cfg.OutputDir, t.tf.Name), err)
}

// errMissing: a payload file is gone. Only Resume may create it again: its
// drive may just not be mounted.
var errMissing = errors.New("missing")

func missingError(path string) error {
	return fmt.Errorf("%s is %w; unless it is put back first, resuming downloads it again", path, errMissing)
}

// missing is the error for the first payload file that is not there. With
// exact, those there must have their exact size.
func (t *Torrent) missing(exact bool) error {
	if t.cfg.Storage != nil {
		return nil
	}
	missing, err := piece.CheckExisting(t.cfg.OutputDir, t.tf, exact)
	if err != nil {
		return t.notOurs(err)
	}
	if len(missing) > 0 {
		return missingError(missing[0])
	}
	return nil
}

// openFiles opens the payload for a run. A missing file is an error, and
// files changed since the state file was saved are hashed. Without a state
// file they are not known to be ours: as in open, data that does not match
// is then left alone.
func (t *Torrent) openFiles(ctx context.Context) error {
	if t.cfg.Storage != nil {
		return nil
	}
	hasState := hasResumeState(t.cfg.OutputDir, t.tf)
	if err := t.missing(!hasState); err != nil {
		return err
	}
	stamps := piece.Stamps(t.cfg.OutputDir, t.tf) // before hashing, as in open
	completed, unchanged := piece.LoadFastResume(t.cfg.OutputDir, t.tf)
	store, err := openStorage(t.cfg.OutputDir, t.tf, true, false)
	if err != nil {
		return fmt.Errorf("opening output files: %w", err)
	}
	if !unchanged {
		t.log.Info("the payload changed since it was last saved: checking it", "torrent", torrent.Printable(t.tf.Name))
		t.checking.Store(true)
		safe := true
		if completed, err = piece.Recheck(ctx, t.tf, store); err == nil && !hasState {
			safe, err = piece.UnmatchedAllZero(ctx, t.tf, store, completed)
		}
		if err == nil && !safe {
			err = t.notOurs(errNoMatch)
		}
		if err != nil {
			store.Close()
			return err
		}
	}
	t.m.SetCompleted(completed)
	t.m.SetStamps(stamps)
	t.complete = t.done()
	t.refresh(StateDownloading)
	t.checking.Store(false) // only now: until then the pieces in Stats are a claim
	t.store = store
	return nil
}

// closeFiles ends what openFiles began.
func (t *Torrent) closeFiles() {
	if t.cfg.Storage != nil {
		return
	}
	if err := t.store.Close(); err != nil {
		t.log.Warn("closing the payload", "err", err) // the run's last save has flushed it
	}
	t.store = nil
}

// openStorage opens a torrent's payload files; tests wrap it.
var openStorage = func(dir string, tf *torrent.TorrentFile, resume, preallocate bool) (piece.Storage, error) {
	return piece.OpenFileStorage(dir, tf, resume, preallocate)
}

func (t *Torrent) publicPorts(pc *peer.PeerConnection) (tcp, udp uint16) {
	var dhtPort uint16
	if d := t.dht(); d != nil {
		dhtPort = d.Port()
	}
	return publicPorts(pc.AddrPort().Addr(), t.sh.Port, dhtPort, t.portMapStatus())
}

// publicPorts are the TCP and DHT ports a peer at ip reaches us on: those
// the router mapped (s) for a peer on the internet over IPv4, our own for
// a peer on IPv6 (no NAT) or on our LAN, which the router may not loop
// back to its outside port.
func publicPorts(ip netip.Addr, listen, dht uint16, s portmap.Status) (tcp, udp uint16) {
	ip = ip.Unmap()
	if !ip.Is4() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || s.State != portmap.StateMapped {
		return listen, dht
	}
	if s.UDPPort != 0 {
		dht = s.UDPPort
	}
	return s.External.Port(), dht
}

// peerOptions launches every connection of a run: our availability
// message, then our extended handshake. Peers learnt over PEX go to add.
func (t *Torrent) peerOptions(add func([]netip.AddrPort, session.Source)) peer.Options {
	m := map[string]int{"ut_metadata": int(peer.ExtMetadataID)}
	if !t.tf.Private {
		m["ut_pex"] = int(peer.ExtPEXID) // BEP 27: no PEX on private torrents
	}
	meta := metadata.NewServer(t.tf.Info)
	var pexIn *pex.Receiver
	if !t.tf.Private {
		pexIn = pex.NewReceiver(func(a []netip.AddrPort) { add(a, session.SourcePEX) }, time.Now)
	}
	var dhtPort uint16
	var onPort func(*peer.PeerConnection, uint16)
	if d := t.dht(); d != nil {
		dhtPort = d.Port()
		onPort = func(pc *peer.PeerConnection, port uint16) { d.AddNode(netip.AddrPortFrom(pc.AddrPort().Addr(), port)) }
	}
	return peer.Options{
		DHTPort:    dhtPort,
		OnPort:     onPort,
		Encryption: t.sh.Encryption,
		Transports: t.sh.transports(),
		Public:     t.publicPorts,
		First:      t.m.BitfieldMessage,
		Handshake: peer.ExtHandshake{
			M: m, MetadataSize: len(t.tf.Info), Port: t.sh.Port, Version: clientVersion,
		},
		OnExtended: func(pc *peer.PeerConnection, id uint8, payload []byte) {
			switch {
			case id == peer.ExtMetadataID:
				meta.Handle(pc, payload)
			case id == peer.ExtPEXID && pexIn != nil:
				pexIn.Handle(pc, payload)
			}
		},
	}
}

// Start runs the network side in the background until Stop, Close, the
// end of ctx, or the run ending on its own. It does nothing while running
// or after Close.
func (t *Torrent) Start(ctx context.Context) {
	t.life.Lock()
	defer t.life.Unlock()
	if t.closed || t.current() != nil {
		return
	}
	t.stop() // a run that ended on its own may still be shutting down
	r := &netRun{done: make(chan struct{})}
	r.add = func(a []netip.AddrPort, src session.Source) {
		if t.current() == r {
			r.swarm.Add(a, src)
		}
	}
	r.opts = t.peerOptions(r.add)
	r.swarm = session.NewSwarm(t.book, t.m, func(ctx context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		return peer.Dial(ctx, t.tf, ap, t.sh.PeerID, r.opts)
	})
	r.swarm.Add(t.cfg.Peers, session.SourceLink)
	r.ann = tracker.NewAnnouncer(tracker.AnnouncerConfig{
		Tiers:   t.tf.AnnounceTiers,
		Private: t.tf.Private,
		Request: func(ev tracker.AnnounceEvent) tracker.AnnounceRequest {
			return tracker.AnnounceRequest{
				InfoHash: t.tf.InfoHash, PeerID: t.sh.PeerID, Port: t.announcePort(), Port6: t.sh.Port,
				Uploaded: t.m.UploadedBytes() - r.up0, Downloaded: t.m.SessionDownloadedBytes() - r.down0,
				Left: t.m.TotalLength() - t.m.CompletedBytes(), Event: ev,
			}
		},
		Peers:   func(a []netip.AddrPort) { r.add(a, session.SourceTracker) },
		Starved: t.starved,
	})
	t.err, t.seedingSince = nil, time.Time{}
	r.up0, r.down0 = t.m.UploadedBytes(), t.m.SessionDownloadedBytes()
	runCtx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	t.mu.Lock()
	t.cur, t.last = r, r
	t.mu.Unlock()
	go t.run(runCtx, r)
}

// setSeedLimits stops the Torrent and gives its next run these limits.
func (t *Torrent) setSeedLimits(ratio float64, d time.Duration, noSeed bool) {
	t.life.Lock()
	defer t.life.Unlock()
	t.stop()
	t.cfg.SeedRatio, t.cfg.SeedTime, t.cfg.NoSeed = ratio, d, noSeed
}

// Stop ends the running half and returns once every goroutine, peer and
// callback of it has; a stopped Torrent returns at once.
func (t *Torrent) Stop() {
	t.life.Lock()
	defer t.life.Unlock()
	t.stop()
}

// stop is Stop with t.life held.
func (t *Torrent) stop() {
	t.mu.Lock()
	r := t.last
	t.mu.Unlock()
	if r == nil {
		return
	}
	r.cancel()
	<-r.done
}

// current is the running half, nil while stopped.
func (t *Torrent) current() *netRun {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.cur
}

// Running reports whether the network side runs.
func (t *Torrent) Running() bool { return t.current() != nil }

// Inbound is what the session's router needs to hand this torrent a peer;
// false unless it is running.
func (t *Torrent) Inbound() (session.Inbound, bool) {
	r := t.current()
	if r == nil {
		return session.Inbound{}, false
	}
	return session.Inbound{Torrent: t.tf, Manager: t.m, Options: r.opts}, true
}

// addPeers feeds the current run's swarm; nothing while stopped.
func (t *Torrent) addPeers(a []netip.AddrPort, src session.Source) {
	if r := t.current(); r != nil {
		r.add(a, src)
	}
}

// Wait blocks until the latest run ends, on its own (seed limit, NoSeed,
// a storage error) or by Stop or Close, and returns the error that ended
// it. It returns at once if the Torrent never started.
func (t *Torrent) Wait() error {
	t.mu.Lock()
	r := t.last
	t.mu.Unlock()
	if r != nil {
		<-r.done
	}
	return t.err
}

// Close stops the Torrent, tells the trackers it left, and closes
// cfg.Storage if it was given one. Calling it again does nothing.
func (t *Torrent) Close() error {
	t.life.Lock()
	defer t.life.Unlock()
	if !t.closed {
		t.closed = true
		t.stop()
		if t.store != nil {
			t.closeErr = t.store.Close()
		}
	}
	return t.closeErr
}

// Stats returns the latest snapshot. It never blocks.
func (t *Torrent) Stats() *Stats { return t.stats.Load() }

// Limits returns this torrent's own download and upload caps in bytes per
// second; 0 is unlimited but for the session's.
func (t *Torrent) Limits() (down, up int64) { return t.down.Rate(), t.up.Rate() }

// SetLimits changes the download and upload caps at once; 0 is unlimited.
func (t *Torrent) SetLimits(down, up int64) { t.down.SetRate(down); t.up.SetRate(up) }

// Reannounce asks the trackers for peers now; see tracker.Announcer. It
// does nothing while stopped.
func (t *Torrent) Reannounce() (retryAfter time.Duration, ok bool) {
	r := t.current()
	if r == nil {
		return 0, false
	}
	return r.ann.Reannounce()
}

// run owns every goroutine of one run.
func (t *Torrent) run(ctx context.Context, r *netRun) {
	defer close(r.done)
	if err := t.openFiles(ctx); err != nil {
		if ctx.Err() == nil {
			t.err = err
		}
		t.mu.Lock()
		t.cur = nil
		t.mu.Unlock()
		r.cancel()
		t.m.ClosePeers() // any that came in meanwhile
		t.refresh(StateDone)
		return
	}
	defer t.closeFiles()
	t.m.AdmitPeers()
	var wg sync.WaitGroup
	wg.Go(func() { r.swarm.Run(ctx) })
	wg.Go(func() { r.ann.Run(ctx) })
	if !t.tf.Private {
		wg.Go(func() { pex.Run(ctx, t.m.Peers, pexInterval) })
	}
	if t.dht() != nil {
		wg.Go(func() { t.dhtLoop(ctx, r) })
	}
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
				wg.Go(func() { t.event(ctx, r, tracker.EventCompleted) })
			}
			if t.cfg.NoSeed {
				r.finished = true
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
				r.finished = true
				break loop
			}
		case <-ctx.Done():
			break loop
		}
		t.refresh(state)
	}
	// Detached first: from here on no callback, inbound peer or Start sees
	// this run as the live one.
	t.mu.Lock()
	t.cur = nil
	t.mu.Unlock()
	r.cancel()
	if running {
		<-runErr
	}
	wg.Wait() // includes the completed announce, so stopped comes after it
	t.m.ClosePeers()
	if t.m.CompletedBytes() == t.m.TotalLength() && !t.complete { // not state: Ctrl-C can win the race
		// A "started" answered after the completed event above is still
		// owed one; Event sends only to such trackers.
		t.event(ctx, r, tracker.EventCompleted)
	}
	t.event(ctx, r, tracker.EventStopped)
	t.complete = t.m.CompletedBytes() == t.m.TotalLength()
	if !t.seedingSince.IsZero() {
		t.seeded += time.Since(t.seedingSince)
		t.seedingSince = time.Time{}
	}
	t.refresh(StateDone)
}

// SetSeedProgress counts uploaded bytes and seeded time from earlier runs
// of the program into the seed limits. Call it before the first Start.
func (t *Torrent) SetSeedProgress(uploaded uint64, seeded time.Duration) {
	t.life.Lock()
	defer t.life.Unlock()
	t.m.SetUploadedBase(uploaded)
	t.seeded = seeded
	t.mu.Lock()
	started := t.last != nil
	t.mu.Unlock()
	if !started {
		t.refresh(t.Stats().State) // no run to show it yet
	}
}

// seedTime is the time seeded over every run.
func (t *Torrent) seedTime() time.Duration {
	if t.seedingSince.IsZero() {
		return t.seeded
	}
	return t.seeded + time.Since(t.seedingSince)
}

// ended reports whether the latest run is over, its final Stats stored,
// whether NoSeed or a seed limit ended it, and the error that did.
func (t *Torrent) ended() (over, finished bool, err error) {
	t.mu.Lock()
	r := t.last
	t.mu.Unlock()
	if r == nil {
		return false, false, nil
	}
	select {
	case <-r.done:
		return true, r.finished, t.err
	default:
		return false, false, nil
	}
}

// done reports whether every piece is verified.
func (t *Torrent) done() bool { return t.m.CompletedBytes() == t.m.TotalLength() }

// event announces ev, even after ctx ends, for at most trackerEventTimeout.
func (t *Torrent) event(ctx context.Context, r *netRun, ev tracker.AnnounceEvent) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), trackerEventTimeout)
	defer cancel()
	r.ann.Event(ctx, ev)
}

func (t *Torrent) seedLimitReached() bool {
	ratio := t.cfg.SeedRatio > 0 && float64(t.m.UploadedBytes()) >= t.cfg.SeedRatio*float64(t.m.TotalLength())
	timeUp := t.cfg.SeedTime > 0 && t.seedTime() >= t.cfg.SeedTime
	return ratio || timeUp
}

func (t *Torrent) refresh(state State) {
	completed := t.m.Completed()
	var trackers []tracker.TrackerStatus
	t.mu.Lock()
	if t.last != nil {
		trackers = t.last.ann.Snapshot()
	}
	t.mu.Unlock()
	var listener session.ListenerSnapshot
	if t.sh.Listener != nil {
		listener = t.sh.Listener()
	}
	t.stats.Store(&Stats{
		Name: torrent.Printable(t.m.TorrentName()), State: state,
		TotalLength: t.m.TotalLength(), Completed: t.m.CompletedBytes(),
		Uploaded: t.m.UploadedBytes(), Transferred: t.m.TransferredBytes(),
		PiecesDone: piece.CountCompleted(completed), PiecesTotal: len(completed), Pieces: completed,
		Sources: t.m.SourceSnapshots(), Trackers: trackers,
		Listener: listener, PortMap: t.portMapStatus(), Port: t.sh.Port, SeedingSince: t.seedingSince, Seeded: t.seedTime(),
		DHT: t.dht() != nil, DHTNodes: t.dhtNodes(),
		Err: t.errIfDone(state),
	})
	t.logTrackerErrors()
}

func (t *Torrent) dhtNodes() int {
	if t.dht() == nil {
		return 0
	}
	return t.dht().Nodes()
}

func (t *Torrent) portMapStatus() portmap.Status {
	if t.sh.PortMap == nil {
		return portmap.Status{State: portmap.StateOff}
	}
	return t.sh.PortMap()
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
// and once when the tracker recovers; and the listener's latest error.
func (t *Torrent) logTrackerErrors() {
	if e := t.stats.Load().Listener.AcceptError; e != t.listenErr {
		t.listenErr = e
		t.log.Warn("inbound listener error; still accepting", "err", e)
	}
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
				t.log.Warn("tracker announce failed", "tracker", trackerHost(tr.URL), "err", msg)
			} else {
				t.log.Info("tracker announce ok", "tracker", trackerHost(tr.URL))
			}
			t.trackerErrs[tr.URL] = msg
		}
	}
}

// starved asks the announcer to look for peers early. A seed never is: it
// drops other seeds, so zero peers is normal and must not trigger an
// announce every minute.
func (t *Torrent) starved() bool {
	return t.m.PeerCount() == 0 && t.m.WebSeedCount() == 0 && t.m.CompletedBytes() < t.m.TotalLength()
}

// trackerHost names a tracker in logs without the path, where private
// trackers keep the passkey.
func trackerHost(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.Host != "" {
		return u.Host
	}
	return "tracker"
}

// hasResumeState reports whether this torrent has a state file. The legacy
// name has no info hash in it, so it counts only if it is this torrent's.
func hasResumeState(dir string, tf *torrent.TorrentFile) bool {
	if _, err := os.Stat(piece.StateFilePath(dir, tf.Name, tf.InfoHash)); err == nil {
		return true
	}
	_, err := piece.LoadResume(piece.LegacyStateFilePath(dir, tf.Name), tf.InfoHash, len(tf.PieceHashes))
	return err == nil
}
