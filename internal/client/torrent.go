// Package client runs one torrent end to end: storage, peers, trackers,
// download, then seeding. The CLI and the TUI are front-ends over it.
package client

import (
	"context"
	"fmt"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/lsd"
	"github.com/itxkarthik/swarmrail/internal/metadata"
	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/pex"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/portmap"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
	"github.com/itxkarthik/swarmrail/internal/session"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tracker"
	"github.com/itxkarthik/swarmrail/internal/udpmux"
	"github.com/itxkarthik/swarmrail/internal/utp"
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

// Config sets up a Torrent.
type Config struct {
	OutputDir   string // "" = current directory
	Port        int    // 0 picks a free port
	Preallocate bool
	SeedRatio   float64       // stop seeding once uploaded >= ratio x size; 0 = no limit
	SeedTime    time.Duration // stop seeding after this long; 0 = no limit
	NoSeed      bool          // stop as soon as the download completes
	// MaxDown and MaxUp cap the payload rates in bytes per second; 0 is
	// unlimited. SetLimits changes them while running.
	MaxDown, MaxUp int64
	// Encryption is the MSE policy for peer connections; the zero value
	// prefers encryption.
	Encryption mse.Policy
	PortMap    bool // open the listen port on the router (PCP, NAT-PMP or UPnP)
	// PortMapKey is the file keeping the PCP secret across restarts; ""
	// makes a new one each run.
	PortMapKey string
	// UDP is the listen port's shared UDP socket (the DHT's, uTP's); nil
	// when neither is used.
	UDP *udpmux.Endpoint
	// UTP dials and accepts peers over uTP, with TCP as fallback; nil uses
	// TCP alone. It runs on UDP. Like Port, it serves one torrent: the
	// torrent takes its listener and closes it when the torrent ends.
	UTP *utp.Socket
	// UTPOnly leaves TCP out of dialling, for interop tests: peers are
	// dialled over uTP alone.
	UTPOnly bool
	// DHT finds peers and announces us on public torrents; nil uses none.
	// The caller runs it.
	DHT *dht.Server
	// LSD announces public torrents on the local network and finds peers
	// there (BEP 14).
	LSD    bool
	Logger *slog.Logger // nil discards
	// Storage holds the payload; nil opens the files under OutputDir. The
	// Torrent closes it.
	Storage piece.Storage
	// Peers are dialled besides the trackers' peers, e.g. a magnet's x.pe.
	Peers []netip.AddrPort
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
	Err                                           error // why a Done torrent stopped; nil if it finished or was closed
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
	mapper   *portmap.Mapper // nil without Config.PortMap
	complete bool            // every piece was on disk at New
	down, up *ratelimit.Limiter

	stats atomic.Pointer[Stats]

	start        sync.Once
	cancel       context.CancelFunc
	done         chan struct{} // closed when run returns
	err          error         // set before done closes
	seedingSince time.Time     // owned by run

	closeOnce sync.Once
	closeErr  error

	trackerErrs map[string]string // last error logged per tracker URL; owned by refresh
	listenErr   string            // last listener error logged; owned by refresh
}

// New opens the payload, verifies any resume state against it and starts
// listening. Verifying can take minutes on a large payload; it stops when
// ctx ends. Call Start to begin, and Close when done.
func New(ctx context.Context, tf *torrent.TorrentFile, cfg Config) (_ *Torrent, retErr error) {
	if cfg.OutputDir == "" {
		cfg.OutputDir = "."
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	t := &Torrent{tf: tf, cfg: cfg, store: cfg.Storage, done: make(chan struct{})}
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
	notOurs := func(err error) error {
		return fmt.Errorf("%s is already there and is not this torrent's download (%w); move it away or choose another output folder", filepath.Join(cfg.OutputDir, tf.Name), err)
	}
	// Files that do not exist yet: opening creates them. Until the state file
	// is written they are not known to be ours, so any failure removes them,
	// leaving the folder as it was found (and nothing for the next start to
	// read through).
	var created []string
	if cfg.Storage == nil {
		var err error
		if created, err = piece.CheckExisting(cfg.OutputDir, tf, false); err != nil {
			return nil, notOurs(err)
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
				return nil, notOurs(err)
			}
			mustMatch = true
		}
	}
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
	t.down, t.up = ratelimit.New(cfg.MaxDown), ratelimit.New(cfg.MaxUp)
	t.m.SetLimits(t.down, t.up)
	state, report, err := piece.LoadVerifiedResume(ctx, cfg.OutputDir, tf, t.store)
	switch {
	case ctx.Err() != nil:
		t.store.Close()
		return nil, ctx.Err()
	case err == nil:
		t.m.SetCompleted(state.Completed)
		if report.ResetPieces > 0 {
			cfg.Logger.Info("resume: pieces failed verification and will be downloaded again", "pieces", report.ResetPieces)
		}
	case hasState && payloadExisted || mustMatch:
		// No usable state file (older versions deleted it after a download,
		// or it is damaged): check every piece instead of downloading it all
		// again.
		if hasState {
			cfg.Logger.Warn("ignoring invalid resume state", "err", err)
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
				return nil, fmt.Errorf("%s is already there and holds data that does not match this torrent; move it away or choose another output folder", filepath.Join(cfg.OutputDir, tf.Name))
			}
		}
		t.m.SetCompleted(completed)
		cfg.Logger.Info("no resume state: checked the payload on disk", "pieces", piece.CountCompleted(completed))
	case hasState:
		cfg.Logger.Warn("ignoring invalid resume state", "err", err)
	}
	statePath := piece.StateFilePath(cfg.OutputDir, tf.Name, tf.InfoHash)
	t.m.SetResumePath(statePath)
	if err != nil {
		// Written once the files are open, not on the first piece: the files
		// are ours from now on, even if this run ends before any piece.
		if saveErr := piece.SaveResume(statePath, tf.InfoHash, t.m.Completed()); saveErr != nil {
			t.store.Close()
			return nil, fmt.Errorf("writing resume state: %w", saveErr)
		}
	}
	created = nil // the state file now vouches for them
	t.complete = t.m.CompletedBytes() == t.m.TotalLength()

	peerID := peer.GeneratePeerID()
	t.m.SetLocalID(peerID)
	t.listener, err = session.NewPeerListener(net.JoinHostPort("", strconv.Itoa(cfg.Port)), tf, peerID, t.m)
	if err != nil {
		t.store.Close()
		return nil, fmt.Errorf("listening for inbound peers on port %d: %w", cfg.Port, err)
	}
	if cfg.UTP != nil {
		t.listener.AddListener(cfg.UTP.Listener())
	}
	opts := t.peerOptions()
	t.listener.SetOptions(opts)
	book := session.NewAddrBook(time.Now)
	t.m.SetBanHook(book.BanIP)
	t.swarm = session.NewSwarm(book, t.m, func(ctx context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		return peer.Dial(ctx, tf, ap, peerID, opts)
	})
	t.swarm.Add(cfg.Peers, session.SourceLink)
	t.ann = tracker.NewAnnouncer(tracker.AnnouncerConfig{
		Tiers:   tf.AnnounceTiers,
		Private: tf.Private,
		Request: func(ev tracker.AnnounceEvent) tracker.AnnounceRequest {
			return tracker.AnnounceRequest{
				InfoHash: tf.InfoHash, PeerID: peerID, Port: t.announcePort(), Port6: t.listener.Port(),
				Uploaded: t.m.UploadedBytes(), Downloaded: t.m.SessionDownloadedBytes(),
				Left: t.m.TotalLength() - t.m.CompletedBytes(), Event: ev,
			}
		},
		Peers:   func(a []netip.AddrPort) { t.swarm.Add(a, session.SourceTracker) },
		Starved: t.starved,
	})
	if cfg.PortMap {
		t.mapper = portmap.New(portmap.Config{
			Port:    t.listener.Port(),
			UDP:     cfg.UDP != nil && cfg.UDP.Port() == t.listener.Port(), // one port number for both
			KeyPath: cfg.PortMapKey,
			Logger:  cfg.Logger,
		})
	}
	t.refresh(StateDownloading)
	return t, nil
}

// announcePort is the port IPv4 peers on the internet reach us on: the router's
// once it maps one. shortcut: a mapped port that differs from ours reaches
// trackers at their next regular announce, not at once; routers nearly
// always grant the port asked for.
func (t *Torrent) announcePort() uint16 {
	if t.mapper != nil {
		if s := t.mapper.Status(); s.State == portmap.StateMapped {
			return s.External.Port()
		}
	}
	return t.listener.Port()
}

// dht is the DHT this torrent uses: none on private torrents (BEP 27).
func (t *Torrent) dht() *dht.Server {
	if t.tf.Private {
		return nil
	}
	return t.cfg.DHT
}

// useLSD reports whether this torrent is announced on the local network:
// never a private one (BEP 27).
func (t *Torrent) useLSD() bool { return t.cfg.LSD && !t.tf.Private }

// DHT lookups: one every dhtInterval, announcing us (BEP 5 has peers
// re-announce within 30 minutes), and one a minute while starved or until
// an announce is taken.
const (
	dhtInterval     = 15 * time.Minute
	dhtStarvedRetry = time.Minute
)

func (t *Torrent) dhtLoop(ctx context.Context) {
	var looked, announced time.Time
	tick := time.NewTicker(dhtStarvedRetry)
	defer tick.Stop()
	for {
		now := time.Now()
		announce := now.Sub(announced) >= dhtInterval // until a node takes it, retried every minute
		if announce || now.Sub(looked) >= dhtInterval || t.starved() {
			var port, port6 uint16
			if announce {
				port, port6 = t.announcePort(), t.listener.Port() // no NAT on IPv6
			}
			peers, ok := t.dht().Peers(ctx, dht.ID(t.tf.InfoHash), port, port6)
			if ok {
				announced = now
			}
			looked = now
			t.swarm.Add(peers, session.SourceDHT)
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

// peerOptions launches every connection: our availability message, then
// our extended handshake.
func (t *Torrent) publicPorts(pc *peer.PeerConnection) (tcp, udp uint16) {
	var dhtPort uint16
	if d := t.dht(); d != nil {
		dhtPort = d.Port()
	}
	return publicPorts(pc.AddrPort().Addr(), t.listener.Port(), dhtPort, t.portMapStatus())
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

// transports are how cfg dials peers: uTP first with TCP after it when
// cfg has a uTP socket, else TCP.
func (cfg Config) transports() peer.Transports {
	if cfg.UTP == nil {
		return peer.Transports{}
	}
	tr := peer.Transports{UTP: cfg.UTP.DialContext}
	if !cfg.UTPOnly {
		tr.TCP = peer.DialTCP
	}
	return tr
}

func (t *Torrent) peerOptions() peer.Options {
	m := map[string]int{"ut_metadata": int(peer.ExtMetadataID)}
	if !t.tf.Private {
		m["ut_pex"] = int(peer.ExtPEXID) // BEP 27: no PEX on private torrents
	}
	meta := metadata.NewServer(t.tf.Info)
	var pexIn *pex.Receiver
	if !t.tf.Private {
		pexIn = pex.NewReceiver(func(a []netip.AddrPort) { t.swarm.Add(a, session.SourcePEX) }, time.Now)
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
		Encryption: t.cfg.Encryption,
		Transports: t.cfg.transports(),
		Public:     t.publicPorts,
		First:      t.m.BitfieldMessage,
		Handshake: peer.ExtHandshake{
			M: m, MetadataSize: len(t.tf.Info), Port: t.listener.Port(), Version: clientVersion,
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

// Limits returns the download and upload caps in bytes per second; 0 is
// unlimited.
func (t *Torrent) Limits() (down, up int64) { return t.down.Rate(), t.up.Rate() }

// SetLimits changes the download and upload caps at once; 0 is unlimited.
func (t *Torrent) SetLimits(down, up int64) { t.down.SetRate(down); t.up.SetRate(up) }

// Reannounce asks the trackers for peers now; see tracker.Announcer.
func (t *Torrent) Reannounce() (retryAfter time.Duration, ok bool) { return t.ann.Reannounce() }

// run owns every goroutine of a started Torrent.
func (t *Torrent) run(ctx context.Context) {
	defer close(t.done)
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := t.listener.Run(ctx); err != nil {
			t.cfg.Logger.Error("inbound listener stopped; only outgoing connections from now on", "err", err)
		}
	})
	wg.Go(func() { t.swarm.Run(ctx) })
	wg.Go(func() { t.ann.Run(ctx) })
	if t.mapper != nil {
		wg.Go(func() { t.mapper.Run(ctx) }) // removes the mapping as ctx ends
	}
	if !t.tf.Private {
		wg.Go(func() { pex.Run(ctx, t.m.Peers, pexInterval) })
	}
	if t.dht() != nil {
		wg.Go(func() { t.dhtLoop(ctx) })
	}
	if t.useLSD() {
		wg.Go(func() {
			lsd.Run(ctx, lsd.Config{InfoHash: t.tf.InfoHash, Port: t.listener.Port(), Logger: t.cfg.Logger,
				Peers: func(a []netip.AddrPort) { t.swarm.Add(a, session.SourceLSD) }})
		})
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
	if t.m.CompletedBytes() == t.m.TotalLength() && !t.complete { // not state: Ctrl-C can win the race
		// A "started" answered after the completed event above is still
		// owed one; Event sends only to such trackers.
		t.event(ctx, tracker.EventCompleted)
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
		Name: torrent.Printable(t.m.TorrentName()), State: state,
		TotalLength: t.m.TotalLength(), Completed: t.m.CompletedBytes(),
		Uploaded: t.m.UploadedBytes(), Transferred: t.m.TransferredBytes(),
		PiecesDone: piece.CountCompleted(completed), PiecesTotal: len(completed), Pieces: completed,
		Sources: t.m.SourceSnapshots(), Trackers: t.ann.Snapshot(),
		Listener: t.listener.Snapshot(), PortMap: t.portMapStatus(), Port: t.listener.Port(), SeedingSince: t.seedingSince,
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
	if t.mapper == nil {
		return portmap.Status{State: portmap.StateOff}
	}
	return t.mapper.Status()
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
		t.cfg.Logger.Warn("inbound listener error; still accepting", "err", e)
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
				t.cfg.Logger.Warn("tracker announce failed", "tracker", trackerHost(tr.URL), "err", msg)
			} else {
				t.cfg.Logger.Info("tracker announce ok", "tracker", trackerHost(tr.URL))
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
