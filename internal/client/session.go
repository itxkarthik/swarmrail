package client

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/lockfile"
	"github.com/itxkarthik/swarmrail/internal/lsd"
	"github.com/itxkarthik/swarmrail/internal/magnet"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/portmap"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
	"github.com/itxkarthik/swarmrail/internal/session"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/udpmux"
	"github.com/itxkarthik/swarmrail/internal/utp"
)

// ID names a torrent in a session: its info hash.
type ID = torrent.InfoHash

var (
	errMetainfoMissing = errors.New("metainfo missing")
	errClosed          = errors.New("session closed")
)

// ErrLocked: another SwarmRail holds the state directory.
var ErrLocked = lockfile.ErrLocked

// ErrNoSources: nothing could find the torrent's peers or data.
var ErrNoSources = errors.New("torrent has no tracker announce URL or webseed URL, and cannot use the DHT or local peer discovery")

// ErrExists: the torrent is already in the session.
var ErrExists = errors.New("torrent is already added")

// SessionConfig sets up a Session.
type SessionConfig struct {
	Port       int // 0 picks a free port, one number for TCP and UDP
	Encryption mse.Policy
	DHT        bool
	LSD        bool
	UTP        bool
	PortMap    bool
	UTPOnly    bool   // dial over uTP alone, for interop tests
	PortMapKey string // file keeping the PCP secret across restarts; "" makes a new one
	// DHTState is the file keeping the DHT node's ID and contacts across
	// runs; "" keeps none.
	DHTState string
	// DHTBootstrap are the routers a new DHT node starts from; nil uses
	// dht.DefaultBootstrap.
	DHTBootstrap []string
	StateDir     string // "" = no persistence
	// Merge, if set, decides the settings: given those saved in StateDir
	// (ok false if none were), it returns the ones to use, which replace
	// the fields above and are saved.
	Merge func(saved Settings, ok bool) Settings
	// MaxDown and MaxUp cap every torrent's payload together, in bytes per
	// second; 0 is unlimited.
	MaxDown, MaxUp int64
	// MaxDownloads and MaxSeeds bound the torrents downloading and seeding
	// at once; 0 is unlimited.
	MaxDownloads, MaxSeeds int
	Logger                 *slog.Logger // nil discards
}

// Session runs many torrents behind one listen port and peer ID, with one
// DHT node, LSD node and port mapping, under shared speed limits.
type Session struct {
	cfg    SessionConfig
	log    *slog.Logger
	sh     *Shared
	ctx    context.Context // the torrents' runs
	ep     *udpmux.Endpoint
	router *session.Router

	stopServices context.CancelFunc
	services     sync.WaitGroup
	stopUDP      context.CancelFunc
	udpDone      chan struct{}

	lock     *lockfile.Lock // held while StateDir is ours
	settings Settings       // under mu
	saveMu   sync.Mutex     // one save at a time
	sealed   bool           // under saveMu: Close has saved, nothing may after

	hooks    hooks
	wake     chan struct{} // asks the loop to schedule now
	lsdWake  chan struct{} // asks LSD to announce: a torrent started
	stopLoop context.CancelFunc
	loopDone chan struct{}

	// ctl serializes every change: Add, Remove, the controls and each
	// scheduling pass. Item fields change under ctl and mu both, so
	// either is enough to read them.
	ctl    sync.Mutex
	mu     sync.Mutex
	items  []*item // queue order
	closed bool
}

// hooks are what tests replace.
type hooks struct {
	now   func() time.Time
	fetch func(context.Context, magnet.Link, TorrentConfig) (*torrent.TorrentFile, error)
	// manual: no scheduler loop; the caller starts and stops torrents.
	manual bool
}

// item is one torrent of the session.
type item struct {
	e    entry // what session.json keeps of it
	id   ID
	name string
	link *magnet.Link         // a magnet's, to fetch its metadata
	tf   *torrent.TorrentFile // nil while its magnet fetches metadata
	t    *Torrent             // nil while fetching, or if it failed to open
	err  error                // why it stopped or failed to open

	// The scheduler's.
	now       bool // RunNow: no slot needed, until the session ends
	running   bool // we started its run and it has not ended
	slot      bool
	slotSeed  bool // the pool slot is from
	slotSince time.Time
	idle      bool
	checking  bool       // Recheck is hashing its payload
	samples   []upSample // uploaded totals over the last idleWindow
	fetch     *fetch     // the metadata fetch under way
	retryAt   time.Time  // when a fetch that found no peer is tried again
}

// Entry is one torrent of a session as List shows it.
type Entry struct {
	ID       ID
	Name     string
	State    State
	Position int    // in the queue, from 0
	Stats    *Stats // nil while fetching metadata or failed
	Err      error  // with StateError: why
	Retrying bool   // with StateError: it is tried again by itself
	Force    bool   // force-started: runs without a slot
	MaxDown  int64  // its own limits, bytes/s; 0 is unlimited
	MaxUp    int64
}

// NewSession binds the listen port, TCP and, for the DHT or uTP, UDP, and
// starts the DHT, LSD and port mapping as cfg asks. Torrents run until
// ctx ends or Close.
func NewSession(ctx context.Context, cfg SessionConfig) (*Session, error) {
	return newSession(ctx, cfg, hooks{})
}

func newSession(ctx context.Context, cfg SessionConfig, h hooks) (_ *Session, err error) {
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	var lock *lockfile.Lock
	var saved sessionFile
	if cfg.StateDir != "" {
		// Locked before anything is read: a second SwarmRail on this
		// directory would write over the first's queue.
		if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
			return nil, err
		}
		if lock, err = lockfile.Acquire(filepath.Join(cfg.StateDir, "lock")); err != nil {
			return nil, fmt.Errorf("state directory %s: %w", cfg.StateDir, err)
		}
		defer func() {
			if err != nil {
				lock.Release()
			}
		}()
		if saved, err = loadSession(cfg.StateDir); err != nil {
			return nil, err
		}
		if cfg.DHTState == "" {
			// One node per state directory: the lock keeps it to one process.
			cfg.DHTState = filepath.Join(cfg.StateDir, "dht.dat")
		}
	}
	if cfg.Merge != nil {
		saved.Settings = cfg.Merge(saved.Settings, saved.Version != 0)
		if err := cfg.apply(saved.Settings); err != nil {
			return nil, err
		}
	}
	port := cfg.Port
	if port == 0 && (cfg.DHT || cfg.UTP) {
		// One number for TCP and UDP, so the router maps both.
		var err error
		if port, err = freePort(); err != nil {
			return nil, err
		}
	}
	tcp, err := net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("listening for inbound peers on port %d: %w", port, err)
	}
	port = tcp.Addr().(*net.TCPAddr).Port
	s := &Session{cfg: cfg, log: log, ctx: ctx, lock: lock, settings: saved.Settings, hooks: h, wake: make(chan struct{}, 1), lsdWake: make(chan struct{}, 1)}
	if s.hooks.now == nil {
		s.hooks.now = time.Now
	}
	if s.hooks.fetch == nil {
		s.hooks.fetch = func(ctx context.Context, link magnet.Link, cfg TorrentConfig) (*torrent.TorrentFile, error) {
			return OpenMagnet(ctx, link, cfg, s.sh, nil)
		}
	}
	s.sh = &Shared{PeerID: peer.GeneratePeerID(), Port: uint16(port), Encryption: cfg.Encryption,
		UTPOnly: cfg.UTPOnly, Logger: log, Down: ratelimit.New(cfg.MaxDown), Up: ratelimit.New(cfg.MaxUp)}
	listeners := []net.Listener{tcp}
	if cfg.DHT || cfg.UTP {
		if ep, err := udpmux.Open(port, log); err != nil {
			log.Warn("UDP off: cannot listen", "port", port, "err", err)
		} else {
			s.ep = ep
			if cfg.UTP {
				s.sh.UTP = utp.NewSocket(ep, ep.Port())
				ep.Route(utp.Valid, s.sh.UTP.Handle)
				listeners = append(listeners, s.sh.UTP.Listener())
			}
			if cfg.DHT {
				boot := cfg.DHTBootstrap
				if boot == nil {
					boot = dht.DefaultBootstrap
				}
				if d, err := dht.New(dht.Config{StatePath: cfg.DHTState, Bootstrap: boot, Logger: log}, ep); err != nil {
					log.Warn("DHT off", "err", err)
				} else {
					ep.Route(dht.IsPacket, d.HandlePacket)
					s.sh.DHT = d
				}
			}
		}
	}
	var mapper *portmap.Mapper
	if cfg.PortMap {
		mapper = portmap.New(portmap.Config{Port: uint16(port), UDP: s.ep != nil, KeyPath: cfg.PortMapKey, Logger: log})
		s.sh.PortMap = mapper.Status
	}
	s.router = session.NewRouter(s.sh.PeerID, cfg.Encryption, s)
	s.sh.Listener = s.router.Snapshot

	if cfg.StateDir != "" {
		s.restore(saved) // before anything below reads the queue
	}

	svcCtx, stop := context.WithCancel(ctx)
	s.stopServices = stop
	for _, ln := range listeners {
		s.services.Go(func() {
			if err := s.router.Serve(svcCtx, ln); err != nil {
				log.Error("inbound listener stopped; only outgoing connections from now on", "err", err, "network", ln.Addr().Network())
			}
		})
	}
	if mapper != nil {
		s.services.Go(func() { mapper.Run(svcCtx) }) // removes the mapping as svcCtx ends
	}
	if d := s.sh.DHT; d != nil {
		s.services.Go(func() { d.Run(svcCtx) }) // saves its state as svcCtx ends
	}
	if cfg.LSD {
		s.services.Go(func() {
			lsd.Run(svcCtx, lsd.Config{InfoHashes: s.lsdHashes, Port: uint16(port), Logger: log, Peers: s.lsdPeers, Wake: s.lsdWake})
		})
	}
	if s.ep != nil {
		// Outlives the services: uTP connections closing still send.
		udpCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
		s.stopUDP, s.udpDone = stop, make(chan struct{})
		go func() { s.ep.Run(udpCtx); close(s.udpDone) }()
	}
	loopCtx, stop := context.WithCancel(ctx)
	s.stopLoop, s.loopDone = stop, make(chan struct{})
	if s.hooks.manual {
		close(s.loopDone)
	} else {
		s.reschedule()
		go s.loop(loopCtx)
	}
	return s, nil
}

// restore reopens the saved queue. An entry that cannot open stays in it,
// failed with its reason; metainfo no entry names is a cut-short Add's,
// and goes, unless the session file itself is gone.
func (s *Session) restore(saved sessionFile) {
	keep := map[string]bool{}
	for _, e := range saved.Torrents {
		it := &item{e: e, name: e.InfoHash}
		keep[e.InfoHash+".torrent"] = true
		s.items = append(s.items, it)
		ih, err := hex.DecodeString(e.InfoHash)
		if err != nil || len(ih) != len(it.id) {
			it.err = fmt.Errorf("bad info hash %q", e.InfoHash)
			continue
		}
		copy(it.id[:], ih)
		if link, err := magnet.Parse(e.Source); err == nil && link.InfoHash == it.id {
			it.link, it.name = &link, linkName(link)
		}
		tf, err := loadMetainfo(s.cfg.StateDir, it.id)
		if errors.Is(err, fs.ErrNotExist) {
			if it.link != nil {
				continue // fetches again once scheduled
			}
			err = errMetainfoMissing
		}
		if err != nil {
			it.err = err
			continue
		}
		it.tf, it.name = tf, torrent.Printable(tf.Name)
	}
	// Opened once all are known: an overlap shows whatever the order.
	for _, it := range s.items {
		if it.tf == nil {
			continue
		}
		it.t, it.err = s.open(it, it.tf, openOptions{saved: it.e.Opened})
	}
	if saved.Version == 0 {
		return
	}
	files, _ := os.ReadDir(filepath.Join(s.cfg.StateDir, "torrents"))
	for _, f := range files {
		if !keep[f.Name()] && strings.HasSuffix(f.Name(), ".torrent") {
			os.Remove(filepath.Join(s.cfg.StateDir, "torrents", f.Name()))
		}
	}
}

// open opens it's payload as tf, unless its files are another torrent's.
// Callers hold ctl.
func (s *Session) open(it *item, tf *torrent.TorrentFile, o openOptions) (*Torrent, error) {
	// Unknown when a magnet is added: one that proves private may have none.
	if !it.e.Opened && !s.hasSources(tf, it.config().Peers) {
		return nil, ErrNoSources
	}
	if err := s.overlap(it, it.e.SaveDir, tf); err != nil {
		return nil, err
	}
	var t *Torrent
	if o.saved {
		t = openSaved(tf, it.config(), s.sh)
	} else {
		var err error
		if t, err = open(s.ctx, tf, it.config(), s.sh, o); err != nil {
			return nil, err
		}
	}
	t.SetSeedProgress(it.e.Uploaded, it.e.Seeded)
	s.set(func() { it.e.Opened = true })
	return t, nil
}

// SourceName names a source given to Add for people and logs: a magnet
// link itself can hold a tracker's passkey.
func SourceName(source string) string {
	if !strings.HasPrefix(source, "magnet:") {
		return torrent.Printable(source)
	}
	link, err := magnet.Parse(source)
	if err != nil {
		return "magnet link"
	}
	return linkName(link)
}

func linkName(link magnet.Link) string {
	if link.Name != "" {
		return torrent.Printable(link.Name)
	}
	return link.InfoHash.String()
}

// apply sets c's fields from st.
func (c *SessionConfig) apply(st Settings) error {
	if st.Encryption != "" {
		enc, err := mse.ParsePolicy(st.Encryption)
		if err != nil {
			return err
		}
		c.Encryption = enc
	}
	c.Port, c.DHT, c.LSD, c.UTP, c.PortMap = st.Port, st.DHT, st.LSD, st.UTP, st.PortMap
	c.MaxDown, c.MaxUp, c.MaxDownloads, c.MaxSeeds = st.MaxDown, st.MaxUp, st.MaxDownloads, st.MaxSeeds
	return nil
}

// Settings are the session's settings, as saved.
func (s *Session) Settings() Settings {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.settings
}

// config is the TorrentConfig it was added with; a magnet's x.pe peers
// are dialled for the download too.
func (it *item) config() TorrentConfig {
	c := it.e.config()
	if it.link != nil {
		c.Peers = it.link.Peers
	}
	return c
}

// hasSources reports whether anything can find tf's peers or data: never
// the DHT or LSD for a private torrent (BEP 27).
func (s *Session) hasSources(tf *torrent.TorrentFile, peers []netip.AddrPort) bool {
	discover := s.sh.DHT != nil || s.cfg.LSD
	return len(tf.AnnounceTiers) > 0 || len(tf.URLList) > 0 || len(tf.HTTPSeeds) > 0 || len(peers) > 0 || discover && !tf.Private
}

// config is the TorrentConfig e was added with.
func (e entry) config() TorrentConfig {
	return TorrentConfig{OutputDir: e.SaveDir, Preallocate: e.Preallocate, SeedRatio: e.SeedRatio,
		SeedTime: e.SeedTime, NoSeed: e.NoSeed, MaxDown: e.MaxDown, MaxUp: e.MaxUp}
}

// freePort finds a port number free for both TCP and UDP. shortcut:
// another program may take it before we listen; NewSession then fails
// clearly.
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

// find is id's item, nil if none. Callers hold mu.
func (s *Session) find(id ID) *item {
	for _, it := range s.items {
		if it.id == id {
			return it
		}
	}
	return nil
}

// get is the open torrent id names, nil if none.
func (s *Session) get(id ID) *Torrent {
	s.mu.Lock()
	defer s.mu.Unlock()
	if it := s.find(id); it != nil {
		return it.t
	}
	return nil
}

// all are the session's open torrents.
func (s *Session) all() []*Torrent {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*Torrent
	for _, it := range s.items {
		if it.t != nil {
			out = append(out, it.t)
		}
	}
	return out
}

// Running is the router's: the info hashes of running torrents.
func (s *Session) Running() [][20]byte {
	var out [][20]byte
	for _, t := range s.all() {
		if t.Running() {
			out = append(out, t.tf.InfoHash)
		}
	}
	return out
}

// Inbound is the router's: the running torrent ih names.
func (s *Session) Inbound(ih torrent.InfoHash) (session.Inbound, bool) {
	if t := s.get(ih); t != nil {
		return t.Inbound()
	}
	return session.Inbound{}, false
}

// lsdHashes are the torrents LSD announces: running public ones.
func (s *Session) lsdHashes() [][20]byte {
	var out [][20]byte
	for _, t := range s.all() {
		if useLSD(t.tf, true) && t.Running() {
			out = append(out, t.tf.InfoHash)
		}
	}
	return out
}

func (s *Session) lsdPeers(ih [20]byte, peers []netip.AddrPort) {
	if t := s.get(ih); t != nil && useLSD(t.tf, true) {
		t.addPeers(peers, session.SourceLSD)
	}
}

// begin takes ctl for a control, unless the session has closed: another
// process may own its files by then.
func (s *Session) begin() error {
	s.ctl.Lock()
	if s.closed {
		s.ctl.Unlock()
		return errClosed
	}
	return nil
}

// Add adds the torrent source names, a magnet link or a .torrent file, at
// the end of the queue, where it starts once it has a slot. A magnet
// without cached metadata fetches it first, in a download slot. A torrent
// already in the session returns its ID and ErrExists.
func (s *Session) Add(ctx context.Context, source string, cfg TorrentConfig) (ID, error) {
	if err := s.begin(); err != nil {
		return ID{}, err
	}
	defer s.ctl.Unlock()
	defer s.pass()
	if !strings.HasPrefix(source, "magnet:") {
		raw, err := os.ReadFile(source)
		if err != nil {
			return ID{}, fmt.Errorf("reading torrent file: %w", err)
		}
		tf, err := torrent.Parse(raw)
		if err != nil {
			return ID{}, fmt.Errorf("%s: %w", source, err)
		}
		if !s.hasSources(tf, nil) {
			return ID{}, ErrNoSources
		}
		if abs, err := filepath.Abs(source); err == nil {
			source = abs
		}
		_, err = s.add(ctx, tf, source, cfg)
		return tf.InfoHash, err
	}
	link, err := magnet.Parse(source)
	if err != nil {
		return ID{}, err
	}
	if cfg.OutputDir, err = filepath.Abs(cmp.Or(cfg.OutputDir, ".")); err != nil {
		return ID{}, err
	}
	if tf := cachedMagnet(cfg.OutputDir, link, s.log); tf != nil {
		if !s.hasSources(tf, link.Peers) {
			return ID{}, ErrNoSources
		}
		cfg.Peers = link.Peers
		_, err := s.add(ctx, tf, source, cfg)
		return link.InfoHash, err
	}
	if len(link.Trackers) == 0 && len(link.Peers) == 0 && s.sh.DHT == nil {
		return ID{}, ErrNoSources
	}
	it := &item{e: newEntry(link.InfoHash, source, cfg), id: link.InfoHash, name: linkName(link), link: &link}
	return link.InfoHash, s.insert(it)
}

// AddTorrent adds tf, verifying any payload already on disk, at the end of
// the queue, where it starts once it has a slot.
func (s *Session) AddTorrent(ctx context.Context, tf *torrent.TorrentFile, cfg TorrentConfig) (ID, error) {
	if err := s.begin(); err != nil {
		return ID{}, err
	}
	defer s.ctl.Unlock()
	defer s.pass()
	_, err := s.add(ctx, tf, "", cfg)
	return tf.InfoHash, err
}

func newEntry(id ID, source string, cfg TorrentConfig) entry {
	return entry{InfoHash: id.String(), Source: source, SaveDir: cfg.OutputDir, SeedRatio: cfg.SeedRatio,
		SeedTime: cfg.SeedTime, NoSeed: cfg.NoSeed, Preallocate: cfg.Preallocate, MaxDown: cfg.MaxDown, MaxUp: cfg.MaxUp}
}

// add opens tf into the session, unstarted. For a crash at any point to
// leave a state the next start understands, the metainfo is saved before
// the entry naming it. Callers hold ctl.
func (s *Session) add(ctx context.Context, tf *torrent.TorrentFile, source string, cfg TorrentConfig) (*Torrent, error) {
	s.mu.Lock()
	dup := s.find(tf.InfoHash) != nil
	s.mu.Unlock()
	if dup {
		return nil, ErrExists
	}
	var err error
	if cfg.OutputDir, err = filepath.Abs(cmp.Or(cfg.OutputDir, ".")); err != nil {
		return nil, err
	}
	if err := s.overlap(nil, cfg.OutputDir, tf); err != nil {
		return nil, err
	}
	if s.cfg.StateDir != "" {
		if err := saveMetainfo(s.cfg.StateDir, tf); err != nil {
			return nil, fmt.Errorf("saving the torrent's metainfo: %w", err)
		}
	}
	t, err := Open(ctx, tf, cfg, s.sh)
	if err != nil {
		return nil, err
	}
	it := &item{e: newEntry(tf.InfoHash, source, cfg), id: tf.InfoHash, name: torrent.Printable(tf.Name), tf: tf, t: t}
	it.e.Opened = true
	if link, err := magnet.Parse(source); err == nil { // from cached metadata
		it.link = &link
	}
	if err := s.insert(it); err != nil {
		t.Close()
		return nil, err
	}
	return t, nil
}

// insert puts it at the end of the queue and saves the queue.
func (s *Session) insert(it *item) error {
	s.mu.Lock()
	if s.find(it.id) != nil {
		s.mu.Unlock()
		return ErrExists
	}
	s.items = append(s.items, it)
	s.mu.Unlock()
	if err := s.save(); err != nil {
		s.mu.Lock()
		s.items = slices.DeleteFunc(s.items, func(x *item) bool { return x == it })
		s.mu.Unlock()
		return err
	}
	return nil
}

// claims are paths and the torrent using each, by lower-cased path: names
// differing only in case are one file on some disks.
type claims map[string][]claim

type claim struct{ path, name string }

func (c claims) add(path, name string) {
	k := strings.ToLower(path)
	if !slices.ContainsFunc(c[k], func(x claim) bool { return x.path == path }) {
		c[k] = append(c[k], claim{path, name})
	}
}

// owner is the torrent using path, or using the same file under a name in
// another case.
func (c claims) owner(path string) (string, bool) {
	for _, x := range c[strings.ToLower(path)] {
		if x.path == path || sameFile(x.path, path) {
			return x.name, true
		}
	}
	return "", false
}

func sameFile(a, b string) bool {
	fa, errA := os.Stat(a)
	fb, errB := os.Stat(b)
	return errA == nil && errB == nil && os.SameFile(fa, fb)
}

// realDir is dir with its symlinks resolved, as far as it exists; known
// caches results. shortcut: a folder mounted at two paths still looks like
// two; compare os.SameFile of folders if that comes up.
func realDir(dir string, known map[string]string) string {
	if r, ok := known[dir]; ok {
		return r
	}
	r, err := filepath.EvalSymlinks(dir)
	if parent := filepath.Dir(dir); err != nil && parent != dir {
		r = filepath.Join(realDir(parent, known), filepath.Base(dir))
	} else if err != nil {
		r = dir
	}
	known[dir] = r
	return r
}

// overlap refuses tf in dir if one of its files is, or is in, or holds,
// a file of a torrent other than self: they would write over each other.
// Callers hold ctl.
func (s *Session) overlap(self *item, dir string, tf *torrent.TorrentFile) error {
	files, dirs, resolved := claims{}, claims{}, map[string]string{}
	paths := func(dir string, tf *torrent.TorrentFile) []string {
		out := piece.PayloadPaths(dir, tf)
		for i, p := range out {
			out[i] = filepath.Join(realDir(filepath.Dir(p), resolved), filepath.Base(p))
		}
		return out
	}
	for _, it := range s.items {
		if it == self || it.tf == nil || !it.e.Opened {
			continue // one that never opened has no files, whatever is there
		}
		for _, p := range paths(it.e.SaveDir, it.tf) {
			files.add(p, it.name)
			for d := filepath.Dir(p); d != filepath.Dir(d); d = filepath.Dir(d) {
				dirs.add(d, it.name)
			}
		}
	}
	for _, p := range paths(dir, tf) {
		owner, ok := files.owner(p)
		if !ok {
			owner, ok = dirs.owner(p)
		}
		for d := filepath.Dir(p); !ok && d != filepath.Dir(d); d = filepath.Dir(d) {
			owner, ok = files.owner(d)
		}
		if ok {
			return fmt.Errorf("%s is already used by %q", p, owner)
		}
	}
	return nil
}

// save writes the queue to session.json, if the session keeps one.
func (s *Session) save() error {
	if s.cfg.StateDir == "" {
		return nil
	}
	s.saveMu.Lock() // the last snapshot taken is the last written
	defer s.saveMu.Unlock()
	if s.sealed {
		return errClosed
	}
	s.mu.Lock()
	f := sessionFile{Version: sessionVersion, Settings: s.settings}
	for _, it := range s.items {
		f.Torrents = append(f.Torrents, it.e)
	}
	s.mu.Unlock()
	if err := saveSession(s.cfg.StateDir, f); err != nil {
		return fmt.Errorf("saving the session: %w", err)
	}
	return nil
}

// Remove takes torrent id out of the session, stopping it, and with
// deleteData deletes its payload and state files. Only its own files go:
// other files in its folders stay, and a torrent that never opened has
// none.
func (s *Session) Remove(id ID, deleteData bool) error {
	if err := s.begin(); err != nil {
		return err
	}
	defer s.ctl.Unlock()
	defer s.pass() // its slot goes to the next
	s.mu.Lock()
	i := slices.IndexFunc(s.items, func(it *item) bool { return it.id == id })
	if i < 0 {
		s.mu.Unlock()
		return fmt.Errorf("torrent %s is not in the session", id)
	}
	it := s.items[i]
	s.items = slices.Delete(s.items, i, i+1)
	s.mu.Unlock()
	// Entry first, then metainfo, then data: cut short, it leaves an
	// orphan metainfo the next start cleans, never an entry without one.
	if err := s.save(); err != nil {
		s.mu.Lock()
		s.items = slices.Insert(s.items, min(i, len(s.items)), it)
		s.mu.Unlock()
		return err
	}
	if it.fetch != nil {
		it.fetch.stop() // metadata that arrived meanwhile is not wanted
	}
	var errs []error
	if it.t != nil {
		errs = append(errs, it.t.Close())
	}
	if s.cfg.StateDir != "" {
		if err := os.Remove(metainfoPath(s.cfg.StateDir, id)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if deleteData && it.tf != nil && it.e.Opened {
		if err := s.overlap(nil, it.e.SaveDir, it.tf); err != nil {
			errs = append(errs, fmt.Errorf("data kept: %w", err))
		} else {
			errs = append(errs, piece.RemovePayload(it.e.SaveDir, it.tf))
		}
	}
	return errors.Join(errs...)
}

// List is the session's torrents in queue order.
func (s *Session) List() []Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Entry, len(s.items))
	for i, it := range s.items {
		e := Entry{ID: it.id, Name: it.name, Position: i, Err: it.err, Retrying: it.err != nil && !it.retryAt.IsZero(), Force: it.e.Force, MaxDown: it.e.MaxDown, MaxUp: it.e.MaxUp}
		checking := it.checking || it.running && it.t.checking.Load() // before Stats: once false, they are checked
		if it.t != nil {
			e.Stats = it.t.Stats()
		}
		switch {
		case checking:
			e.State = StateChecking
		case it.err != nil:
			e.State = StateError
		case it.e.Paused:
			e.State = StatePaused
		case it.e.Finished:
			e.State = StateFinished
		case it.fetch != nil:
			e.State = StateFetching
		case !it.running:
			e.State = StateQueued
		case it.idle:
			e.State = StateSeedingIdle
		case it.t.done():
			e.State = StateSeeding
		default:
			e.State = StateDownloading
		}
		out[i] = e
	}
	return out
}

// Torrent returns the latest snapshot of torrent id.
func (s *Session) Torrent(id ID) (*Stats, bool) {
	if t := s.get(id); t != nil {
		return t.Stats(), true
	}
	return nil, false
}

// Wait blocks until torrent id's run ends, on its own (seed limit, NoSeed,
// a storage error) or because the session stops, and returns the error
// that ended it.
func (s *Session) Wait(id ID) error {
	if t := s.get(id); t != nil {
		return t.Wait()
	}
	return nil
}

// Reannounce asks torrent id's trackers for peers now; see
// tracker.Announcer.
func (s *Session) Reannounce(id ID) (retryAfter time.Duration, ok bool) {
	if t := s.get(id); t != nil {
		return t.Reannounce()
	}
	return 0, false
}

// UsesDHT reports whether the session's DHT node runs.
func (s *Session) UsesDHT() bool { return s.sh.DHT != nil }

// GlobalLimits returns the session's download and upload caps in bytes
// per second; 0 is unlimited.
func (s *Session) GlobalLimits() (down, up int64) { return s.sh.Down.Rate(), s.sh.Up.Rate() }

// SetGlobalLimits changes them at once, and saves them.
func (s *Session) SetGlobalLimits(down, up int64) {
	s.sh.Down.SetRate(down)
	s.sh.Up.SetRate(up)
	s.mu.Lock()
	s.settings.MaxDown, s.settings.MaxUp = down, up
	s.mu.Unlock()
	if err := s.save(); err != nil {
		s.log.Warn("could not save the session", "err", err)
	}
}

// Close stops and closes every torrent, telling trackers they left, then
// the listeners, DHT, LSD and port mapping. Calling it again does nothing.
func (s *Session) Close() error {
	s.stopLoop()
	<-s.loopDone
	s.ctl.Lock()
	defer s.ctl.Unlock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	items := slices.Clone(s.items)
	s.mu.Unlock()
	errs := make([]error, len(items))
	var wg sync.WaitGroup
	for i, it := range items { // their stopped announces in parallel
		s.stopFetch(it)
		if it.t != nil {
			wg.Go(func() { errs[i] = it.t.Close() })
		}
	}
	wg.Wait()
	for _, it := range items {
		if it.running {
			s.takeRun(it)
		} else {
			s.keepProgress(it)
		}
	}
	errs = append(errs, s.save())
	s.saveMu.Lock()
	s.sealed = true // SetGlobalLimits does not wait for ctl
	s.saveMu.Unlock()
	s.stopServices()
	s.services.Wait()
	if s.sh.UTP != nil {
		s.sh.UTP.Close()
	}
	if s.ep != nil {
		s.stopUDP()
		<-s.udpDone
	}
	if s.lock != nil {
		s.lock.Release()
	}
	return errors.Join(errs...)
}
