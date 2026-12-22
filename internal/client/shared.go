package client

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/lsd"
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

// Shared is what every torrent of a session uses; the session builds it.
type Shared struct {
	PeerID     peer.PeerID
	Port       uint16 // TCP and UDP listen port
	Encryption mse.Policy
	UTP        *utp.Socket // nil: TCP only
	UTPOnly    bool        // dial over uTP alone, for interop tests
	DHT        *dht.Server // nil: none
	PortMap    func() portmap.Status
	Listener   func() session.ListenerSnapshot // nil: none
	Down, Up   *ratelimit.Limiter              // global; parents of each torrent's own
	Logger     *slog.Logger                    // nil discards
}

func (sh *Shared) transports() peer.Transports { return transports(sh.UTP, sh.UTPOnly) }

// transports dial peers over uTP first, then TCP, when there is a uTP
// socket; else over TCP.
func transports(u *utp.Socket, only bool) peer.Transports {
	if u == nil {
		return peer.Transports{}
	}
	tr := peer.Transports{UTP: u.DialContext}
	if !only {
		tr.TCP = peer.DialTCP
	}
	return tr
}

// TorrentConfig is one torrent's own settings.
type TorrentConfig struct {
	OutputDir   string // "" = current directory
	Preallocate bool
	SeedRatio   float64       // stop seeding once uploaded >= ratio x size; 0 = no limit
	SeedTime    time.Duration // stop seeding after this long; 0 = no limit
	NoSeed      bool          // stop as soon as the download completes
	// MaxDown and MaxUp cap this torrent's payload rates in bytes per
	// second; 0 leaves only the session's limit.
	MaxDown, MaxUp int64
	// Storage holds the payload; nil opens the files under OutputDir. The
	// Torrent closes it.
	Storage piece.Storage
	// Peers are dialled besides the trackers' peers, e.g. a magnet's x.pe.
	Peers []netip.AddrPort
}

// Config sets up a Torrent that listens on its own port, as one per
// process did before sessions.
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
	// TCP alone. The torrent takes its listener and closes it on Close.
	UTP *utp.Socket
	// UTPOnly leaves TCP out of dialling, for interop tests.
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

func (cfg Config) transports() peer.Transports { return transports(cfg.UTP, cfg.UTPOnly) }

// New opens tf as Open does, with a listener, port mapping and LSD of its
// own, which run from the first Start until Close.
func New(ctx context.Context, tf *torrent.TorrentFile, cfg Config) (*Torrent, error) {
	tcp, err := net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(cfg.Port)))
	if err != nil {
		return nil, fmt.Errorf("listening for inbound peers on port %d: %w", cfg.Port, err)
	}
	port := uint16(tcp.Addr().(*net.TCPAddr).Port)
	own := &standalone{tcp: tcp, lsd: useLSD(tf, cfg.LSD)}
	sh := &Shared{PeerID: peer.GeneratePeerID(), Port: port, Encryption: cfg.Encryption,
		UTP: cfg.UTP, UTPOnly: cfg.UTPOnly, DHT: cfg.DHT, Logger: cfg.Logger}
	if cfg.PortMap {
		own.mapper = portmap.New(portmap.Config{
			Port:    port,
			UDP:     cfg.UDP != nil && cfg.UDP.Port() == port, // one port number for both
			KeyPath: cfg.PortMapKey,
			Logger:  cfg.Logger,
		})
		sh.PortMap = own.mapper.Status
	}
	t, err := Open(ctx, tf, TorrentConfig{OutputDir: cfg.OutputDir, Preallocate: cfg.Preallocate,
		SeedRatio: cfg.SeedRatio, SeedTime: cfg.SeedTime, NoSeed: cfg.NoSeed,
		MaxDown: cfg.MaxDown, MaxUp: cfg.MaxUp, Storage: cfg.Storage, Peers: cfg.Peers}, sh)
	if err != nil {
		tcp.Close()
		return nil, err
	}
	if cfg.UTP != nil {
		own.utp = cfg.UTP.Listener()
	}
	own.router = session.NewRouter(sh.PeerID, sh.Encryption, selfDir{t})
	sh.Listener = own.router.Snapshot
	t.own = own
	return t, nil
}

// standalone is what a Torrent made by New runs besides its own runs.
type standalone struct {
	tcp, utp net.Listener // utp nil without Config.UTP
	router   *session.Router
	mapper   *portmap.Mapper // nil without Config.PortMap
	lsd      bool

	once   sync.Once
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (o *standalone) start(ctx context.Context, t *Torrent) {
	o.once.Do(func() {
		ctx, o.cancel = context.WithCancel(ctx)
		for _, ln := range []net.Listener{o.tcp, o.utp} {
			if ln == nil {
				continue
			}
			o.wg.Go(func() {
				if err := o.router.Serve(ctx, ln); err != nil {
					t.log.Error("inbound listener stopped; only outgoing connections from now on", "err", err, "network", ln.Addr().Network())
				}
			})
		}
		if o.mapper != nil {
			o.wg.Go(func() { o.mapper.Run(ctx) }) // removes the mapping as ctx ends
		}
		if o.lsd {
			o.wg.Go(func() {
				lsd.Run(ctx, lsd.Config{InfoHash: t.tf.InfoHash, Port: t.sh.Port, Logger: t.log,
					Peers: func(a []netip.AddrPort) { t.addPeers(a, session.SourceLSD) }})
			})
		}
	})
}

func (o *standalone) close() {
	o.once.Do(func() { // never started
		o.cancel = func() {}
		o.tcp.Close()
		if o.utp != nil {
			o.utp.Close()
		}
	})
	o.cancel()
	o.wg.Wait()
}

// selfDir is a standalone Torrent's Directory: itself, while running.
type selfDir struct{ t *Torrent }

func (d selfDir) Running() [][20]byte {
	if d.t.Running() {
		return [][20]byte{d.t.tf.InfoHash}
	}
	return nil
}

func (d selfDir) Inbound(ih torrent.InfoHash) (session.Inbound, bool) {
	if ih != d.t.tf.InfoHash {
		return session.Inbound{}, false
	}
	return d.t.Inbound()
}
