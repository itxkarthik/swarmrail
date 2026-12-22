package client

import (
	"log/slog"
	"net/netip"
	"time"

	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/portmap"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
	"github.com/itxkarthik/swarmrail/internal/session"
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
