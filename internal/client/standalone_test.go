package client

import (
	"context"
	"log/slog"
	"net/netip"
	"time"

	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// Config is a test torrent with a session of its own, as one torrent per
// process was before sessions: its own port, so the fake tracker tells
// torrents apart.
type Config struct {
	OutputDir      string
	Port           int
	Preallocate    bool
	SeedRatio      float64
	SeedTime       time.Duration
	NoSeed         bool
	MaxDown, MaxUp int64
	Encryption     mse.Policy
	UTP, UTPOnly   bool
	DHT            *dht.Server // the test's own node, run by the test
	Logger         *slog.Logger
	Storage        piece.Storage
	Peers          []netip.AddrPort
}

// New opens tf in a new session, unstarted. The session closes when ctx
// ends, or at once if opening fails.
func New(ctx context.Context, tf *torrent.TorrentFile, cfg Config) (*Torrent, error) {
	s, err := newSession(context.WithoutCancel(ctx), SessionConfig{Port: cfg.Port, Encryption: cfg.Encryption,
		UTP: cfg.UTP, UTPOnly: cfg.UTPOnly, Logger: cfg.Logger}, hooks{manual: true})
	if err != nil {
		return nil, err
	}
	if cfg.DHT != nil {
		s.sh.DHT = cfg.DHT
	}
	t, err := s.add(ctx, tf, "", TorrentConfig{OutputDir: cfg.OutputDir, Preallocate: cfg.Preallocate,
		SeedRatio: cfg.SeedRatio, SeedTime: cfg.SeedTime, NoSeed: cfg.NoSeed,
		MaxDown: cfg.MaxDown, MaxUp: cfg.MaxUp, Storage: cfg.Storage, Peers: cfg.Peers})
	if err != nil {
		s.Close()
		return nil, err
	}
	context.AfterFunc(ctx, func() { s.Close() })
	return t, nil
}
