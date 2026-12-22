package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/itxkarthik/swarmrail/internal/atomicfile"
	"github.com/itxkarthik/swarmrail/internal/dht"
	"github.com/itxkarthik/swarmrail/internal/magnet"
	"github.com/itxkarthik/swarmrail/internal/metadata"
	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/session"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tracker"
)

// provisionalLeft is the "left" we announce while the size is unknown: not
// download progress, only non-zero so trackers don't treat us as a seed and
// withhold seeds.
const provisionalLeft = 16384

// magnetFetchTimeout bounds the metadata fetch; 0 = metadata's default.
var magnetFetchTimeout time.Duration

var errNoSources = errors.New("cannot fetch magnet metadata: no trackers or peers in the link, and the DHT is off")

// CachePath is where OpenMagnet keeps a magnet's metadata as a .torrent.
func CachePath(dir string, ih torrent.InfoHash) string {
	return filepath.Join(dir, ih.String()+".torrent")
}

// OpenMagnet returns the link's torrent: from the cached .torrent in
// cfg.OutputDir if it is valid, else fetched from the link's peers,
// trackers and sh's DHT, with sh's peer ID, and then cached. The link's
// trackers and webseeds, where it has any, replace the cached ones. progress, if not nil, hears how many peers
// have been tried; it may be called concurrently.
func OpenMagnet(ctx context.Context, link magnet.Link, cfg TorrentConfig, sh *Shared, progress func(tried int)) (*torrent.TorrentFile, error) {
	dir := cfg.OutputDir
	if dir == "" {
		dir = "."
	}
	log := sh.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	path := CachePath(dir, link.InfoHash)
	if tf := cachedMagnet(dir, link, log); tf != nil {
		return tf, nil
	}
	if len(link.Trackers) == 0 && len(link.Peers) == 0 && sh.DHT == nil {
		return nil, errNoSources
	}
	info, err := fetchMetadata(ctx, link, sh, progress)
	if err != nil {
		return nil, err
	}
	tf, err := torrent.ParseInfo(info)
	if err != nil {
		return nil, err // hashes right but invalid: nothing to download
	}
	applyLink(tf, link)
	if err := writeCache(path, tf); err != nil {
		log.Warn("could not cache the magnet's metadata", "path", path, "err", err)
	}
	return tf, nil
}

// cachedMagnet is link's torrent from the .torrent cached in dir, nil if
// there is none that matches.
func cachedMagnet(dir string, link magnet.Link, log *slog.Logger) *torrent.TorrentFile {
	path := CachePath(dir, link.InfoHash)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	tf, err := torrent.Parse(data)
	if err != nil || tf.InfoHash != link.InfoHash {
		log.Warn("ignoring cached metadata that does not match the magnet link", "path", path, "err", err)
		return nil
	}
	applyLink(tf, link)
	return tf
}

// fetchMetadata runs the trackers and the fetcher until the info dictionary
// arrives or ctx ends, then tells the trackers we stopped.
func fetchMetadata(ctx context.Context, link magnet.Link, sh *Shared, progress func(int)) ([]byte, error) {
	port, d, enc, tr := int(sh.Port), sh.DHT, sh.Encryption, sh.transports()
	if port == 0 {
		// -port 0: no listener exists yet, and many trackers refuse port 0.
		// Borrow a free port to announce. shortcut: nothing listens on any
		// port during the fetch (as with a fixed -port); peers reach us
		// once the download starts.
		ln, err := net.Listen("tcp", ":0")
		if err != nil {
			return nil, fmt.Errorf("choosing a port to announce: %w", err)
		}
		port = ln.Addr().(*net.TCPAddr).Port
		ln.Close()
	}
	book := session.NewAddrBook(time.Now)
	book.Add(link.Peers, session.SourceLink)
	peerID := sh.PeerID
	if peerID == (peer.PeerID{}) {
		peerID = peer.GeneratePeerID()
	}
	tiers := make([][]string, 0, len(link.Trackers))
	for _, tr := range link.Trackers {
		tiers = append(tiers, []string{tr})
	}
	ann := tracker.NewAnnouncer(tracker.AnnouncerConfig{
		Tiers: tiers,
		Request: func(ev tracker.AnnounceEvent) tracker.AnnounceRequest {
			return tracker.AnnounceRequest{InfoHash: link.InfoHash, PeerID: peerID, Port: uint16(port), Left: provisionalLeft, Event: ev}
		},
		Peers: func(addrs []netip.AddrPort) { book.Add(addrs, session.SourceTracker) },
	})
	annCtx, stopAnn := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { ann.Run(annCtx) })
	if d != nil {
		wg.Go(func() { dhtSearch(annCtx, d, link.InfoHash, book) })
	}
	info, err := metadata.Fetch(ctx, metadata.Config{
		InfoHash: link.InfoHash,
		Book:     book,
		Dial: func(ctx context.Context, ap netip.AddrPort) (net.Conn, peer.Reserved, error) {
			conn, _, r, err := peer.DialHandshake(ctx, link.InfoHash, ap, peerID, enc, tr)
			return conn, r, err
		},
		Timeout:  magnetFetchTimeout,
		Progress: progress,
	})
	stopAnn()
	wg.Wait()
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), trackerEventTimeout)
	defer cancel()
	ann.Event(stopCtx, tracker.EventStopped)
	return info, err
}

// dhtSearch asks the DHT for the link's peers until ctx ends: at once, then
// every dhtStarvedRetry, as the metadata is not here yet.
func dhtSearch(ctx context.Context, d *dht.Server, ih torrent.InfoHash, book *session.AddrBook) {
	tick := time.NewTicker(dhtStarvedRetry)
	defer tick.Stop()
	for {
		peers, _ := d.Peers(ctx, dht.ID(ih), 0, 0)
		book.Add(peers, session.SourceDHT)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// applyLink gives tf the link's trackers (one tier each) and webseeds,
// where the link has any.
func applyLink(tf *torrent.TorrentFile, link magnet.Link) {
	if len(link.Trackers) > 0 {
		tf.Announce = link.Trackers[0]
		tf.AnnounceTiers = nil
		for _, tr := range link.Trackers {
			tf.AnnounceTiers = append(tf.AnnounceTiers, []string{tr})
		}
	}
	if len(link.WebSeeds) > 0 {
		tf.URLList = link.WebSeeds
	}
}

// writeCache writes tf to path atomically: a reader sees the old file or
// the whole new one, and a failure leaves no temporary file behind.
func writeCache(path string, tf *torrent.TorrentFile) error {
	raw, err := torrent.MarshalMetainfo(tf)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return atomicfile.Write(path, raw, 0o644)
}
