package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/session"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tracker"
	"github.com/itxkarthik/swarmrail/internal/tui"
)

const (
	trackerDiscoveryTimeout = 3 * time.Second
	trackerFallbackTimeout  = 10 * time.Second
	// trackerEventTimeout bounds the completed and stopped announces so an
	// unreachable tracker cannot hold up completion or shutdown.
	trackerEventTimeout = 2 * time.Second
)

type announcePeersFunc func(context.Context) ([]netip.AddrPort, error)

// announceToTracker announces to every tracker concurrently and combines their peers.
// When quiet is true, per-tracker diagnostics are not printed to stderr.
func announceToTracker(ctx context.Context, announceURLs []string, request tracker.AnnounceRequest, quiet bool) (tracker.DiscoveryResult, error) {
	discovery, err := tracker.Discover(ctx, announceURLs, request)
	if !quiet {
		for i, result := range discovery.Results {
			if result.Err != nil {
				fmt.Fprintf(os.Stderr, "  tracker %d/%d: %s - %v\n", i+1, len(discovery.Results), result.URL, result.Err)
				continue
			}
			fmt.Fprintf(os.Stderr, "  tracker %d/%d: %s - OK (%d peers, interval %s)\n",
				i+1, len(discovery.Results), result.URL, len(result.Peers), result.Interval)
		}
	}
	return discovery, err
}

// sendTrackerEvent announces a lifecycle event (completed or stopped) to every
// tracker. "stopped" is sent precisely when ctx has been cancelled, so the
// announce runs on a context that keeps ctx's values but not its
// cancellation, bounded by trackerEventTimeout.
func sendTrackerEvent(ctx context.Context, tf *torrent.TorrentFile, m *piece.Manager, peerID [20]byte, port uint16, event tracker.AnnounceEvent, quiet bool) {
	if len(tf.AnnounceList) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), trackerEventTimeout)
	defer cancel()
	completed := m.CompletedBytes()
	_, _ = announceToTracker(ctx, tf.AnnounceList, tracker.AnnounceRequest{
		InfoHash:   tf.InfoHash,
		PeerID:     peerID,
		Port:       port,
		Downloaded: m.SessionDownloadedBytes(),
		Uploaded:   m.UploadedBytes(),
		Left:       m.TotalLength() - completed,
		Event:      event,
	}, quiet)
}

// isComplete reports whether every piece is verified.
func isComplete(m *piece.Manager) bool {
	return piece.CountCompleted(m.Completed()) == m.TotalPieces()
}

// discoverPeers performs a fast announce and, when allowFallback is set and
// it found no peers, one slower retry. Dials stream through the swarm, so
// "no peers at all" is the only failure the retry can still fix.
func discoverPeers(parent context.Context, allowFallback bool, announce announcePeersFunc, setStatus func(string)) ([]netip.AddrPort, error) {
	announceAttempt := func(timeout time.Duration) ([]netip.AddrPort, error) {
		ctx, cancel := context.WithTimeout(parent, timeout)
		defer cancel()
		return announce(ctx)
	}

	setStatus("Connecting trackers...")
	peers, firstErr := announceAttempt(trackerDiscoveryTimeout)
	if len(peers) > 0 || !allowFallback {
		return peers, firstErr
	}
	setStatus("Retrying trackers with extended timeout...")
	peers, retryErr := announceAttempt(trackerFallbackTimeout)
	if len(peers) > 0 {
		return peers, nil
	}
	return peers, errors.Join(firstErr, retryErr)
}

// startSwarm runs a dial loop for m until the returned stop is called; stop
// waits for in-flight dials. Peers m bans for bad pieces are never dialled
// again.
func startSwarm(ctx context.Context, tf *torrent.TorrentFile, m *piece.Manager, peerID [20]byte) (*session.Swarm, func()) {
	book := session.NewAddrBook(time.Now)
	m.SetBanHook(book.BanIP)
	swarm := session.NewSwarm(book, m, func(ctx context.Context, ap netip.AddrPort) (*peer.PeerConnection, error) {
		return peer.Dial(ctx, tf, ap, peerID, m.BitfieldMessage)
	})
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { swarm.Run(ctx); close(done) }()
	return swarm, func() { cancel(); <-done }
}

func run() error {
	port := flag.Int("port", 6881, "listen port for incoming connections (0 picks a free port)")
	output := flag.String("output", "", "output directory (default: current directory)")
	tuiMode := flag.Bool("tui", false, "terminal UI mode")
	preallocate := flag.Bool("preallocate", false, "reserve the full download size on disk before starting")
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "Usage: swarmrail [flags] <torrent-file>")
		fmt.Fprintln(flag.CommandLine.Output(), "\nFlags:")
		flag.PrintDefaults()
	}
	flag.Parse()
	ctx, stop := signalNotifyContext(context.Background())
	defer stop()

	if flag.NArg() < 1 {
		flag.Usage()
		return errUsage
	}
	if *port < 0 || *port > 65535 {
		return fmt.Errorf("invalid listen port %d: must be between 0 and 65535", *port)
	}

	torrentPath := flag.Arg(0)
	torrentData, err := os.ReadFile(torrentPath)
	if err != nil {
		return fmt.Errorf("reading torrent file: %w", err)
	}
	if !*tuiMode {
		fmt.Printf("Read %d bytes from %s\n", len(torrentData), torrentPath)
	}

	tf, err := torrent.Parse(torrentData)
	if err != nil {
		return fmt.Errorf("parsing torrent file: %w", err)
	}

	peerID := peer.GeneratePeerID()
	outputPath := *output
	if outputPath == "" {
		outputPath = "."
	}

	m := piece.NewManager(tf, nil)
	statePath := piece.StateFilePath(outputPath, tf.Name, tf.InfoHash)

	// resume=true: never truncate a payload already on disk.
	store, err := piece.OpenFileStorage(outputPath, tf, true, *preallocate)
	if err != nil {
		return fmt.Errorf("opening output files: %w", err)
	}
	defer store.Close()
	// Resume only from pieces that still match the payload on disk.
	if state, report, err := piece.LoadVerifiedResume(outputPath, tf, store); err == nil {
		completed := piece.CountCompleted(state.Completed)
		if !*tuiMode {
			fmt.Printf("Resuming from %d/%d completed pieces\n", completed, len(tf.PieceHashes))
			if report.ResetPieces > 0 {
				fmt.Printf("Reset %d stale resume piece(s) for redownload\n", report.ResetPieces)
			}
		}
		m.SetCompleted(state.Completed)
	} else if !os.IsNotExist(err) && !*tuiMode {
		fmt.Printf("Warning: ignoring invalid resume state: %v\n", err)
	}

	m.EnablePeriodicSave(statePath, tf.InfoHash)
	peerListener, err := session.NewPeerListener(net.JoinHostPort("", fmt.Sprintf("%d", *port)), tf, peerID, m)
	if err != nil {
		return fmt.Errorf("listening for inbound peers on port %d: %w", *port, err)
	}
	listenCtx, stopListener := context.WithCancel(ctx)
	listenerDone := make(chan error, 1)
	go func() { listenerDone <- peerListener.Run(listenCtx) }()
	defer func() {
		stopListener()
		<-listenerDone
	}()
	announcePort := peerListener.Port()
	if !*tuiMode {
		fmt.Printf("Listening for inbound peers on %s\n", peerListener.Addr())
	}

	if *tuiMode {
		return runTUIFlow(ctx, m, store, statePath, tf, peerID, announcePort, peerListener)
	}

	if len(tf.AnnounceList) == 0 && len(tf.URLList) == 0 && len(tf.HTTPSeeds) == 0 {
		return fmt.Errorf("torrent has no tracker announce URL or webseed URL")
	}
	// Deferred cleanup runs in reverse: stop reannouncing, stop dialling,
	// close peers, then (BEP 3) tell trackers we are leaving.
	defer sendTrackerEvent(ctx, tf, m, peerID, announcePort, tracker.EventStopped, false)
	defer closePeerConnections(m.Peers)
	swarm, stopSwarm := startSwarm(ctx, tf, m, peerID)
	defer stopSwarm()

	var announceResults []tracker.AnnounceResult
	if len(tf.AnnounceList) > 0 {
		fmt.Fprintf(os.Stderr, "  primary: %s\n", tf.Announce)
		announceEvent := tracker.EventStarted
		peers, err := discoverPeers(
			ctx,
			len(tf.URLList) == 0 && len(tf.HTTPSeeds) == 0,
			func(ctx context.Context) ([]netip.AddrPort, error) {
				completed := m.CompletedBytes()
				discovery, announceErr := announceToTracker(ctx, tf.AnnounceList, tracker.AnnounceRequest{
					InfoHash:   tf.InfoHash,
					PeerID:     peerID,
					Port:       announcePort,
					Downloaded: m.SessionDownloadedBytes(),
					Uploaded:   m.UploadedBytes(),
					Left:       m.TotalLength() - completed,
					Event:      announceEvent,
				}, false)
				announceEvent = tracker.EventNone
				announceResults = session.MergeAnnounceResults(announceResults, discovery.Results)
				return discovery.Peers, announceErr
			},
			func(status string) { fmt.Println(status) },
		)
		if err != nil && len(peers) == 0 {
			if len(tf.URLList) == 0 && len(tf.HTTPSeeds) == 0 {
				fmt.Fprintf(os.Stderr, "Warning: tracker discovery failed; waiting for inbound peers: %v\n", err)
			} else {
				fmt.Fprintf(os.Stderr, "Warning: tracker announce failed; falling back to webseeds: %v\n", err)
			}
		}
		fmt.Printf("Got %d peers from tracker\n", len(peers))
		swarm.Add(peers)
	}

	var cancelReannounce context.CancelFunc
	var reannounceDone chan struct{}
	if len(tf.AnnounceList) > 0 {
		var reannounceCtx context.Context
		reannounceCtx, cancelReannounce = context.WithCancel(ctx)
		reannounceDone = make(chan struct{})
		go func() {
			defer close(reannounceDone)
			session.RunPeriodicReannounce(reannounceCtx, session.Config{
				Torrent:        tf,
				PeerID:         peerID,
				Port:           announcePort,
				Manager:        m,
				InitialResults: announceResults,
				Announce: func(ctx context.Context, request tracker.AnnounceRequest) (tracker.DiscoveryResult, error) {
					return announceToTracker(ctx, tf.AnnounceList, request, false)
				},
				AddPeers: swarm.Add,
			})
		}()
		defer func() {
			cancelReannounce()
			<-reannounceDone
		}()
	}
	fmt.Printf("Progress %d/%d pieces (%.1f%%)\n",
		piece.CountCompleted(m.Completed()), len(tf.PieceHashes),
		float64(piece.CountCompleted(m.Completed()))/float64(len(tf.PieceHashes))*100)

	alreadyComplete := isComplete(m)
	if err := m.Run(ctx, store, nil); err != nil {
		return fmt.Errorf("download failed: %w", err)
	}
	if !alreadyComplete {
		sendTrackerEvent(ctx, tf, m, peerID, announcePort, tracker.EventCompleted, false)
	}

	piece.RemoveResume(statePath)
	fmt.Println("Download complete!")
	return nil
}

func runTUIFlow(parent context.Context, m *piece.Manager, store piece.Storage, statePath string, tf *torrent.TorrentFile, peerID [20]byte, port uint16, peerListener *session.PeerListener) error {
	m.SetLogWriter(io.Discard) // suppress stderr progress in TUI mode
	doneCh := make(chan error, 1)
	workerResult := make(chan error, 1)
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var controller *session.ReannounceController
	if len(tf.AnnounceList) > 0 {
		controller = session.NewReannounceController(time.Minute)
	}
	m.SetStatus("Connecting trackers...")

	go func() {
		// Report the result only after every deferred cleanup below (the
		// stopped announce, closing peers, stopping reannounce) has run, so
		// the process cannot exit before shutdown finishes.
		var downloadErr error
		defer func() { workerResult <- downloadErr }()
		defer sendTrackerEvent(ctx, tf, m, peerID, port, tracker.EventStopped, true)
		defer closePeerConnections(m.Peers)
		swarm, stopSwarm := startSwarm(ctx, tf, m, peerID)
		defer stopSwarm()

		var (
			peers           []netip.AddrPort
			announceErr     error
			announceResults []tracker.AnnounceResult
		)
		if len(tf.AnnounceList) > 0 {
			announceEvent := tracker.EventStarted
			peers, announceErr = discoverPeers(
				ctx,
				len(tf.URLList) == 0 && len(tf.HTTPSeeds) == 0,
				func(ctx context.Context) ([]netip.AddrPort, error) {
					controller.MarkAttempt()
					defer controller.FinishAttempt()
					completed := m.CompletedBytes()
					discovery, err := announceToTracker(ctx, tf.AnnounceList, tracker.AnnounceRequest{
						InfoHash:   tf.InfoHash,
						PeerID:     peerID,
						Port:       port,
						Downloaded: m.SessionDownloadedBytes(),
						Uploaded:   m.UploadedBytes(),
						Left:       m.TotalLength() - completed,
						Event:      announceEvent,
					}, true)
					announceEvent = tracker.EventNone
					announceResults = session.MergeAnnounceResults(announceResults, discovery.Results)
					return discovery.Peers, err
				},
				m.SetStatus,
			)
			swarm.Add(peers)
		}

		hasWebseeds := len(tf.URLList) > 0 || len(tf.HTTPSeeds) > 0
		switch {
		case len(peers) > 0:
			m.SetStatus(fmt.Sprintf("Connecting to %d peer(s)", len(peers)))
		case hasWebseeds:
			m.SetStatus(fmt.Sprintf("Downloading with %d webseed(s)", len(tf.URLList)+len(tf.HTTPSeeds)))
		case announceErr != nil:
			m.SetStatus("Tracker discovery failed; waiting for inbound peers")
		default:
			m.SetStatus("Waiting for inbound peers")
		}

		var cancelReannounce context.CancelFunc
		var reannounceDone chan struct{}
		if len(tf.AnnounceList) > 0 {
			var reannounceCtx context.Context
			reannounceCtx, cancelReannounce = context.WithCancel(ctx)
			reannounceDone = make(chan struct{})
			go func() {
				defer close(reannounceDone)
				session.RunPeriodicReannounce(reannounceCtx, session.Config{
					Torrent:        tf,
					PeerID:         peerID,
					Port:           port,
					Manager:        m,
					InitialResults: announceResults,
					Announce: func(ctx context.Context, request tracker.AnnounceRequest) (tracker.DiscoveryResult, error) {
						return announceToTracker(ctx, tf.AnnounceList, request, true)
					},
					Controller: controller,
					AddPeers:   swarm.Add,
				})
			}()
			defer func() {
				cancelReannounce()
				<-reannounceDone
			}()
		}

		alreadyComplete := isComplete(m)
		err := m.Run(ctx, store, nil)
		if err == nil {
			if !alreadyComplete {
				sendTrackerEvent(ctx, tf, m, peerID, port, tracker.EventCompleted, true)
			}
			piece.RemoveResume(statePath)
		}
		downloadErr = err
		doneCh <- err
	}()

	tuiErr := tui.Run(m, doneCh, controller, cancel, peerListener)
	cancel()
	workerErr := <-workerResult
	if tuiErr != nil {
		return tuiErr
	}
	if workerErr != nil && !errors.Is(workerErr, context.Canceled) {
		return workerErr
	}
	return nil
}

var signalNotifyContext = func(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
}

func closePeerConnections(peers func() []*peer.PeerConnection) {
	for _, connection := range peers() {
		connection.Close()
	}
}

// errUsage reports invalid command-line arguments after usage was printed.
var errUsage = errors.New("invalid arguments")

func main() {
	if err := run(); err != nil {
		if errors.Is(err, errUsage) {
			os.Exit(2)
		}
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
