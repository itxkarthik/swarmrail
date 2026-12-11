package session

import (
	"context"
	"fmt"
	"net/netip"
	"time"

	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tracker"
)

const (
	minimumReannounceInterval = time.Minute
	failedReannounceInterval  = 5 * time.Minute
	periodicAnnounceTimeout   = 10 * time.Second
)

type AnnounceFunc func(context.Context, tracker.AnnounceRequest) (tracker.DiscoveryResult, error)

type Config struct {
	Torrent        *torrent.TorrentFile
	PeerID         [20]byte
	Port           uint16
	Manager        *piece.Manager
	InitialResults []tracker.AnnounceResult
	Announce       AnnounceFunc
	Controller     *ReannounceController
	// AddPeers receives every reannounce's peers, usually Swarm.Add.
	AddPeers func([]netip.AddrPort)
}

type reannounceWake uint8

const (
	wakeStopped reannounceWake = iota
	wakePeriodic
	wakeManual
)

type reannounceWaitFunc func(context.Context, time.Duration, <-chan struct{}) reannounceWake

func RunPeriodicReannounce(ctx context.Context, config Config) {
	runPeriodicReannounceWith(ctx, config, waitForReannounce)
}

func runPeriodicReannounceWith(ctx context.Context, config Config, wait reannounceWaitFunc) {
	interval := reannounceInterval(config.InitialResults)
	floor := starvedFloor(config.InitialResults)

	for {
		// Starved (e.g. a slow tracker missed the first announce and the
		// fast one gave dead peers): ask again soon, not after 30 minutes.
		if config.Manager.PeerCount() == 0 && config.Manager.WebSeedCount() == 0 {
			interval = min(interval, floor)
		}
		var requests <-chan struct{}
		if config.Controller != nil {
			requests = config.Controller.Requests()
		}
		wake := wait(ctx, interval, requests)
		if wake == wakeStopped {
			return
		}
		if config.Controller != nil && wake == wakePeriodic {
			config.Controller.MarkAttempt()
		}

		completed := config.Manager.CompletedBytes()
		request := tracker.AnnounceRequest{
			InfoHash:   config.Torrent.InfoHash,
			PeerID:     config.PeerID,
			Port:       config.Port,
			Downloaded: config.Manager.SessionDownloadedBytes(),
			Uploaded:   config.Manager.UploadedBytes(),
			Left:       config.Manager.TotalLength() - completed,
			Event:      tracker.EventNone,
		}

		config.Manager.SetStatus("Reannouncing to trackers...")
		announceCtx, cancelAnnounce := context.WithTimeout(ctx, periodicAnnounceTimeout)
		discovery, err := config.Announce(announceCtx, request)
		cancelAnnounce()
		if config.Controller != nil {
			config.Controller.FinishAttempt()
		}
		if err != nil {
			config.Manager.SetStatus(fmt.Sprintf("Tracker reannounce failed; retrying in %s", failedReannounceInterval))
			interval = failedReannounceInterval
		} else {
			interval = reannounceInterval(discovery.Results)
			floor = starvedFloor(discovery.Results)
			if config.AddPeers != nil && len(discovery.Peers) > 0 {
				config.AddPeers(discovery.Peers)
			}
			if peerCount := len(config.Manager.Peers()); peerCount > 0 {
				config.Manager.SetStatus(fmt.Sprintf("Downloading with %d peer(s)", peerCount))
			} else {
				config.Manager.SetStatus(fmt.Sprintf("Downloading with %d webseed(s)", config.Manager.WebSeedCount()))
			}
		}
	}
}

func waitForReannounce(ctx context.Context, interval time.Duration, requests <-chan struct{}) reannounceWake {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-timer.C:
		return wakePeriodic
	case <-requests:
		return wakeManual
	case <-ctx.Done():
		return wakeStopped
	}
}

func reannounceInterval(results []tracker.AnnounceResult) time.Duration {
	interval := time.Duration(0)
	for _, result := range results {
		if result.Err == nil && result.Interval > interval {
			interval = result.Interval
		}
	}
	if interval == 0 {
		interval = tracker.DefaultAnnounceInterval
	}
	return max(interval, minimumReannounceInterval)
}

// starvedFloor is the soonest we may announce early: our own floor, or the
// largest "min interval" any tracker asked for.
func starvedFloor(results []tracker.AnnounceResult) time.Duration {
	floor := minimumReannounceInterval
	for _, result := range results {
		if result.Err == nil {
			floor = max(floor, result.MinInterval)
		}
	}
	return floor
}

func MergeAnnounceResults(existing, latest []tracker.AnnounceResult) []tracker.AnnounceResult {
	byURL := make(map[string]tracker.AnnounceResult, len(existing)+len(latest))
	order := make([]string, 0, len(existing)+len(latest))
	for _, result := range append(existing, latest...) {
		if _, seen := byURL[result.URL]; !seen {
			order = append(order, result.URL)
		}
		byURL[result.URL] = result
	}
	merged := make([]tracker.AnnounceResult, 0, len(order))
	for _, url := range order {
		merged = append(merged, byURL[url])
	}
	return merged
}
