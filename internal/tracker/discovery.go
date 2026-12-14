package tracker

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

const defaultAnnounceTimeout = 5 * time.Second

const DefaultAnnounceInterval = 30 * time.Minute

type AnnounceEvent uint32

const (
	EventNone AnnounceEvent = iota
	EventCompleted
	EventStarted
	EventStopped
)

func (e AnnounceEvent) HTTPValue() string {
	switch e {
	case EventCompleted:
		return "completed"
	case EventStarted:
		return "started"
	case EventStopped:
		return "stopped"
	default:
		return ""
	}
}

type AnnounceRequest struct {
	InfoHash   torrent.InfoHash
	PeerID     peer.PeerID
	Port       uint16
	Uploaded   uint64
	Downloaded uint64
	Left       uint64
	Event      AnnounceEvent
	// Key identifies this client across IP changes. Zero means the
	// process-wide session key.
	Key uint32
	// TrackerID echoes the tracker's "tracker id" from an earlier reply.
	TrackerID string
}

type AnnounceResponse struct {
	Peers    []netip.AddrPort
	Interval time.Duration
	// MinInterval is the tracker's "min interval": never announce sooner.
	MinInterval time.Duration
	TrackerID   string // "tracker id", to echo on later announces
	Warning     string // "warning message", sanitised for display
}

func announceOne(ctx context.Context, announceURL string, request AnnounceRequest) (AnnounceResponse, error) {
	response, err := announceByScheme(ctx, announceURL, request)
	return response, redactURL(err)
}

// redactURL drops the URL that net/url and net/http put in their errors: a
// private tracker's passkey is in it, and so are our peer id and key.
func redactURL(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s: %w", ue.Op, ue.Err)
	}
	return err
}

func announceByScheme(ctx context.Context, announceURL string, request AnnounceRequest) (AnnounceResponse, error) {
	parsed, err := url.Parse(announceURL)
	if err != nil {
		return AnnounceResponse{}, fmt.Errorf("parsing tracker URL: %w", err)
	}

	switch parsed.Scheme {
	case "http", "https":
		return announceHTTP(ctx, announceURL, request)
	case "udp":
		return announceUDP(ctx, parsed.Host, request)
	default:
		return AnnounceResponse{}, fmt.Errorf("unsupported tracker scheme %q", parsed.Scheme)
	}
}
