package tracker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"sync"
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
	InfoHash torrent.InfoHash
	PeerID   peer.PeerID
	Port     uint16
	// Port6 is the port for the IPv6 announce, which no NAT rewrites: the
	// listen port when Port is one the router mapped. 0 means Port.
	Port6      uint16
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
	Counts      Counts // seeds and leechers, when the tracker said
}

func announceOne(ctx context.Context, announceURL string, request AnnounceRequest) (AnnounceResponse, error) {
	response, err := announceByScheme(ctx, announceURL, request)
	if err == nil && !response.Counts.Known && request.Event != EventStopped {
		if c, err := scrapeHTTP(ctx, announceURL, request.InfoHash); err == nil { // best effort
			response.Counts = c
		}
	}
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

	forFamily := func(family string) AnnounceRequest {
		r := request
		if family == "ip6" && r.Port6 != 0 {
			r.Port = r.Port6
		}
		return r
	}
	var send func(ctx context.Context, family string) (AnnounceResponse, error)
	switch parsed.Scheme {
	case "http", "https":
		send = func(ctx context.Context, family string) (AnnounceResponse, error) {
			return announceHTTP(ctx, httpClients[family], announceURL, forFamily(family))
		}
	case "udp":
		send = func(ctx context.Context, family string) (AnnounceResponse, error) {
			return announceUDP(ctx, family, parsed.Host, forFamily(family))
		}
	default:
		return AnnounceResponse{}, fmt.Errorf("unsupported tracker scheme %q", parsed.Scheme)
	}
	// BEP 7: announce on each family the tracker has, so it learns both our
	// addresses; many trackers only return peers of the asking family.
	// Once one family has answered, the other gets familyGrace: a family
	// that drops packets must not hold every announce to its timeout.
	fctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answered := sync.OnceFunc(func() { time.AfterFunc(familyGrace, cancel) })
	results := make([]familyResult, len(families))
	var wg sync.WaitGroup
	for i, family := range families {
		wg.Go(func() {
			results[i].resp, results[i].err = send(fctx, family)
			if results[i].err == nil {
				answered()
			}
		})
	}
	wg.Wait()
	return combineFamilies(results)
}

// familyGrace is how long the other family may still take once one has
// answered: long enough for a UDP retransmit after one lost datagram
// (udpBaseTimeout) and its reply, still within defaultAnnounceTimeout.
var familyGrace = udpBaseTimeout + time.Second

// families are the address families an announce goes out on, as the
// resolver names them.
var families = []string{"ip4", "ip6"}

// errNoFamily: the tracker has no address of this family.
var errNoFamily = errors.New("tracker has no address of this family")

type familyResult struct {
	resp AnnounceResponse
	err  error
}

// combineFamilies merges the per-family replies: every peer, the longest
// interval and min interval (never announce sooner than any reply asked).
// It fails only when every family did, with the first real failure.
func combineFamilies(results []familyResult) (AnnounceResponse, error) {
	var out AnnounceResponse
	ok := false
	var failure error
	for _, r := range results {
		if r.err != nil {
			if failure == nil && !errors.Is(r.err, errNoFamily) {
				failure = r.err
			}
			continue
		}
		if !ok {
			out, ok = r.resp, true
			continue
		}
		out.Peers = MergePeers(out.Peers, r.resp.Peers)
		out.Interval = max(out.Interval, r.resp.Interval)
		out.MinInterval = max(out.MinInterval, r.resp.MinInterval)
		out.TrackerID = cmp.Or(out.TrackerID, r.resp.TrackerID)
		out.Warning = cmp.Or(out.Warning, r.resp.Warning)
		out.Counts = out.Counts.Max(r.resp.Counts)
	}
	switch {
	case ok:
		return out, nil
	case failure != nil:
		return AnnounceResponse{}, failure
	}
	return AnnounceResponse{}, errNoFamily
}

// familyAddrs returns host's addresses of family ("ip4" or "ip6"), or
// errNoFamily. An IP literal is its own only address.
func familyAddrs(ctx context.Context, family, host string) ([]netip.Addr, error) {
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Unmap().Is4() != (family == "ip4") {
			return nil, errNoFamily
		}
		return []netip.Addr{ip.Unmap().WithZone(ip.Zone())}, nil
	}
	addrs, err := net.DefaultResolver.LookupNetIP(ctx, family, host)
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) && dnsErr.IsNotFound || err == nil && len(addrs) == 0 {
		return nil, errNoFamily
	}
	if err != nil {
		return nil, err
	}
	for i := range addrs {
		addrs[i] = addrs[i].Unmap()
	}
	return addrs, nil
}
