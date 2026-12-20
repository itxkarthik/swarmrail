package tracker

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

// maxTrackerResponse bounds how much of a tracker reply is read.
const maxTrackerResponse = 1 << 20

// numWant is how many peers each announce asks for.
const numWant = 80

// userAgent matches the -SR0001- peer ID prefix.
const userAgent = "SwarmRail/0001"

// httpClients holds one client per address family, shared by every HTTP
// announce; the per-call context still bounds each request.
var httpClients = map[string]*http.Client{"ip4": familyClient("ip4"), "ip6": familyClient("ip6")}

// familyClient connects only over family ("ip4" or "ip6"), so one tracker
// hears from us on each family it has (BEP 7).
func familyClient(family string) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		// net/http strips the request's deadline from ctx; dialEach splits
		// this budget between the tracker's addresses instead.
		ctx, cancel := context.WithTimeout(ctx, httpDialBudget)
		defer cancel()
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		addrs, err := familyAddrs(ctx, family, host)
		if err != nil {
			return nil, err
		}
		return dialEach(ctx, dialTCP, network, addrs, port)
	}
	return &http.Client{Timeout: 30 * time.Second, Transport: tr}
}

// dialTCP opens one connection; a variable so tests can stand in for it.
var dialTCP = (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext

// httpDialBudget is the time to connect to a tracker, all its addresses
// together: an announce gives up after defaultAnnounceTimeout.
var httpDialBudget = defaultAnnounceTimeout

// dialEach dials addrs in turn until one answers, giving each an equal
// share of the time left, as the standard dialer does: a tracker's first
// address being down must not fail the announce.
func dialEach(ctx context.Context, dial func(ctx context.Context, network, addr string) (net.Conn, error), network string, addrs []netip.Addr, port string) (net.Conn, error) {
	var errs []error
	for i, ip := range addrs {
		actx, cancel := ctx, context.CancelFunc(func() {})
		if deadline, ok := ctx.Deadline(); ok {
			actx, cancel = context.WithTimeout(ctx, time.Until(deadline)/time.Duration(len(addrs)-i))
		}
		c, err := dial(actx, network, net.JoinHostPort(ip.String(), port))
		cancel()
		if err == nil {
			return c, nil
		}
		if errs = append(errs, err); ctx.Err() != nil {
			break
		}
	}
	return nil, errors.Join(errs...)
}

// MergePeers concatenates peer lists, dropping repeats and keeping first-seen
// order. Addresses are compared after IPv4-in-IPv6 unmapping.
func MergePeers(groups ...[]netip.AddrPort) []netip.AddrPort {
	var merged []netip.AddrPort
	seen := make(map[netip.AddrPort]struct{})
	for _, group := range groups {
		for _, ap := range group {
			ap = netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
			if _, dup := seen[ap]; dup {
				continue
			}
			seen[ap] = struct{}{}
			merged = append(merged, ap)
		}
	}
	return merged
}

func announceHTTP(ctx context.Context, client *http.Client, announceURL string, request AnnounceRequest) (AnnounceResponse, error) {
	parsedURL, err := url.Parse(announceURL)
	if err != nil {
		return AnnounceResponse{}, err
	}
	body, err := getTracker(ctx, client, buildAnnounceURL(parsedURL, request))
	if err != nil {
		return AnnounceResponse{}, err
	}
	return parseHTTPResponse(body)
}

// getTracker fetches target from a tracker: a 2xx reply of at most
// maxTrackerResponse bytes.
func getTracker(ctx context.Context, client *http.Client, target string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", userAgent)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, fmt.Errorf("tracker returned HTTP %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTrackerResponse+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxTrackerResponse {
		return nil, fmt.Errorf("tracker reply exceeds %d bytes", maxTrackerResponse)
	}
	return body, nil
}

// buildAnnounceURL appends the BEP 3 announce parameters to base.
//
// info_hash and peer_id are raw bytes, so they are percent-encoded byte by
// byte. url.Values would use form encoding and turn 0x20 into '+', which
// some trackers decode as a literal plus, giving a different infohash. The
// tracker's own query (often a private passkey) is kept exactly as given
// rather than parsed and re-encoded, which could reorder or re-escape it.
func buildAnnounceURL(base *url.URL, request AnnounceRequest) string {
	key := request.Key
	if key == 0 {
		key = sessionKey
	}
	params := url.Values{}
	params.Set("port", strconv.FormatUint(uint64(request.Port), 10))
	params.Set("uploaded", strconv.FormatUint(request.Uploaded, 10))
	params.Set("downloaded", strconv.FormatUint(request.Downloaded, 10))
	params.Set("left", strconv.FormatUint(request.Left, 10))
	params.Set("compact", "1")
	params.Set("numwant", strconv.Itoa(numWant))
	if request.TrackerID != "" {
		params.Set("trackerid", request.TrackerID)
	}
	params.Set("key", fmt.Sprintf("%08x", key))
	if event := request.Event.HTTPValue(); event != "" {
		params.Set("event", event)
	}

	query := "info_hash=" + escapeBinary(request.InfoHash[:]) +
		"&peer_id=" + escapeBinary(request.PeerID[:]) +
		"&" + params.Encode()
	u := *base
	if extra := trackerOnlyQuery(u.RawQuery); extra != "" {
		query = extra + "&" + query
	}
	u.RawQuery = query
	u.Fragment = ""
	return u.String()
}

// announceFields are the parameters SwarmRail sets on every announce.
var announceFields = map[string]bool{
	"info_hash": true, "peer_id": true, "port": true, "uploaded": true,
	"downloaded": true, "left": true, "compact": true, "key": true, "event": true,
	"numwant": true, "trackerid": true,
}

// trackerOnlyQuery keeps the announce URL's own parameters (a private
// tracker's passkey, for example) byte for byte, but drops any that
// SwarmRail sets itself. Otherwise a URL carrying "?event=started" would
// send a stale first value that many trackers read instead of ours.
func trackerOnlyQuery(raw string) string {
	if raw == "" {
		return ""
	}
	kept := make([]string, 0, strings.Count(raw, "&")+1)
	for pair := range strings.SplitSeq(raw, "&") {
		if pair == "" {
			continue
		}
		name, _, _ := strings.Cut(pair, "=")
		if decoded, err := url.QueryUnescape(name); err == nil {
			name = decoded
		}
		if announceFields[name] {
			continue
		}
		kept = append(kept, pair)
	}
	return strings.Join(kept, "&")
}

// escapeBinary percent-encodes every byte outside the RFC 3986 unreserved
// set (ALPHA / DIGIT / "-" / "." / "_" / "~").
func escapeBinary(b []byte) string {
	const hex = "0123456789ABCDEF"
	var sb strings.Builder
	sb.Grow(len(b) * 3)
	for _, c := range b {
		if 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' ||
			c == '-' || c == '.' || c == '_' || c == '~' {
			sb.WriteByte(c)
			continue
		}
		sb.WriteByte('%')
		sb.WriteByte(hex[c>>4])
		sb.WriteByte(hex[c&0x0F])
	}
	return sb.String()
}

// parseHTTPResponse parses the HTTP response body and returns a list of peers.
func parseHTTPResponse(body []byte) (AnnounceResponse, error) {
	// Decode the response body
	decoded, _, err := bencode.Decode(body)
	if err != nil {
		return AnnounceResponse{}, err
	}

	// Check the response type
	top, ok := decoded.(map[string]any)
	if !ok {
		return AnnounceResponse{}, fmt.Errorf("invalid tracker response: expected dict")
	}
	if failure, ok := top["failure reason"].(string); ok {
		return AnnounceResponse{}, &TrackerError{Reason: sanitizeTrackerText([]byte(failure))}
	}

	interval := DefaultAnnounceInterval
	if seconds, ok := top["interval"].(int64); ok && seconds > 0 {
		interval = time.Duration(seconds) * time.Second
	}
	var minInterval time.Duration
	if seconds, ok := top["min interval"].(int64); ok && seconds > 0 {
		minInterval = time.Duration(seconds) * time.Second
		interval = max(interval, minInterval)
	}
	response := AnnounceResponse{Interval: interval, MinInterval: minInterval, Counts: countsFrom(top, "complete", "incomplete")}
	if id, ok := top["tracker id"].(string); ok {
		response.TrackerID = id
	}
	if warning, ok := top["warning message"].(string); ok {
		response.Warning = sanitizeTrackerText([]byte(warning))
	}

	peersVal, hasPeers := top["peers"]
	peers6, hasPeers6 := top["peers6"].(string) // BEP 7: compact, 18 bytes each
	if !hasPeers && !hasPeers6 {
		return AnnounceResponse{}, fmt.Errorf("invalid tracker response: missing peers")
	}
	if hasPeers {
		var parsed []netip.AddrPort
		switch peers := peersVal.(type) {
		case string:
			parsed, err = parseCompactPeers([]byte(peers), net.IPv4len)
		case []any:
			parsed, err = unmarshalPeerList(peers)
		default:
			err = fmt.Errorf("invalid tracker response: unsupported peers type %T", peersVal)
		}
		if err != nil {
			return AnnounceResponse{}, err
		}
		response.Peers = parsed
	}
	if hasPeers6 {
		parsed, err := parseCompactPeers([]byte(peers6), net.IPv6len)
		if err != nil {
			return AnnounceResponse{}, err
		}
		response.Peers = MergePeers(response.Peers, parsed)
	}
	return response, nil
}

// parseCompactPeers parses compact peers: ipLen address bytes then a
// 2-byte port each (BEP 23, BEP 7). Entries with port 0 are skipped.
func parseCompactPeers(b []byte, ipLen int) ([]netip.AddrPort, error) {
	size := ipLen + 2
	if len(b)%size != 0 {
		return nil, fmt.Errorf("received malformed peers: %d bytes is not a multiple of %d", len(b), size)
	}
	peers := make([]netip.AddrPort, 0, len(b)/size)
	for off := 0; off < len(b); off += size {
		port := binary.BigEndian.Uint16(b[off+ipLen : off+size])
		if port == 0 {
			continue
		}
		addr, _ := netip.AddrFromSlice(b[off : off+ipLen]) // copies; ipLen is 4 or 16
		peers = append(peers, netip.AddrPortFrom(addr.Unmap(), port))
	}
	return peers, nil
}

// unmarshalPeerList parses a non-compact peers list from a tracker response.
func unmarshalPeerList(peersList []any) ([]netip.AddrPort, error) {
	peers := make([]netip.AddrPort, 0, len(peersList))
	for _, entry := range peersList {
		peerMap, ok := entry.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("invalid peers entry: expected dict")
		}
		ipStr, ok := peerMap["ip"].(string)
		if !ok {
			return nil, fmt.Errorf("invalid peers entry: missing ip")
		}
		portVal, ok := peerMap["port"].(int64)
		if !ok {
			return nil, fmt.Errorf("invalid peers entry: missing port")
		}
		addr, err := netip.ParseAddr(ipStr)
		if err != nil || portVal < 1 || portVal > 65535 {
			continue // skip entries that would dial nowhere
		}
		peers = append(peers, netip.AddrPortFrom(addr.Unmap(), uint16(portVal)))
	}
	return peers, nil
}
