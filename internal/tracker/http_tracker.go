package tracker

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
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

// httpClient is shared by every HTTP announce; the per-call context still
// bounds each request.
var httpClient = &http.Client{Timeout: 30 * time.Second}

type Peer struct {
	IP   net.IP
	Port uint16
}

// AnnounceHTTP sends an HTTP announce request to the tracker and returns the list of peers.
func AnnounceHTTP(announceURL string, infoHash [20]byte, peerID [20]byte, port uint16, totalLength int64) ([]Peer, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultAnnounceTimeout)
	defer cancel()
	return AnnounceHTTPContext(ctx, announceURL, infoHash, peerID, port, totalLength)
}

// AnnounceHTTPContext sends an HTTP announce that can be cancelled by ctx.
func AnnounceHTTPContext(ctx context.Context, announceURL string, infoHash [20]byte, peerID [20]byte, port uint16, totalLength int64) ([]Peer, error) {
	response, err := announceHTTP(ctx, announceURL, AnnounceRequest{
		InfoHash: infoHash,
		PeerID:   peerID,
		Port:     port,
		Left:     uint64(totalLength),
		Event:    EventStarted,
	})
	return response.Peers, err
}

func announceHTTP(ctx context.Context, announceURL string, request AnnounceRequest) (AnnounceResponse, error) {
	parsedURL, err := url.Parse(announceURL)
	if err != nil {
		return AnnounceResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, buildAnnounceURL(parsedURL, request), nil)
	if err != nil {
		return AnnounceResponse{}, err
	}
	req.Header.Set("User-Agent", userAgent)
	resp, err := httpClient.Do(req)
	if err != nil {
		return AnnounceResponse{}, err
	}
	// Close the response body when done
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return AnnounceResponse{}, fmt.Errorf("tracker returned HTTP %s", resp.Status)
	}
	// Read the response body
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTrackerResponse+1))
	if err != nil {
		return AnnounceResponse{}, err
	}
	if len(body) > maxTrackerResponse {
		return AnnounceResponse{}, fmt.Errorf("tracker reply exceeds %d bytes", maxTrackerResponse)
	}
	// Parse the response body
	return parseHTTPResponse(body)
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
		return AnnounceResponse{}, fmt.Errorf("tracker failure: %s", sanitizeTrackerText([]byte(failure)))
	}

	interval := DefaultAnnounceInterval
	if seconds, ok := top["interval"].(int64); ok && seconds > 0 {
		interval = time.Duration(seconds) * time.Second
	}
	if seconds, ok := top["min interval"].(int64); ok && seconds > 0 {
		interval = max(interval, time.Duration(seconds)*time.Second)
	}
	response := AnnounceResponse{Interval: interval}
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
		var parsed []Peer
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
		response.Peers = append(response.Peers, parsed...)
	}
	return response, nil
}

// parseCompactPeers parses compact peers: ipLen address bytes then a
// 2-byte port each (BEP 23, BEP 7). Entries with port 0 are skipped.
func parseCompactPeers(b []byte, ipLen int) ([]Peer, error) {
	size := ipLen + 2
	if len(b)%size != 0 {
		return nil, fmt.Errorf("received malformed peers: %d bytes is not a multiple of %d", len(b), size)
	}
	peers := make([]Peer, 0, len(b)/size)
	for off := 0; off < len(b); off += size {
		port := binary.BigEndian.Uint16(b[off+ipLen : off+size])
		if port == 0 {
			continue
		}
		ip := make(net.IP, ipLen) // copy: b may alias a reused read buffer
		copy(ip, b[off:off+ipLen])
		peers = append(peers, Peer{IP: ip, Port: port})
	}
	return peers, nil
}

// unmarshalPeerList parses a non-compact peers list from a tracker response.
func unmarshalPeerList(peersList []any) ([]Peer, error) {
	peers := make([]Peer, 0, len(peersList))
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
		ip := net.ParseIP(ipStr)
		if ip == nil || portVal < 1 || portVal > 65535 {
			continue // skip entries that would dial nowhere
		}
		peers = append(peers, Peer{IP: ip, Port: uint16(portVal)})
	}
	return peers, nil
}
