package tracker

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

func TestEscapeBinaryUsesPercentEncoding(t *testing.T) {
	got := escapeBinary([]byte{' ', 'A', '+', 0xFF, '~', '-', '.', '_', '/', 'z', '9'})
	if want := "%20A%2B%FF~-._%2Fz9"; got != want {
		t.Fatalf("escapeBinary = %q, want %q", got, want)
	}
}

// url.Values encodes 0x20 as '+'. Trackers that read '+' literally then see
// a different infohash and reply "torrent not registered".
func TestAnnounceURLNeverEncodesSpaceAsPlus(t *testing.T) {
	var infoHash [20]byte
	copy(infoHash[:], " A\xff+")
	base, _ := url.Parse("http://tracker.example/announce")
	got := buildAnnounceURL(base, AnnounceRequest{InfoHash: infoHash, Port: 6881})
	if !strings.Contains(got, "info_hash=%20A%FF%2B") {
		t.Fatalf("announce URL %q does not percent-encode the infohash", got)
	}
}

func TestAnnounceURLPreservesTrackerQuery(t *testing.T) {
	const rawQuery = "passkey=Ab%2Fcd+e&z=1&a=2"
	base, _ := url.Parse("https://tracker.example/announce?" + rawQuery + "#frag")
	got := buildAnnounceURL(base, AnnounceRequest{Port: 6881, Event: EventStarted})
	if !strings.HasPrefix(got, "https://tracker.example/announce?"+rawQuery+"&info_hash=") {
		t.Fatalf("tracker query was not preserved byte for byte: %q", got)
	}
	if strings.Contains(got, "#") {
		t.Fatalf("fragment leaked into the request: %q", got)
	}
	if !strings.Contains(got, "event=started") || !strings.Contains(got, "compact=1") {
		t.Fatalf("missing announce parameters: %q", got)
	}
}

// Announce fields already in the tracker URL must not shadow the current
// values: a tracker reading the first value would otherwise see a stale
// event, left, port or info_hash.
func TestAnnounceURLReplacesConflictingTrackerFields(t *testing.T) {
	base, _ := url.Parse("http://tracker.example/announce?passkey=abc&event=started&left=100&%70ort=1&info_hash=stale&Key=keep")
	got := buildAnnounceURL(base, AnnounceRequest{Port: 6881, Left: 0, Event: EventStopped})
	u, err := url.Parse(got)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	for field, want := range map[string]string{"event": "stopped", "left": "0", "port": "6881", "passkey": "abc", "Key": "keep"} {
		if vals := q[field]; len(vals) != 1 || vals[0] != want {
			t.Errorf("%s = %q, want exactly [%q] in %q", field, vals, want, got)
		}
	}
	if vals := q["info_hash"]; len(vals) != 1 || vals[0] == "stale" {
		t.Errorf("info_hash = %q, want only the current value", vals)
	}
}

func TestHTTPAnnounceInfoHashRoundTripsThroughServer(t *testing.T) {
	var infoHash, peerID [20]byte
	for i := range infoHash {
		infoHash[i] = byte(i * 13) // includes 0x00, 0x20-adjacent and high bytes
	}
	infoHash[3] = ' '
	infoHash[4] = '+'
	copy(peerID[:], "-SR0001-abcdefghijkl")

	var gotHash, gotPeer, gotKey string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Decode the raw query the way a strict RFC 3986 tracker would:
		// '+' stays '+'.
		for _, part := range strings.Split(r.URL.RawQuery, "&") {
			name, value, _ := strings.Cut(part, "=")
			decoded, err := url.PathUnescape(value)
			if err != nil {
				t.Errorf("unescaping %s: %v", name, err)
			}
			switch name {
			case "info_hash":
				gotHash = decoded
			case "peer_id":
				gotPeer = decoded
			case "key":
				gotKey = decoded
			}
		}
		_, _ = w.Write([]byte("d8:intervali60e5:peers0:e"))
	}))
	defer server.Close()

	if _, err := announceHTTP(context.Background(), httpClients["ip4"], server.URL+"/announce", AnnounceRequest{InfoHash: infoHash, PeerID: peerID, Port: 6881}); err != nil {
		t.Fatal(err)
	}
	if gotHash != string(infoHash[:]) {
		t.Fatalf("tracker decoded info_hash %x, want %x", gotHash, infoHash)
	}
	if gotPeer != string(peerID[:]) {
		t.Fatalf("tracker decoded peer_id %q, want %q", gotPeer, peerID)
	}
	if len(gotKey) != 8 {
		t.Fatalf("key = %q, want 8 hex digits", gotKey)
	}
}

func TestHTTPFailureReasonIsQuoted(t *testing.T) {
	_, err := parseHTTPResponse([]byte("d14:failure reason9:bad\x1b[2Jxxe"))
	if err == nil || strings.Contains(err.Error(), "\x1b") {
		t.Fatalf("error = %q, want the failure reason with control characters escaped", err)
	}
}

func trackerReply(t *testing.T, fields map[string]any) []byte {
	t.Helper()
	body, err := bencode.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestParseHTTPResponsePeers6Only(t *testing.T) {
	peer6 := append(net.ParseIP("2001:db8::1").To16(), 0x1A, 0xE1)
	resp, err := parseHTTPResponse(trackerReply(t, map[string]any{"interval": int64(60), "peers6": string(peer6)}))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Peers) != 1 || resp.Peers[0].Addr() != netip.MustParseAddr("2001:db8::1") || resp.Peers[0].Port() != 6881 {
		t.Fatalf("peers = %v", resp.Peers)
	}
}

func TestParseHTTPResponseEmptyPeers(t *testing.T) {
	resp, err := parseHTTPResponse(trackerReply(t, map[string]any{"interval": int64(60), "peers": ""}))
	if err != nil || len(resp.Peers) != 0 {
		t.Fatalf("peers = %v, err = %v; want none and no error", resp.Peers, err)
	}
}

func TestParseHTTPResponseMergesPeersAndPeers6(t *testing.T) {
	peer4 := []byte{10, 0, 0, 1, 0x1A, 0xE1}
	peer6 := append(net.ParseIP("2001:db8::2").To16(), 0x1A, 0xE2)
	resp, err := parseHTTPResponse(trackerReply(t, map[string]any{"peers": string(peer4), "peers6": string(peer6)}))
	if err != nil || len(resp.Peers) != 2 {
		t.Fatalf("peers = %v, err = %v; want both", resp.Peers, err)
	}
}

func TestParseHTTPResponseTrackerIDAndWarning(t *testing.T) {
	resp, err := parseHTTPResponse(trackerReply(t, map[string]any{
		"peers": "", "tracker id": "abc123", "warning message": "slow down\x1b[2J",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if resp.TrackerID != "abc123" {
		t.Errorf("TrackerID = %q", resp.TrackerID)
	}
	if !strings.Contains(resp.Warning, "slow down") || strings.Contains(resp.Warning, "\x1b") {
		t.Errorf("Warning = %q, want the text without raw escapes", resp.Warning)
	}
}

func TestParseHTTPResponseRejectsBadPeerEntries(t *testing.T) {
	resp, err := parseHTTPResponse(trackerReply(t, map[string]any{"peers": []any{
		map[string]any{"ip": "not-an-ip", "port": int64(6881)},
		map[string]any{"ip": "10.0.0.1", "port": int64(0)},
		map[string]any{"ip": "10.0.0.2", "port": int64(70000)},
		map[string]any{"ip": "10.0.0.3", "port": int64(6881)},
	}}))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Peers) != 1 || resp.Peers[0].Addr() != netip.MustParseAddr("10.0.0.3") {
		t.Fatalf("peers = %v, want only 10.0.0.3:6881", resp.Peers)
	}
}

func TestAnnounceHTTPLimitsBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A well-formed reply (6-byte compact peers) that is only too long.
		n := (maxTrackerResponse/6 + 1) * 6
		w.Write([]byte("d5:peers" + strconv.Itoa(n) + ":"))
		w.Write(make([]byte, n))
		w.Write([]byte("e"))
	}))
	defer server.Close()
	if _, err := announceHTTP(context.Background(), httpClients["ip4"], server.URL, AnnounceRequest{Port: 6881}); err == nil {
		t.Fatal("oversized tracker reply was accepted")
	}
}

func TestAnnounceHTTPSendsNumwantAndUserAgent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("numwant"); got != "80" {
			t.Errorf("numwant = %q, want 80", got)
		}
		if got := r.Header.Get("User-Agent"); got != "SwarmRail/0001" {
			t.Errorf("User-Agent = %q", got)
		}
		w.Write([]byte("d5:peers0:e"))
	}))
	defer server.Close()
	if _, err := announceHTTP(context.Background(), httpClients["ip4"], server.URL, AnnounceRequest{Port: 6881}); err != nil {
		t.Fatal(err)
	}
}

// An IPv4 peer listed again in peers6 as ::ffff:a.b.c.d is one peer.
func TestParseHTTPResponseUnmapsIPv4InIPv6(t *testing.T) {
	v4 := string([]byte{10, 0, 0, 1, 0x1A, 0xE1})
	v6 := string(append(net.ParseIP("::ffff:10.0.0.1").To16(), 0x1A, 0xE1))
	resp, err := parseHTTPResponse(trackerReply(t, map[string]any{"peers": v4, "peers6": v6}))
	if err != nil {
		t.Fatal(err)
	}
	want := []netip.AddrPort{netip.MustParseAddrPort("10.0.0.1:6881")}
	if !slices.Equal(resp.Peers, want) {
		t.Fatalf("peers = %v, want %v", resp.Peers, want)
	}
}

// "min interval" is kept on its own so callers that announce early (e.g.
// with no peers) can still respect the tracker's floor.
func TestParseHTTPResponseKeepsMinInterval(t *testing.T) {
	resp, err := parseHTTPResponse(trackerReply(t, map[string]any{"interval": int64(1800), "min interval": int64(900), "peers": ""}))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Interval != 30*time.Minute || resp.MinInterval != 15*time.Minute {
		t.Fatalf("Interval = %s, MinInterval = %s; want 30m, 15m", resp.Interval, resp.MinInterval)
	}
}
