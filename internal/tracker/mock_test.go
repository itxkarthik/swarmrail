package tracker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
)

// Later for Mock refactor
// type MockUDPTracker struct {
// 	Conn *net.UDPConn
// 	ConnectionCalls int
// 	AnnounceCalls int
// 	Peers []netip.AddrPort
// 	Interval int
// 	FailConnect bool
// 	FailAnnounce bool
// }

// TestAnnounceHTTP_MockTracker tests the AnnounceHTTP function with a mock tracker server.
func TestAnnounceHTTP_MockTracker(t *testing.T) {
	mock := NewMockTrackerServer(t)

	var infoHash, peerID [20]byte
	infoHash = [20]byte{0x1, 0x2, 0x3, 0x4, 0x5, 0x6, 0x7, 0x8, 0x9, 0xa, 0xb, 0xc, 0xd, 0xe, 0xf, 0x10, 0x11, 0x12, 0x13, 0x14}
	peerID = [20]byte{0x1, 0x2, 0x3, 0x4, 0x5, 0x6, 0x7, 0x8, 0x9, 0xa, 0xb, 0xc, 0xd, 0xe, 0xf, 0x10, 0x11, 0x12, 0x13, 0x14}

	peers, err := announceStarted(mock.URL, infoHash, peerID, 6881, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(peers) != 2 {
		t.Fatalf("expected 2 peers, got %d", len(peers))
	}
	if peers[0].Addr().String() != "127.0.0.1" {
		t.Errorf("expected 127.0.0.1, got %s", peers[0].Addr())
	}
	if peers[0].Port() != 6881 {
		t.Errorf("expected port 6881, got %d", peers[0].Port())
	}
	if peers[1].Addr().String() != "127.0.0.1" {
		t.Errorf("expected 127.0.0.1, got %s", peers[1].Addr())
	}
	if peers[1].Port() != 6882 {
		t.Errorf("expected port 6882, got %d", peers[1].Port())
	}

	if mock.Calls != 1 {
		t.Errorf("expected 1 call, got %d", mock.Calls)
	}
	if mock.LastPort != 6881 {
		t.Errorf("expected port 6881, got %d", mock.LastPort)
	}
}

// TestAnnounceHTTP_TrackerFailure tests the AnnounceHTTP function with a mock tracker server that fails.
func TestAnnounceHTTP_TrackerFailure(t *testing.T) {
	mock := NewMockTrackerServer(t)
	mock.FailReason = "torrent not found"

	var infoHash, peerID [20]byte
	_, err := announceStarted(mock.URL, infoHash, peerID, 6881, 1000)
	if err == nil || !strings.Contains(err.Error(), "torrent not found") {
		t.Fatalf("expected failure reason error, got: %v", err)
	}
}

// TestAnnounceHTTP_MalformedResponse tests the AnnounceHTTP function with a mock tracker server that returns malformed data.
func TestAnnounceHTTP_MalformedResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("not bencoded data"))
	}))
	defer server.Close()

	var infoHash, peerID [20]byte
	_, err := announceStarted(server.URL, infoHash, peerID, 6881, 1000)
	if err == nil {
		t.Fatal("expected error for malformed response")
	}
}

// TestAnnounceHTTP_HTTP500 tests the AnnounceHTTP function with a mock tracker server that returns a 500 status code.
func TestAnnounceHTTP_HTTP500(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	var infoHash, peerID [20]byte
	_, err := announceStarted(server.URL, infoHash, peerID, 6881, 1000)
	if err == nil {
		t.Fatal("expected error for HTTP 500 response")
	}
}

// announceStarted sends a 'started' announce for a fresh download.
func announceStarted(announceURL string, infoHash, peerID [20]byte, port uint16, totalLength int64) ([]netip.AddrPort, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultAnnounceTimeout)
	defer cancel()
	response, err := announceHTTP(ctx, httpClients["ip4"], announceURL, AnnounceRequest{
		InfoHash: infoHash, PeerID: peerID, Port: port, Left: uint64(totalLength), Event: EventStarted,
	})
	return response.Peers, err
}
