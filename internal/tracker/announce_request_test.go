package tracker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

func TestAnnounceOnePreservesIntervalAndAnnounceState(t *testing.T) {
	var captured map[string]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured = map[string]string{
			"uploaded":   r.URL.Query().Get("uploaded"),
			"downloaded": r.URL.Query().Get("downloaded"),
			"left":       r.URL.Query().Get("left"),
			"event":      r.URL.Query().Get("event"),
		}
		body, err := bencode.Marshal(map[string]any{
			"interval": int64(120),
			"peers":    "",
		})
		if err != nil {
			t.Errorf("encoding response: %v", err)
			return
		}
		_, _ = w.Write(body)
	}))
	defer server.Close()

	response, err := announceOne(context.Background(), server.URL, AnnounceRequest{
		Uploaded:   11,
		Downloaded: 22,
		Left:       33,
		Event:      EventCompleted,
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Interval != 2*time.Minute {
		t.Fatalf("interval = %s, want 2m", response.Interval)
	}
	for key, want := range map[string]string{
		"uploaded": "11", "downloaded": "22", "left": "33", "event": "completed",
	} {
		if got := captured[key]; got != want {
			t.Fatalf("query %s = %q, want %q", key, got, want)
		}
	}
}

func TestParseHTTPResponseUsesDefaultInterval(t *testing.T) {
	body, err := bencode.Marshal(map[string]any{"peers": ""})
	if err != nil {
		t.Fatal(err)
	}
	response, err := parseHTTPResponse(body)
	if err != nil {
		t.Fatal(err)
	}
	if response.Interval != DefaultAnnounceInterval {
		t.Fatalf("interval = %s, want %s", response.Interval, DefaultAnnounceInterval)
	}
}

// Errors reach logs and the TUI, so they must not carry the announce URL:
// a private tracker's passkey lives there, and so do our peer id and key.
func TestAnnounceErrorsHideURL(t *testing.T) {
	for _, u := range []string{
		"http://127.0.0.1:1/SECRETPASS/announce", // nothing listens on port 1
		"http://[::1/SECRETPASS/announce",        // unparsable
	} {
		_, err := announceOne(context.Background(), u, AnnounceRequest{PeerID: [20]byte{'P', 'E', 'E', 'R'}})
		if err == nil {
			t.Fatalf("%s: no error", u)
		}
		if msg := err.Error(); strings.Contains(msg, "SECRETPASS") || strings.Contains(msg, "peer_id") {
			t.Fatalf("%s: error leaks the URL: %s", u, msg)
		}
	}
}
