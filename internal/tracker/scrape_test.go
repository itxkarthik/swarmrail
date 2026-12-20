package tracker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

func TestScrapeURL(t *testing.T) {
	for in, want := range map[string]string{
		"http://t.example/announce":                 "http://t.example/scrape",
		"http://t.example/x/announce.php?passkey=k": "http://t.example/x/scrape.php?passkey=k",
		"https://t.example/announce?a=1&b=2":        "https://t.example/scrape?a=1&b=2",
		"http://t.example/announce/x":               "", // BEP 48: last segment must start with "announce"
		"http://t.example/a":                        "",
		"udp://t.example:80/announce":               "", // UDP replies already carry the counts
	} {
		got, err := scrapeURL(in)
		if want == "" {
			if err == nil {
				t.Errorf("%s: scrape URL %s, want none", in, got)
			}
			continue
		}
		if err != nil || got != want {
			t.Errorf("%s: scrape URL %q (err %v), want %q", in, got, err, want)
		}
	}
}

func TestParseCounts(t *testing.T) {
	resp, err := parseHTTPResponse([]byte("d8:completei12e10:incompletei34e8:intervali1800e5:peers0:e"))
	if err != nil || resp.Counts != (Counts{Seeds: 12, Leechers: 34, Known: true}) {
		t.Fatalf("HTTP announce counts %+v (err %v)", resp.Counts, err)
	}
	for _, body := range []string{
		"d8:intervali1800e5:peers0:e",                               // none given
		"d8:completei-1e10:incompletei3e8:intervali1800e5:peers0:e", // negative
		"d8:completei3e8:intervali1800e5:peers0:e",                  // only one
	} {
		if resp, err := parseHTTPResponse([]byte(body)); err != nil || resp.Counts.Known {
			t.Errorf("%s: counts %+v (err %v), want unknown", body, resp.Counts, err)
		}
	}
	udp := make([]byte, 20)
	udp[3] = byte(ActionAnnounce)
	udp[15], udp[19] = 7, 9 // leechers, seeders (BEP 15)
	if resp, err := parseUDPAnnounce(udp, false); err != nil || resp.Counts != (Counts{Seeds: 9, Leechers: 7, Known: true}) {
		t.Fatalf("UDP announce counts %+v (err %v)", resp.Counts, err)
	}
}

func TestCombineFamiliesCounts(t *testing.T) {
	got, err := combineFamilies([]familyResult{
		{resp: AnnounceResponse{Counts: Counts{Seeds: 5, Leechers: 1, Known: true}}},
		{resp: AnnounceResponse{Counts: Counts{Seeds: 3, Leechers: 4, Known: true}}},
	})
	if err != nil || got.Counts != (Counts{Seeds: 5, Leechers: 4, Known: true}) {
		t.Fatalf("counts %+v (err %v)", got.Counts, err)
	}
}

// A tracker whose announce leaves the counts out is scraped for them, and
// only our torrent's entry is read.
func TestAnnounceScrapesForMissingCounts(t *testing.T) {
	ih := torrent.InfoHash{1, 2, 3}
	var scraped string
	mux := http.NewServeMux()
	mux.HandleFunc("/announce", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("d8:intervali1800e5:peers0:e"))
	})
	mux.HandleFunc("/scrape", func(w http.ResponseWriter, r *http.Request) {
		scraped = r.URL.RawQuery
		body, _ := bencode.Marshal(map[string]any{"files": map[string]any{
			string(ih[:]):            map[string]any{"complete": int64(10), "incomplete": int64(20), "downloaded": int64(99)},
			string(make([]byte, 20)): map[string]any{"complete": int64(1), "incomplete": int64(1)},
		}})
		w.Write(body)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	resp, err := announceOne(context.Background(), srv.URL+"/announce?passkey=k", AnnounceRequest{InfoHash: ih, Port: 6881})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Counts != (Counts{Seeds: 10, Leechers: 20, Known: true}) {
		t.Fatalf("counts %+v", resp.Counts)
	}
	if want := "passkey=k&info_hash=%01%02%03%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00"; scraped != want {
		t.Fatalf("scrape query %q, want %q", scraped, want)
	}
}

func TestParseScrape(t *testing.T) {
	ih := torrent.InfoHash{7}
	for name, body := range map[string]string{
		"not ours":   "d5:filesd20:" + string(make([]byte, 20)) + "d8:completei1e10:incompletei1eeee",
		"failure":    "d14:failure reason4:nopee",
		"not a dict": "le",
	} {
		if c, err := parseScrape([]byte(body), ih); err == nil {
			t.Errorf("%s: counts %+v, want an error", name, c)
		}
	}
}
