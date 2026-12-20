package tracker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// Counts is a tracker's view of the swarm: seeds have the whole torrent,
// leechers do not yet.
type Counts struct {
	Seeds, Leechers int
	Known           bool // the tracker gave both
}

// countsFrom reads the counts under seeds and leechers in d. Missing,
// negative or absurd values leave them unknown: the tracker is untrusted.
func countsFrom(d map[string]any, seeds, leechers string) Counts {
	s, ok1 := d[seeds].(int64)
	l, ok2 := d[leechers].(int64)
	if !ok1 || !ok2 || s < 0 || l < 0 || s > math.MaxInt32 || l > math.MaxInt32 {
		return Counts{}
	}
	return Counts{Seeds: int(s), Leechers: int(l), Known: true}
}

// Max merges two trackers' or families' views of one swarm. Their peers
// overlap, so the larger count is the better guess, not the sum.
func (c Counts) Max(o Counts) Counts {
	switch {
	case !c.Known:
		return o
	case !o.Known:
		return c
	}
	return Counts{Seeds: max(c.Seeds, o.Seeds), Leechers: max(c.Leechers, o.Leechers), Known: true}
}

var errNoScrape = errors.New("tracker has no scrape URL")

// scrapeURL is the BEP 48 scrape URL of an HTTP announce URL: its last
// path segment must start with "announce", which becomes "scrape". UDP
// trackers need none: their announce replies always carry the counts.
func scrapeURL(announce string) (string, error) {
	u, err := url.Parse(announce)
	if err != nil {
		return "", err
	}
	i := strings.LastIndex(u.Path, "/")
	if u.Scheme != "http" && u.Scheme != "https" || !strings.HasPrefix(u.Path[i+1:], "announce") {
		return "", errNoScrape
	}
	u.Path = u.Path[:i+1] + "scrape" + strings.TrimPrefix(u.Path[i+1:], "announce")
	u.RawPath, u.Fragment = "", ""
	return u.String(), nil
}

// scrapeHTTP asks an HTTP tracker for the counts of ih, over IPv4 and
// then IPv6.
func scrapeHTTP(ctx context.Context, announce string, ih torrent.InfoHash) (Counts, error) {
	base, err := scrapeURL(announce)
	if err != nil {
		return Counts{}, err
	}
	u, err := url.Parse(base)
	if err != nil {
		return Counts{}, err
	}
	query := "info_hash=" + escapeBinary(ih[:])
	if extra := trackerOnlyQuery(u.RawQuery); extra != "" {
		query = extra + "&" + query
	}
	u.RawQuery = query
	var errs []error
	for _, family := range families {
		body, err := getTracker(ctx, httpClients[family], u.String())
		if err == nil {
			return parseScrape(body, ih)
		}
		if errs = append(errs, redactURL(err)); ctx.Err() != nil {
			break
		}
	}
	return Counts{}, errors.Join(errs...)
}

// parseScrape reads the counts of ih, and only ih, from a scrape reply.
func parseScrape(body []byte, ih torrent.InfoHash) (Counts, error) {
	decoded, _, err := bencode.Decode(body)
	if err != nil {
		return Counts{}, err
	}
	top, ok := decoded.(map[string]any)
	if !ok {
		return Counts{}, fmt.Errorf("invalid scrape reply: expected dict")
	}
	if failure, ok := top["failure reason"].(string); ok {
		return Counts{}, &TrackerError{Reason: sanitizeTrackerText([]byte(failure))}
	}
	files, _ := top["files"].(map[string]any)
	entry, _ := files[string(ih[:])].(map[string]any)
	c := countsFrom(entry, "complete", "incomplete")
	if !c.Known {
		return Counts{}, fmt.Errorf("scrape reply has no counts for this torrent")
	}
	return c, nil
}
