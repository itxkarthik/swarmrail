package tui

import (
	"errors"
	"github.com/itxkarthik/swarmrail/internal/tracker"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/client"
	"github.com/itxkarthik/swarmrail/internal/piece"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

func TestUpdateDownloadRateUsesRollingTransferBytes(t *testing.T) {
	now := time.Unix(100, 0)
	m := Model{
		transferSamples: []transferSample{
			{at: now.Add(-4 * time.Second), bytes: 0},
			{at: now.Add(-3 * time.Second), bytes: 1_000_000},
			{at: now, bytes: 4_000_000},
		},
	}

	m.updateDownloadRate(now, 3*time.Second)

	if diff := math.Abs(m.downloadRate - 1_000_000); diff > 0.01 {
		t.Fatalf("downloadRate = %.2f, want 1000000 bytes/sec", m.downloadRate)
	}
	if got, want := len(m.transferSamples), 2; got != want {
		t.Fatalf("retained samples = %d, want %d", got, want)
	}
}

// fakeSource is a Source with fixed stats.
type fakeSource struct {
	stats      client.Stats
	retryAfter time.Duration
	ok         bool
	asked      int
}

func (f *fakeSource) Stats() *client.Stats { return &f.stats }
func (f *fakeSource) Reannounce() (time.Duration, bool) {
	f.asked++
	return f.retryAfter, f.ok
}

func viewAt(t *testing.T, model Model, width, height int) string {
	t.Helper()
	updated, _ := model.Update(tea.WindowSizeMsg{Width: width, Height: height})
	return updated.(Model).View().Content
}

func TestResponsiveViewFitsTerminalAndShowsWebseed(t *testing.T) {
	src := &fakeSource{stats: client.Stats{
		Name: "responsive-download", TotalLength: 100, PiecesTotal: 1, Pieces: []bool{false},
		Sources: []piece.SourceSnapshot{{Kind: "webseed", Endpoint: "https://seed.example/files/", State: "idle"}},
	}}
	for _, size := range []struct{ width, height int }{{120, 30}, {80, 24}, {55, 16}} {
		view := viewAt(t, NewModel(src, nil), size.width, size.height)
		if !strings.Contains(view, "Sources") || !strings.Contains(view, "webseed") {
			t.Fatalf("%dx%d view does not show webseed Sources:\n%s", size.width, size.height, view)
		}
		for _, line := range strings.Split(view, "\n") {
			if got := lipgloss.Width(line); got > size.width {
				t.Fatalf("%dx%d line width = %d:\n%s", size.width, size.height, got, line)
			}
		}
	}
}

// The percentage stays on the progress bar's line at every layout.
func TestProgressPercentSharesBarLine(t *testing.T) {
	src := &fakeSource{stats: client.Stats{Name: "p", TotalLength: 100, Completed: 25, PiecesTotal: 4, Pieces: make([]bool, 4)}}
	for _, size := range []struct{ width, height int }{{120, 32}, {80, 24}, {55, 16}} {
		view := viewAt(t, NewModel(src, nil), size.width, size.height)
		if !strings.Contains(view, "25.0%") {
			t.Fatalf("%dx%d: no percentage:\n%s", size.width, size.height, view)
		}
		for _, line := range strings.Split(view, "\n") {
			if strings.Contains(line, "25.0%") && !strings.ContainsAny(line, "█░") {
				t.Fatalf("%dx%d: percentage wrapped off the bar line:\n%s", size.width, size.height, view)
			}
		}
	}
}

// #32: while seeding the view says so and shows uploads and ratio.
func TestViewShowsSeedingStats(t *testing.T) {
	src := &fakeSource{stats: client.Stats{
		Name: "seed", State: client.StateSeeding, TotalLength: 1_000_000, Completed: 1_000_000,
		Uploaded: 2_500_000, PiecesDone: 1, PiecesTotal: 1, Pieces: []bool{true},
	}}
	view := viewAt(t, NewModel(src, nil), 120, 30)
	for _, want := range []string{"Seeding", "2.5 MB", "Ratio:", "2.50"} {
		if !strings.Contains(view, want) {
			t.Fatalf("seeding view lacks %q:\n%s", want, view)
		}
	}
}

// A torrent that stopped on an error must not claim it finished.
func TestViewShowsFailure(t *testing.T) {
	src := &fakeSource{stats: client.Stats{Name: "broken", State: client.StateDone, Err: errors.New("disk full")}}
	view := viewAt(t, NewModel(src, nil), 120, 30)
	if !strings.Contains(view, "disk full") || strings.Contains(view, "Finished") {
		t.Fatalf("failure view:\n%s", view)
	}
}

func TestReannounceKeyShowsRetryAfter(t *testing.T) {
	src := &fakeSource{retryAfter: 30 * time.Second}
	model := NewModel(src, nil)
	updated, _ := model.Update(tea.KeyPressMsg{Code: 'r'})
	if src.asked != 1 {
		t.Fatal("r key did not ask for a reannounce")
	}
	if got := updated.(Model).status(); got != "Reannounce available in 30s" {
		t.Fatalf("status = %q", got)
	}
	src.ok = true
	updated, _ = model.Update(tea.KeyPressMsg{Code: 'r'})
	if got := updated.(Model).status(); got != "Manual reannounce queued" {
		t.Fatalf("status = %q", got)
	}
}

func TestStatsRowUsesSeparatedColonLabels(t *testing.T) {
	model := NewModel(&fakeSource{stats: client.Stats{Name: "stats", TotalLength: 100, PiecesTotal: 1}}, nil)
	row := model.renderStats(false, 94)
	for _, want := range []string{"Pieces:", "Sources:", "Speed:", "Size:", "ETA:", "│"} {
		if !strings.Contains(row, want) {
			t.Fatalf("stats row missing %q: %s", want, row)
		}
	}
	if got := lipgloss.Width(row); got > 94 {
		t.Fatalf("stats row width = %d, want <= 94", got)
	}
}

func TestUpdateDownloadRateFallsToZeroWithoutRecentTraffic(t *testing.T) {
	now := time.Unix(100, 0)
	m := Model{
		transferSamples: []transferSample{
			{at: now.Add(-4 * time.Second), bytes: 500},
			{at: now, bytes: 500},
		},
	}

	m.updateDownloadRate(now, 3*time.Second)

	if m.downloadRate != 0 {
		t.Fatalf("downloadRate = %.2f, want 0", m.downloadRate)
	}
}

// Tracker replies are untrusted: their failure text must not reach the
// terminal with escape codes intact.
func TestTrackerLineStripsControlCharacters(t *testing.T) {
	line := trackerLine([]tracker.TrackerStatus{{Err: errors.New("bad\x1b[2Jtracker")}})
	if strings.ContainsRune(line, '\x1b') {
		t.Fatalf("trackerLine = %q", line)
	}
}

func TestTrackerLineShowsSwarmSize(t *testing.T) {
	line := trackerLine([]tracker.TrackerStatus{
		{Interval: time.Minute, Counts: tracker.Counts{Seeds: 12, Leechers: 3, Known: true}},
		{Interval: time.Minute, Counts: tracker.Counts{Seeds: 5, Leechers: 40, Known: true}},
		{Interval: time.Minute},
	})
	if !strings.Contains(line, "swarm: 12 seeds, 40 leechers") {
		t.Fatalf("line %q", line)
	}
	if line := trackerLine([]tracker.TrackerStatus{{Interval: time.Minute}}); strings.Contains(line, "swarm") {
		t.Fatalf("unknown counts shown: %q", line)
	}
}

func TestListenerLineShowsPortMapAndDHT(t *testing.T) {
	s := &client.Stats{DHT: true, DHTNodes: 42}
	if line := listenerLine(s); !strings.Contains(line, "port mapping: off") || !strings.Contains(line, "DHT: 42 nodes") {
		t.Fatalf("line %q", line)
	}
	if line := listenerLine(&client.Stats{}); !strings.Contains(line, "DHT: off") {
		t.Fatalf("line %q", line)
	}
}
