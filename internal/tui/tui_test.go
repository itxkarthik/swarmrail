package tui

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"charm.land/bubbles/v2/table"
	"github.com/itxkarthik/swarmrail/internal/client"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/tracker"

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
	down, up   int64
}

func (f *fakeSource) Stats() *client.Stats     { return &f.stats }
func (f *fakeSource) Limits() (int64, int64)   { return f.down, f.up }
func (f *fakeSource) SetLimits(down, up int64) { f.down, f.up = down, up }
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

func TestNextLimit(t *testing.T) {
	for _, c := range []struct {
		cur   int64
		speed float64
		lower bool
		want  int64
	}{
		{0, 3_400_000, true, 2_000_000},   // first cap: the step below the current speed
		{0, 0, true, 100_000_000},         // idle: the top step
		{0, 5_000, true, 10_000},          // slower than every step: the bottom one
		{2_000_000, 9e9, true, 1_000_000}, // capped: the speed no longer matters
		{300_000, 0, true, 200_000},       // a -max-down between steps
		{10_000, 0, true, 10_000},         // the bottom step stays
		{5_000, 0, true, 5_000},           // a -max-down below every step stays: lowering never raises
		{300_000, 0, false, 500_000},      // up to the next step
		{100_000_000, 0, false, 0},        // past the top: unlimited
		{0, 1e6, false, 0},                // unlimited stays
	} {
		if got := nextLimit(c.cur, c.speed, c.lower); got != c.want {
			t.Errorf("nextLimit(%d, %.0f, lower %v) = %d, want %d", c.cur, c.speed, c.lower, got, c.want)
		}
	}
}

func TestLimitKeys(t *testing.T) {
	src := &fakeSource{stats: client.Stats{Name: "x", PiecesTotal: 1, Pieces: []bool{false}}, up: 1_000_000}
	var model tea.Model = NewModel(src, nil)
	model, _ = model.Update(tea.KeyPressMsg{Code: 'd', Text: "d"})
	model, _ = model.Update(tea.KeyPressMsg{Code: 'u', Text: "U", Mod: tea.ModShift})
	if src.down != 100_000_000 || src.up != 2_000_000 {
		t.Fatalf("limits %d/%d after d, U", src.down, src.up)
	}
	view := viewAt(t, model.(Model), 120, 40)
	if !strings.Contains(view, "Limits: down 100.0 MB/s · up 2.0 MB/s") {
		t.Fatalf("view lacks the limits:\n%s", view)
	}
	if line := limitLine(0, 0); !strings.Contains(line, "down unlimited · up unlimited") {
		t.Fatalf("line %q", line)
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

// d and u are the table's half-page keys too: a limit change must not
// also scroll the sources.
func TestLimitKeysLeaveTableAlone(t *testing.T) {
	m := NewModel(&fakeSource{stats: client.Stats{Name: "x", PiecesTotal: 1, Pieces: []bool{false}}}, nil)
	rows := make([]table.Row, 20)
	for i := range rows {
		rows[i] = table.Row{"peer", fmt.Sprint(i), "idle"}
	}
	m.sources.SetRows(rows)
	var model tea.Model = m
	model, _ = model.Update(tea.KeyPressMsg{Code: 'd', Text: "d"})
	if c := model.(Model).sources.Cursor(); c != 0 {
		t.Fatalf("d moved the sources cursor to %d", c)
	}
}

func TestSourcesShowUTP(t *testing.T) {
	src := &fakeSource{stats: client.Stats{
		Name: "utp", TotalLength: 100, PiecesTotal: 1, Pieces: []bool{false},
		Sources: []piece.SourceSnapshot{
			{Kind: "peer", Endpoint: "1.2.3.4:5", State: "active", Direction: "outbound", Transport: "utp"},
			{Kind: "peer", Endpoint: "1.2.3.5:5", State: "active", Direction: "inbound", Transport: "utp"},
			{Kind: "peer", Endpoint: "1.2.3.6:5", State: "active", Direction: "inbound", Transport: "tcp"},
		},
	}}
	for _, size := range []struct{ width, height int }{{120, 30}, {55, 20}} {
		view := viewAt(t, NewModel(src, nil), size.width, size.height)
		for _, want := range []string{"peer/out-utp", "peer/in-utp", "peer/in "} {
			if !strings.Contains(view, want) {
				t.Fatalf("%dx%d view has no %q:\n%s", size.width, size.height, want, view)
			}
		}
	}
}

// fakeSession is a Session that records what the list asks of it.
type fakeSession struct {
	entries     []client.Entry
	added       []string
	addCfg      client.TorrentConfig
	addID       client.ID
	addErr      error
	removed     map[client.ID]bool // id → deleteData
	paused      []client.ID
	resumed     []client.ID
	forced      map[client.ID]bool
	moved       map[client.ID]int
	limits      map[client.ID][2]int64
	gdown, gup  int64
	reannounced []client.ID
	rechecked   []client.ID
}

func newFakeSession(entries ...client.Entry) *fakeSession {
	return &fakeSession{entries: entries, removed: map[client.ID]bool{}, forced: map[client.ID]bool{},
		moved: map[client.ID]int{}, limits: map[client.ID][2]int64{}}
}

func (f *fakeSession) List() []client.Entry { return slices.Clone(f.entries) }
func (f *fakeSession) Torrent(id client.ID) (*client.Stats, bool) {
	for _, e := range f.entries {
		if e.ID == id {
			return e.Stats, true
		}
	}
	return nil, false
}
func (f *fakeSession) Add(_ context.Context, source string, cfg client.TorrentConfig) (client.ID, error) {
	f.added, f.addCfg = append(f.added, source), cfg
	return f.addID, f.addErr
}
func (f *fakeSession) Remove(id client.ID, deleteData bool) error {
	f.removed[id] = deleteData
	return nil
}
func (f *fakeSession) Pause(id client.ID) error               { f.paused = append(f.paused, id); return nil }
func (f *fakeSession) Resume(id client.ID) error              { f.resumed = append(f.resumed, id); return nil }
func (f *fakeSession) ForceStart(id client.ID, on bool) error { f.forced[id] = on; return nil }
func (f *fakeSession) Move(id client.ID, pos int) error       { f.moved[id] = pos; return nil }
func (f *fakeSession) SetLimits(id client.ID, down, up int64) error {
	f.limits[id] = [2]int64{down, up}
	return nil
}
func (f *fakeSession) Recheck(id client.ID) error { f.rechecked = append(f.rechecked, id); return nil }
func (f *fakeSession) Settings() client.Settings {
	return client.Settings{MaxDownloads: 3, MaxSeeds: 5}
}
func (f *fakeSession) GlobalLimits() (int64, int64)   { return f.gdown, f.gup }
func (f *fakeSession) SetGlobalLimits(down, up int64) { f.gdown, f.gup = down, up }
func (f *fakeSession) Reannounce(id client.ID) (time.Duration, bool) {
	f.reannounced = append(f.reannounced, id)
	return 0, true
}

func press(m tea.Model, ks ...string) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	for _, k := range ks {
		var msg tea.KeyPressMsg
		switch k {
		case "enter":
			msg = tea.KeyPressMsg{Code: tea.KeyEnter}
		case "esc":
			msg = tea.KeyPressMsg{Code: tea.KeyEscape}
		default:
			r := []rune(k)[0]
			msg = tea.KeyPressMsg{Code: unicode.ToLower(r), Text: k}
			if unicode.IsUpper(r) {
				msg.Mod = tea.ModShift
			}
		}
		m, cmd = m.Update(msg)
	}
	return m, cmd
}

func typeText(m tea.Model, s string) tea.Model {
	for _, r := range s {
		m, _ = m.Update(tea.KeyPressMsg{Code: r, Text: string(r)})
	}
	return m
}

// run carries out the session call a key started and hands its result back.
func run(t *testing.T, m tea.Model, cmd tea.Cmd) tea.Model {
	t.Helper()
	if cmd == nil {
		t.Fatal("no command")
	}
	m, _ = m.Update(cmd())
	return m
}

var idA, idB = client.ID{0xa}, client.ID{0xb}

func twoEntries() *fakeSession {
	return newFakeSession(
		client.Entry{ID: idA, Name: "alpha", State: client.StateDownloading, Stats: &client.Stats{Name: "alpha", TotalLength: 100, PiecesTotal: 1, Pieces: []bool{false}}},
		client.Entry{ID: idB, Name: "beta", State: client.StatePaused, Position: 1, Stats: &client.Stats{Name: "beta", TotalLength: 100, PiecesTotal: 1, Pieces: []bool{false}}},
	)
}

func sized(m tea.Model) tea.Model {
	m, _ = m.Update(tea.WindowSizeMsg{Width: 120, Height: 30})
	return m
}

func TestListAddsMagnetAndPath(t *testing.T) {
	f := newFakeSession()
	m := sized(NewApp(f, client.TorrentConfig{OutputDir: "/dl", SeedRatio: 2}, nil))
	link := "magnet:?xt=urn:btih:" + strings.Repeat("ab", 20)
	m, _ = press(m, "a")
	m = typeText(m, link)
	m, cmd := press(m, "enter")
	m = run(t, m, cmd)
	m, _ = press(m, "a")
	m = typeText(m, "/x/a.torrent")
	_, cmd = press(m, "enter")
	run(t, m, cmd)
	if !slices.Equal(f.added, []string{link, "/x/a.torrent"}) || f.addCfg.OutputDir != "/dl" || f.addCfg.SeedRatio != 2 {
		t.Fatalf("added %q with %+v", f.added, f.addCfg)
	}
}

func TestListAddDuplicateFocusesIt(t *testing.T) {
	f := twoEntries()
	f.addID, f.addErr = idB, client.ErrExists
	m := sized(NewApp(f, client.TorrentConfig{}, nil))
	m, _ = press(m, "a")
	m = typeText(m, "/x/b.torrent")
	m, cmd := press(m, "enter")
	m = run(t, m, cmd)
	if got := m.(App).selected(); got != idB {
		t.Fatalf("selected %v, want the existing torrent", got)
	}
}

func TestListRemoveConfirm(t *testing.T) {
	f := twoEntries()
	m := sized(NewApp(f, client.TorrentConfig{}, nil))
	m, cmd := press(m, "x", "esc")
	if cmd != nil {
		t.Fatal("esc still removes")
	}
	m, cmd = press(m, "x", "k")
	m = run(t, m, cmd)
	if del, ok := f.removed[idA]; !ok || del {
		t.Fatalf("k: removed %v", f.removed)
	}
	m, _ = press(m, "j")
	_, cmd = press(m, "x", "d")
	run(t, m, cmd)
	if del, ok := f.removed[idB]; !ok || !del {
		t.Fatalf("d: removed %v", f.removed)
	}
}

func TestListPauseForceMove(t *testing.T) {
	f := twoEntries()
	m := sized(NewApp(f, client.TorrentConfig{}, nil))
	for _, k := range []string{"p", "f"} {
		var cmd tea.Cmd
		m, cmd = press(m, k)
		m = run(t, m, cmd)
	}
	m, _ = press(m, "j")
	for _, k := range []string{"p", "K"} {
		var cmd tea.Cmd
		m, cmd = press(m, k)
		m = run(t, m, cmd)
	}
	if !slices.Equal(f.paused, []client.ID{idA}) || !slices.Equal(f.resumed, []client.ID{idB}) || !f.forced[idA] {
		t.Fatalf("paused %v resumed %v forced %v", f.paused, f.resumed, f.forced)
	}
	if pos, ok := f.moved[idB]; !ok || pos != 0 {
		t.Fatalf("K moved %v", f.moved)
	}
	_, cmd := press(m, "J")
	run(t, m, cmd)
	if f.moved[idB] != 2 {
		t.Fatalf("J moved %v", f.moved)
	}
}

func TestListDetailAndBack(t *testing.T) {
	f := twoEntries()
	m := sized(NewApp(f, client.TorrentConfig{}, nil))
	m, _ = press(m, "d") // on the list: the global limit
	if f.gdown == 0 || len(f.limits) != 0 {
		t.Fatalf("list d: global %d, per-torrent %v", f.gdown, f.limits)
	}
	m, _ = press(m, "enter")
	if v := m.View().Content; !strings.Contains(v, "Sources") || !strings.Contains(v, "alpha") {
		t.Fatalf("enter did not open the detail view:\n%s", v)
	}
	m, cmd := press(m, "u") // in the detail view: this torrent's limit
	if len(f.limits) != 0 {
		t.Fatal("the limit was set on the UI goroutine, which a running recheck would block")
	}
	m = run(t, m, cmd)
	if l, ok := f.limits[idA]; !ok || l[1] == 0 {
		t.Fatalf("detail u: per-torrent %v", f.limits)
	}
	m, _ = press(m, "esc")
	if v := m.View().Content; !strings.Contains(v, "beta") || strings.Contains(v, "Sources") {
		t.Fatalf("esc did not go back to the list:\n%s", v)
	}
}

func TestListFitsSmallTerminals(t *testing.T) {
	f := twoEntries()
	f.entries = append(f.entries, client.Entry{ID: client.ID{0xc}, Name: "fetching\x1b[2J", State: client.StateFetching, Position: 2})
	for _, size := range []struct {
		w, h int
		last string // the rightmost column it has room for
	}{{120, 30, "↑"}, {60, 12, "Done"}, {30, 6, "State"}} {
		var m tea.Model = NewApp(f, client.TorrentConfig{}, nil)
		m, _ = m.Update(tea.WindowSizeMsg{Width: size.w, Height: size.h})
		v := m.View().Content
		if strings.Contains(v, "\x1b[2J") {
			t.Fatalf("raw escape in the view")
		}
		lines := strings.Split(v, "\n")
		for _, line := range lines {
			if got := lipgloss.Width(line); got > size.w {
				t.Fatalf("%dx%d line width %d:\n%s", size.w, size.h, got, v)
			}
		}
		if !strings.Contains(v, size.last) || len(lines) > size.h {
			t.Fatalf("%dx%d: no %q column or %d lines:\n%s", size.w, size.h, size.last, len(lines), v)
		}
	}
}

// A paused torrent's run has ended, but its detail view says Paused, not
// Finished with "press q to exit".
func TestDetailShowsSessionState(t *testing.T) {
	f := twoEntries()
	f.entries[0].State, f.entries[0].Stats.State = client.StatePaused, client.StateDone
	m, _ := press(sized(NewApp(f, client.TorrentConfig{}, nil)), "enter")
	if v := m.View().Content; !strings.Contains(v, "Paused") || strings.Contains(v, "Finished") || strings.Contains(v, "Press q") {
		t.Fatalf("detail of a paused torrent:\n%s", v)
	}
	if f.entries[0].Stats.State != client.StateDone {
		t.Fatal("the session's snapshot was modified")
	}
}

func TestListRecheck(t *testing.T) {
	f := twoEntries()
	m, cmd := press(sized(NewApp(f, client.TorrentConfig{}, nil)), "c")
	run(t, m, cmd)
	if !slices.Equal(f.rechecked, []client.ID{idA}) {
		t.Fatalf("rechecked %v", f.rechecked)
	}
}

func TestListPauseKeyResumesFinished(t *testing.T) {
	f := twoEntries()
	f.entries[0].State = client.StateFinished
	m, cmd := press(sized(NewApp(f, client.TorrentConfig{}, nil)), "p")
	run(t, m, cmd)
	if !slices.Equal(f.resumed, []client.ID{idA}) || len(f.paused) != 0 {
		t.Fatalf("resumed %v paused %v", f.resumed, f.paused)
	}
}

// Limit keys pressed while an earlier change waits behind a recheck step
// on from what was asked, and the last one wins.
func TestDetailLimitKeysWhileWaiting(t *testing.T) {
	f := twoEntries()
	m, _ := press(sized(NewApp(f, client.TorrentConfig{}, nil)), "enter")
	m, first := press(m, "d")
	m, _ = m.Update(TickMsg{}) // reads the old limit back from the session
	m, second := press(m, "d")
	if second != nil {
		t.Fatal("two changes in flight: they could land in either order")
	}
	m, next := m.Update(first())
	one := f.limits[idA][0]
	if next == nil {
		t.Fatal("the second change was dropped")
	}
	m.Update(next())
	if two := f.limits[idA][0]; one == 0 || two >= one {
		t.Fatalf("limits %d then %d, want the second a step lower", one, two)
	}
}

// The question before an irreversible delete names what goes.
func TestRemovePromptNamesTorrent(t *testing.T) {
	f := twoEntries()
	f.entries[1].Name = "beta\x1b[2J" + strings.Repeat("x", 300)
	m, _ := press(sized(NewApp(f, client.TorrentConfig{}, nil)), "j", "x")
	v := m.View().Content
	i := strings.Index(v, "Remove beta")
	if i < 0 || strings.Contains(v, "\x1b[2J") {
		t.Fatalf("prompt does not name the torrent:\n%s", v)
	}
	if line, _, _ := strings.Cut(v[i:], "\n"); !strings.Contains(line, "esc cancel") {
		t.Fatalf("a long name pushed the choices off the line: %q", line)
	}
}

func TestListShowsPeers(t *testing.T) {
	f := twoEntries()
	f.entries[0].Stats.Sources = []piece.SourceSnapshot{{Kind: piece.SourcePeer}, {Kind: piece.SourcePeer}, {Kind: piece.SourceWebSeed}}
	v := regexp.MustCompile("\x1b\\[[0-9;]*m").ReplaceAllString(sized(NewApp(f, client.TorrentConfig{}, nil)).View().Content, "")
	if !strings.Contains(v, "Peers") {
		t.Fatalf("no peers column:\n%s", v)
	}
	for line := range strings.Lines(v) {
		if strings.Contains(line, "alpha") && !slices.Contains(strings.Fields(line), "2") {
			t.Fatalf("alpha has 2 peers and a webseed: %q", line)
		}
	}
}

// An add can check data on disk for minutes: the list says so until it is
// done, past other messages.
func TestAddingShownUntilDone(t *testing.T) {
	m := sized(NewApp(newFakeSession(), client.TorrentConfig{}, nil))
	m, _ = press(m, "a")
	m, cmd := press(typeText(m, "/x/big.torrent"), "enter")
	a := m.(App)
	a.statusUntil = time.Now().Add(-time.Second) // any message has had its time
	m, _ = a.Update(TickMsg{})
	if v := m.View().Content; !strings.Contains(v, "Adding /x/big.torrent") {
		t.Fatalf("nothing shows the add under way:\n%s", v)
	}
	m = run(t, m, cmd)
	a = m.(App)
	a.statusUntil = time.Now().Add(-time.Second)
	m, _ = a.Update(TickMsg{})
	if v := m.View().Content; strings.Contains(v, "Adding") {
		t.Fatalf("still adding after the add ended:\n%s", v)
	}
}

// slowAdd is a session whose Add checks data until its context ends.
type slowAdd struct {
	*fakeSession
	started, ended chan struct{}
}

func (s slowAdd) Add(ctx context.Context, _ string, _ client.TorrentConfig) (client.ID, error) {
	close(s.started)
	<-ctx.Done()
	close(s.ended)
	return client.ID{}, ctx.Err()
}

// The program can end without q, on a signal: that stops an add's data
// check too, which closing the session would otherwise wait for.
func TestRunEndStopsAdd(t *testing.T) {
	s := slowAdd{newFakeSession(), make(chan struct{}), make(chan struct{})}
	ctx, kill := context.WithCancel(t.Context())
	defer kill()
	in, keys := io.Pipe()
	defer keys.Close()
	cancelled, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		Run(s, client.TorrentConfig{}, sync.OnceFunc(func() { close(cancelled) }), tea.WithContext(ctx), tea.WithInput(in),
			tea.WithOutput(io.Discard), tea.WithWindowSize(100, 30))
	}()
	io.WriteString(keys, "a")
	io.WriteString(keys, "/x.torrent")
	io.WriteString(keys, "\r")
	wait := func(c chan struct{}, what string) {
		t.Helper()
		select {
		case <-c:
		case <-time.After(5 * time.Second):
			t.Fatal(what)
		}
	}
	wait(s.started, "the add never started")
	kill()
	wait(done, "the program did not end")
	wait(s.ended, "the add goes on after the program ended")
	wait(cancelled, "the session was not told to stop")
}

// A magnet link is long and can hold a tracker's passkey: the line about
// adding it names it instead, and stays one line.
func TestAddingLineShortAndPrivate(t *testing.T) {
	for _, src := range []string{
		"magnet:?xt=urn:btih:" + strings.Repeat("a", 40) + "&dn=Big+Buck" + strings.Repeat("&tr=http%3A%2F%2Ft%2FSECRET%2Fannounce", 12),
		"/x/" + strings.Repeat("long", 100) + ".torrent",
	} {
		m := sized(NewApp(newFakeSession(), client.TorrentConfig{}, nil))
		before := lipgloss.Height(m.View().Content)
		m, _ = press(m, "a")
		m, _ = press(typeText(m, src), "enter")
		v := m.View().Content
		if strings.Contains(v, "SECRET") || !strings.Contains(v, "Adding ") || !strings.Contains(v, "on disk") {
			t.Fatalf("adding line:\n%s", v)
		}
		if strings.HasPrefix(src, "magnet:") && !strings.Contains(v, "Adding Big Buck") {
			t.Fatalf("does not name the magnet:\n%s", v)
		}
		if h := lipgloss.Height(v); h != before {
			t.Fatalf("the screen grew from %d to %d lines", before, h)
		}
	}
}

// Why a torrent stopped shows for the selected one, on one line, and in
// full on enter, even if it never opened.
func TestErrorReasonShown(t *testing.T) {
	f := twoEntries()
	f.entries[0].State, f.entries[0].Stats = client.StateError, nil
	f.entries[0].Err = errors.New("/mnt/usb/" + strings.Repeat("deep/", 40) + "alpha is missing; unless it is put back first, resuming downloads it again")
	m := sized(NewApp(f, client.TorrentConfig{}, nil))
	v := m.View().Content
	if !strings.Contains(v, "Error: /mnt/usb/deep") {
		t.Fatalf("no reason in the list:\n%s", v)
	}
	f.entries[0].Err = nil
	if want := lipgloss.Height(sized(NewApp(f, client.TorrentConfig{}, nil)).View().Content); lipgloss.Height(v) != want {
		t.Fatalf("the reason grew the screen to %d lines, from %d", lipgloss.Height(v), want)
	}
	f.entries[0].Err = m.(App).entries[0].Err
	m, _ = press(m, "enter")
	v = regexp.MustCompile("\x1b\\[[0-9;]*m").ReplaceAllString(m.View().Content, "")
	if !strings.Contains(strings.Join(strings.Fields(strings.ReplaceAll(v, "│", "")), " "), "resuming downloads it again") {
		t.Fatalf("the full reason is not in the details:\n%s", v)
	}
	if m, _ = press(m, "esc"); m.(App).mode != modeList {
		t.Fatal("esc does not lead back to the list")
	}
}

// The details of a torrent that never opened follow the session: a magnet
// tried again no longer shows its old error.
func TestDetailsFollowRetry(t *testing.T) {
	f := twoEntries()
	f.entries[0].State, f.entries[0].Stats, f.entries[0].Err = client.StateError, nil, errors.New("no peer; trying again")
	m, _ := press(sized(NewApp(f, client.TorrentConfig{}, nil)), "enter")
	f.entries[0].State, f.entries[0].Err = client.StateFetching, nil
	m, _ = m.Update(TickMsg{})
	if v := m.View().Content; strings.Contains(v, "Error") || !strings.Contains(v, client.StateFetching.String()) {
		t.Fatalf("details after the retry began:\n%s", v)
	}
}

// styledText returns the text drawn with the SGR parameters sgr, one entry
// per line that has any.
func styledText(view, sgr string) (out []string) {
	runs := regexp.MustCompile(`\x1b\[([0-9;]*)m([^\x1b]*)`)
	for _, line := range strings.Split(view, "\n") {
		var text string
		for _, run := range runs.FindAllStringSubmatch(line, -1) {
			if strings.Contains(run[1], sgr) {
				text += run[2]
			}
		}
		if text != "" {
			out = append(out, text)
		}
	}
	return out
}

func TestListTitleFillsWidth(t *testing.T) {
	const onIndigo = "48;2;124;58;237"
	for _, width := range []int{60, 72, 80, 132} {
		var m tea.Model = NewApp(twoEntries(), client.TorrentConfig{}, nil)
		m, _ = m.Update(tea.WindowSizeMsg{Width: width, Height: 24})
		inner := width - 8 // the box, its padding and margin
		if m.(App).bare() {
			inner = width - 2
		}
		if bar := styledText(m.View().Content, onIndigo); len(bar) != 1 || lipgloss.Width(bar[0]) != inner {
			t.Errorf("width %d: title bar %q, want one line of %d", width, bar, inner)
		}
	}
}

func TestSelectedRowIsGreen(t *testing.T) {
	const onGreen = "38;2;34;197;94"
	m := sized(NewApp(twoEntries(), client.TorrentConfig{}, nil))
	m, _ = press(m, "j")
	if rows := styledText(m.View().Content, onGreen); len(rows) != 1 || !strings.Contains(rows[0], "beta") {
		t.Errorf("list: green rows %q, want only beta's", rows)
	}
	src := &fakeSource{stats: client.Stats{Sources: []piece.SourceSnapshot{{Kind: "webseed", Endpoint: "first"}, {Kind: "webseed", Endpoint: "second"}}}}
	green := strings.Join(styledText(viewAt(t, NewModel(src, nil), 120, 30), onGreen), "\n") // the speed is green too
	if !strings.Contains(green, "first") || strings.Contains(green, "second") {
		t.Errorf("details: green text %q, want the first source's row and not the second's", green)
	}
}
