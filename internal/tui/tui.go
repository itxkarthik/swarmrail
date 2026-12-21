package tui

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/itxkarthik/swarmrail/internal/client"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/tracker"

	"charm.land/bubbles/v2/help"
	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/progress"
	"charm.land/bubbles/v2/spinner"
	"charm.land/bubbles/v2/table"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

// Source is what the TUI shows and controls; *client.Torrent in production.
type Source interface {
	Stats() *client.Stats
	Reannounce() (retryAfter time.Duration, ok bool)
	Limits() (down, up int64) // bytes per second; 0 is unlimited
	SetLimits(down, up int64)
}

type TickMsg struct{}

type transferSample struct {
	at    time.Time
	bytes uint64
}

type keyMap struct {
	Reannounce key.Binding
	DownLimit  key.Binding // d lowers it, D raises it
	UpLimit    key.Binding // u lowers it, U raises it
	Quit       key.Binding
}

func defaultKeyMap() keyMap {
	return keyMap{
		Reannounce: key.NewBinding(key.WithKeys("r"), key.WithHelp("r", "reannounce")),
		DownLimit:  key.NewBinding(key.WithKeys("d", "D"), key.WithHelp("d/D", "download limit")),
		UpLimit:    key.NewBinding(key.WithKeys("u", "U"), key.WithHelp("u/U", "upload limit")),
		Quit:       key.NewBinding(key.WithKeys("q", "esc", "ctrl+c"), key.WithHelp("q", "quit")),
	}
}

func (k keyMap) ShortHelp() []key.Binding {
	return []key.Binding{k.Reannounce, k.DownLimit, k.UpLimit, k.Quit}
}
func (k keyMap) FullHelp() [][]key.Binding { return [][]key.Binding{k.ShortHelp()} }

// limitSteps are the rates the limit keys move between, in bytes/s.
var limitSteps = []int64{10e3, 20e3, 50e3, 100e3, 200e3, 500e3, 1e6, 2e6, 5e6, 10e6, 20e6, 50e6, 100e6}

// nextLimit is the limit one step below or above cur; 0 is unlimited. The
// first step down from unlimited is the one below speed, the rate now, so
// a single key press slows the transfer.
func nextLimit(cur int64, speed float64, lower bool) int64 {
	if !lower {
		if cur == 0 {
			return 0
		}
		for _, s := range limitSteps {
			if s > cur {
				return s
			}
		}
		return 0 // past the top step
	}
	ceiling := float64(cur)
	if cur == 0 {
		ceiling = speed
		if speed == 0 {
			ceiling = math.Inf(1)
		}
	}
	for _, s := range slices.Backward(limitSteps) {
		if float64(s) < ceiling {
			return s
		}
	}
	if cur > 0 {
		return cur // already below every step: lowering never raises
	}
	return limitSteps[0]
}

func limitText(rate int64) string {
	if rate == 0 {
		return "unlimited"
	}
	return formatSpeed(float64(rate))
}

func limitLine(down, up int64) string {
	return fmt.Sprintf("Limits: down %s · up %s", limitText(down), limitText(up))
}

type Model struct {
	src              Source
	cancel           context.CancelFunc
	width            int
	height           int
	ready            bool
	progress         progress.Model
	spinner          spinner.Model
	sources          table.Model
	help             help.Model
	keys             keyMap
	localStatus      string
	localStatusUntil time.Time
	pieceMapWidth    int

	transferSamples []transferSample
	downloadRate    float64
	uploadSamples   []transferSample
	uploadRate      float64
}

func NewModel(src Source, cancel context.CancelFunc) Model {
	progressModel := progress.New(progress.WithColors(green), progress.WithoutPercentage())
	spinnerModel := spinner.New(spinner.WithSpinner(spinner.MiniDot), spinner.WithStyle(lipgloss.NewStyle().Foreground(indigo)))
	tableStyles := table.DefaultStyles()
	tableStyles.Header = tableStyles.Header.Foreground(indigo).Bold(true)
	tableStyles.Cell = tableStyles.Cell.Foreground(white)
	tableStyles.Selected = tableStyles.Selected.Foreground(green).Bold(true)
	sources := table.New(table.WithFocused(true), table.WithHeight(6), table.WithStyles(tableStyles))
	helpModel := help.New()
	helpModel.Styles = help.DefaultDarkStyles()
	s, now := src.Stats(), time.Now()
	model := Model{
		src: src, cancel: cancel,
		progress: progressModel, spinner: spinnerModel, sources: sources,
		help: helpModel, keys: defaultKeyMap(), pieceMapWidth: 60,
		transferSamples: []transferSample{{at: now, bytes: s.Transferred}},
		uploadSamples:   []transferSample{{at: now, bytes: s.Uploaded}},
	}
	model.refreshSources(60)
	return model
}

func (m Model) Init() tea.Cmd { return tea.Batch(m.tickCmd(), m.spinner.Tick) }

func (m Model) tickCmd() tea.Cmd {
	return tea.Tick(250*time.Millisecond, func(time.Time) tea.Msg { return TickMsg{} })
}

func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmds []tea.Cmd
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height, m.ready = msg.Width, msg.Height, true
		m.resizeComponents()
		return m, nil
	case TickMsg:
		if !m.localStatusUntil.IsZero() && time.Now().After(m.localStatusUntil) {
			m.localStatus, m.localStatusUntil = "", time.Time{}
		}
		m.updateStats()
		m.refreshSources(m.sources.Width())
		if m.src.Stats().State != client.StateDone {
			cmds = append(cmds, m.tickCmd())
		}
	case spinner.TickMsg:
		var cmd tea.Cmd
		m.spinner, cmd = m.spinner.Update(msg)
		cmds = append(cmds, cmd)
	case tea.KeyPressMsg:
		switch {
		case key.Matches(msg, m.keys.Quit):
			if m.cancel != nil {
				m.cancel()
			}
			return m, tea.Quit
		case key.Matches(msg, m.keys.DownLimit), key.Matches(msg, m.keys.UpLimit):
			down, up := m.src.Limits()
			lower := msg.String() == "d" || msg.String() == "u"
			if key.Matches(msg, m.keys.DownLimit) {
				down = nextLimit(down, m.downloadRate, lower)
			} else {
				up = nextLimit(up, m.uploadRate, lower)
			}
			m.src.SetLimits(down, up)
			m.localStatus = limitLine(down, up)
			m.localStatusUntil = time.Now().Add(3 * time.Second)
			return m, tea.Batch(cmds...) // d and u are also the table's half-page keys
		case key.Matches(msg, m.keys.Reannounce):
			switch retryAfter, ok := m.src.Reannounce(); {
			case ok:
				m.localStatus = "Manual reannounce queued"
			case retryAfter > 0:
				m.localStatus = fmt.Sprintf("Reannounce available in %s", retryAfter.Round(time.Second))
			default:
				m.localStatus = "No trackers to reannounce"
			}
			m.localStatusUntil = time.Now().Add(3 * time.Second)
		}
	}

	var tableCmd tea.Cmd
	m.sources, tableCmd = m.sources.Update(msg)
	cmds = append(cmds, tableCmd)
	return m, tea.Batch(cmds...)
}

func (m *Model) resizeComponents() {
	inner := m.innerWidth()
	m.progress.SetWidth(max(10, inner-8))
	m.help.SetWidth(inner)
	m.pieceMapWidth = inner
	sourceWidth := inner
	if m.width >= 100 && m.height >= 22 {
		sourceWidth = max(36, inner*45/100)
		m.pieceMapWidth = max(30, inner-sourceWidth-3)
	}
	height := 6
	if m.height < 18 {
		height = 4
	} else if m.width >= 100 {
		height = min(10, max(6, m.height-14))
	}
	m.sources.SetWidth(sourceWidth)
	m.sources.SetHeight(height)
	m.refreshSources(sourceWidth)
}

// innerWidth is the content width wrap leaves: padding only when narrow;
// otherwise the box (m.width-4 wide, border included) minus border and padding.
func (m Model) innerWidth() int {
	if m.bare() {
		return max(20, m.width-2)
	}
	return max(20, m.width-8)
}

// bare reports whether the view is drawn without the surrounding box.
func (m Model) bare() bool { return m.width < 70 || m.height < 18 }

func (m *Model) refreshSources(width int) {
	if width <= 0 {
		width = 60
	}
	kindWidth, stateWidth := 12, 10 // "peer/out-utp"
	endpointWidth := max(10, width-kindWidth-stateWidth-6)
	if width < 50 {
		stateWidth = 9
		endpointWidth = max(8, width-kindWidth-stateWidth-6)
	}
	m.sources.SetColumns([]table.Column{{Title: "Type", Width: kindWidth}, {Title: "Endpoint", Width: endpointWidth}, {Title: "State", Width: stateWidth}})
	rows := make([]table.Row, 0)
	for _, source := range m.src.Stats().Sources {
		kind := string(source.Kind)
		switch source.Direction {
		case "inbound":
			kind = "peer/in"
		case "outbound":
			kind = "peer/out"
		}
		if source.Transport == "utp" {
			kind += "-utp"
		}
		rows = append(rows, table.Row{kind, torrent.Printable(source.Endpoint), source.State})
	}
	if len(rows) == 0 {
		rows = append(rows, table.Row{"—", "Waiting for sources", "idle"})
	}
	m.sources.SetRows(rows)
}

func (m *Model) updateStats() {
	s, now := m.src.Stats(), time.Now()
	m.transferSamples = append(m.transferSamples, transferSample{at: now, bytes: s.Transferred})
	m.updateDownloadRate(now, 3*time.Second)
	m.uploadSamples = append(m.uploadSamples, transferSample{at: now, bytes: s.Uploaded})
	m.uploadSamples, m.uploadRate = rollingRate(m.uploadSamples, now, 3*time.Second)
}

func (m *Model) updateDownloadRate(now time.Time, window time.Duration) {
	m.transferSamples, m.downloadRate = rollingRate(m.transferSamples, now, window)
}

// rollingRate drops samples older than window (keeping one at its edge) and
// returns bytes per second across the rest.
func rollingRate(samples []transferSample, now time.Time, window time.Duration) ([]transferSample, float64) {
	cutoff := now.Add(-window)
	first := 0
	for first+1 < len(samples) && !samples[first+1].at.After(cutoff) {
		first++
	}
	samples = samples[first:]
	oldest, latest := samples[0], samples[len(samples)-1]
	elapsed := latest.at.Sub(oldest.at).Seconds()
	if elapsed <= 0 || latest.bytes < oldest.bytes {
		return samples, 0
	}
	return samples, float64(latest.bytes-oldest.bytes) / elapsed
}

func percent(s *client.Stats) float64 {
	if s.TotalLength == 0 {
		return 0
	}
	return max(0, min(1, float64(s.Completed)/float64(s.TotalLength)))
}

func ratio(s *client.Stats) float64 {
	if s.TotalLength == 0 {
		return 0
	}
	return float64(s.Uploaded) / float64(s.TotalLength)
}

func (m Model) View() tea.View {
	s := m.src.Stats()
	pct := percent(s)
	var content string
	switch {
	case !m.ready:
		content = m.status()
	case s.State == client.StateDone && s.Err != nil:
		content = m.wrap(ErrorStyle.Render("Stopped: "+torrent.Printable(s.Err.Error())) + "\n\nPress q to exit")
	case s.State == client.StateDone:
		content = m.wrap(lipgloss.NewStyle().Foreground(green).Bold(true).Render("Finished  "+s.Name) +
			fmt.Sprintf("\n\nUploaded %s · ratio %.2f\n\nPress q to exit", formatBytes(s.Uploaded), ratio(s)))
	default:
		content = m.renderMain(s, pct)
	}
	v := tea.NewView(content)
	v.AltScreen = true
	v.WindowTitle = fmt.Sprintf("SwarmRail · %s · %s %.0f%%", s.Name, s.State, pct*100)
	// The terminal's own progress indicator (taskbar/tab) while downloading.
	if s.State == client.StateDownloading {
		v.ProgressBar = tea.NewProgressBar(tea.ProgressBarDefault, int(pct*100))
	}
	return v
}

func (m Model) renderMain(s *client.Stats, pct float64) string {
	innerWidth := m.innerWidth()
	badgeColor := indigo
	if s.State == client.StateSeeding {
		badgeColor = green
	}
	badge := lipgloss.NewStyle().Foreground(white).Background(badgeColor).Bold(true).Padding(0, 1).Render(s.State.String())
	title := lipgloss.NewStyle().Foreground(white).Bold(true).MaxWidth(max(1, innerWidth-lipgloss.Width(badge)-1)).Render("SwarmRail  " + s.Name)
	header := lipgloss.JoinHorizontal(lipgloss.Top, title, " ", badge)
	status := lipgloss.NewStyle().Foreground(grayLight).MaxWidth(max(10, innerWidth-3)).Render(m.status())
	progressLine := m.progress.ViewAs(pct) + fmt.Sprintf(" %5.1f%%", pct*100)
	sources := SectionStyle.Render("Sources") + "\n" + m.sources.View()
	parts := []string{header, m.spinner.View() + " " + status, progressLine, m.renderStats(m.width < 70, innerWidth)}
	info := lipgloss.NewStyle().Foreground(grayLight).MaxWidth(innerWidth)
	parts = append(parts, info.Render(trackerLine(s.Trackers)), info.Render(listenerLine(s)), info.Render(limitLine(m.src.Limits())))
	if m.width >= 100 && m.height >= 22 {
		piecePanel := lipgloss.NewStyle().Width(m.pieceMapWidth).Render(m.renderPieceMap(s))
		sourcePanel := lipgloss.NewStyle().Width(m.sources.Width()).Render(sources)
		parts = append(parts, lipgloss.JoinHorizontal(lipgloss.Top, piecePanel, "   ", sourcePanel))
	} else {
		if m.width >= 70 && m.height >= 18 {
			parts = append(parts, m.renderPieceMap(s))
		}
		parts = append(parts, sources)
	}
	parts = append(parts, m.help.View(m.keys))
	return m.wrap(strings.Join(parts, "\n"))
}

func trackerLine(trackers []tracker.TrackerStatus) string {
	if len(trackers) == 0 {
		return "Trackers: none"
	}
	working := 0
	var swarm tracker.Counts
	var next time.Time
	var lastErr error
	for _, t := range trackers {
		swarm = swarm.Max(t.Counts)
		if t.Err != nil {
			lastErr = t.Err
		} else if t.Interval > 0 {
			working++
		}
		if next.IsZero() || (!t.NextAt.IsZero() && t.NextAt.Before(next)) {
			next = t.NextAt
		}
	}
	line := fmt.Sprintf("Trackers: %d/%d working", working, len(trackers))
	if swarm.Known {
		line += fmt.Sprintf(" · swarm: %d seeds, %d leechers", swarm.Seeds, swarm.Leechers)
	}
	if wait := time.Until(next); !next.IsZero() && wait > 0 {
		line += fmt.Sprintf(" · next announce in %s", wait.Round(time.Second))
	}
	if lastErr != nil {
		line += " · " + torrent.Printable(lastErr.Error()) // tracker text is untrusted
	}
	return line
}

func listenerLine(s *client.Stats) string {
	state := "stopped"
	if s.Listener.Running {
		state = "listening"
	}
	dht := "off"
	if s.DHT {
		dht = fmt.Sprintf("%d nodes", s.DHTNodes)
	}
	return fmt.Sprintf("Inbound: %s on %s  accepted %d  rejected %d  ·  port mapping: %s  ·  DHT: %s", state, s.Listener.Address, s.Listener.Accepted, s.Listener.Rejected, s.PortMap, dht)
}

func (m Model) wrap(content string) string {
	if m.bare() {
		return lipgloss.NewStyle().MaxWidth(max(1, m.width)).Padding(0, 1).Render(content)
	}
	return lipgloss.NewStyle().Border(lipgloss.RoundedBorder()).BorderForeground(indigo).Padding(0, 1).Width(max(1, m.width-4)).Render(content)
}

func (m Model) status() string {
	if m.localStatus != "" {
		return m.localStatus
	}
	s := m.src.Stats()
	switch {
	case s.State == client.StateSeeding:
		return fmt.Sprintf("Seeding to %d peer(s)", len(s.Sources))
	case len(s.Sources) > 0:
		return fmt.Sprintf("Downloading from %d source(s)", len(s.Sources))
	}
	return "Looking for peers..."
}

func (m Model) renderStats(compact bool, width int) string {
	s := m.src.Stats()
	remaining := s.TotalLength - s.Completed
	seeding := s.State == client.StateSeeding
	if compact {
		if seeding {
			return fmt.Sprintf("%d/%d pcs  Up %s  %s  Ratio %.2f", s.PiecesDone, s.PiecesTotal, formatSpeed(m.uploadRate), formatBytes(s.Uploaded), ratio(s))
		}
		return fmt.Sprintf("%d/%d pcs  %s  Up %s  ETA %s", s.PiecesDone, s.PiecesTotal, formatSpeed(m.downloadRate), formatBytes(s.Uploaded), formatETA(m.downloadRate, remaining))
	}
	contents := []string{
		StatLabel.Render("Pieces:") + StatValue.Render(fmt.Sprintf("%d/%d", s.PiecesDone, s.PiecesTotal)),
		StatLabel.Render("Sources:") + StatValue.Render(fmt.Sprintf("%d", len(s.Sources))),
	}
	if seeding {
		contents = append(contents,
			StatLabel.Render("Upload:")+SpeedStyle.Render(formatSpeed(m.uploadRate)),
			StatLabel.Render("Uploaded:")+StatValue.Render(formatBytes(s.Uploaded)),
			StatLabel.Render("Ratio:")+StatValue.Render(fmt.Sprintf("%.2f", ratio(s))),
			StatLabel.Render("Seeding:")+StatValue.Render(time.Since(s.SeedingSince).Round(time.Second).String()),
		)
	} else {
		contents = append(contents,
			StatLabel.Render("Speed:")+SpeedStyle.Render(formatSpeed(m.downloadRate)),
			StatLabel.Render("Uploaded:")+StatValue.Render(formatBytes(s.Uploaded)),
			StatLabel.Render("Size:")+StatValue.Render(formatBytes(s.TotalLength)),
			StatLabel.Render("ETA:")+StatValue.Render(formatETA(m.downloadRate, remaining)),
		)
	}
	separator := lipgloss.NewStyle().Foreground(grayDark).Render(" │ ")
	available := max(len(contents), width-(len(contents)-1)*lipgloss.Width(separator))
	baseWidth := available / len(contents)
	remainder := available % len(contents)
	cells := make([]string, len(contents))
	for index, content := range contents {
		cellWidth := baseWidth
		if index < remainder {
			cellWidth++
		}
		cells[index] = lipgloss.NewStyle().Width(cellWidth).MaxWidth(cellWidth).Align(lipgloss.Center).Render(content)
	}
	return strings.Join(cells, separator)
}

func (m Model) renderPieceMap(s *client.Stats) string {
	total := s.PiecesTotal
	if total == 0 {
		return SectionStyle.Render("Piece Map") + "\n—"
	}
	width := max(1, min(m.pieceMapWidth-2, total))
	var row strings.Builder
	for i := range width {
		index := int(float64(i) / float64(width) * float64(total))
		if index < len(s.Pieces) && s.Pieces[index] {
			row.WriteString(PieceDone.String())
		} else {
			row.WriteString(PiecePending.String())
		}
	}
	return SectionStyle.Render("Piece Map") + "\n" + row.String()
}

func formatSpeed(bytesPerSec float64) string {
	switch {
	case bytesPerSec >= 1_000_000:
		return fmt.Sprintf("%.1f MB/s", bytesPerSec/1_000_000)
	case bytesPerSec >= 1_000:
		return fmt.Sprintf("%.0f KB/s", bytesPerSec/1_000)
	default:
		return fmt.Sprintf("%.0f B/s", bytesPerSec)
	}
}

func formatBytes(b uint64) string {
	switch {
	case b >= 1_000_000_000:
		return fmt.Sprintf("%.1f GB", float64(b)/1_000_000_000)
	case b >= 1_000_000:
		return fmt.Sprintf("%.1f MB", float64(b)/1_000_000)
	case b >= 1_000:
		return fmt.Sprintf("%.0f KB", float64(b)/1_000)
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatETA(speed float64, remaining uint64) string {
	if speed <= 0 || remaining == 0 {
		return "—"
	}
	seconds := float64(remaining) / speed
	if math.IsInf(seconds, 0) || math.IsNaN(seconds) {
		return "—"
	}
	if seconds < 60 {
		return fmt.Sprintf("%.0fs", seconds)
	}
	if seconds < 3600 {
		return fmt.Sprintf("%.0fm %.0fs", math.Floor(seconds/60), math.Mod(seconds, 60))
	}
	return fmt.Sprintf("%.0fh %.0fm", math.Floor(seconds/3600), math.Mod(seconds/60, 60))
}

// Run shows the TUI until the user quits; cancel is called on quit.
func Run(src Source, cancel context.CancelFunc) error {
	_, err := tea.NewProgram(NewModel(src, cancel)).Run()
	return err
}
