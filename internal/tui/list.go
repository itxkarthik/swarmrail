package tui

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"charm.land/bubbles/v2/help"
	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/spinner"
	"charm.land/bubbles/v2/table"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/itxkarthik/swarmrail/internal/client"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// Session is what the TUI lists and controls; *client.Session in
// production.
type Session interface {
	List() []client.Entry
	Torrent(id client.ID) (*client.Stats, bool)
	Add(ctx context.Context, source string, cfg client.TorrentConfig) (client.ID, error)
	Remove(id client.ID, deleteData bool) error
	Pause(id client.ID) error
	Resume(id client.ID) error
	ForceStart(id client.ID, on bool) error
	Move(id client.ID, position int) error
	SetLimits(id client.ID, down, up int64) error
	GlobalLimits() (down, up int64)
	SetGlobalLimits(down, up int64)
	Reannounce(id client.ID) (time.Duration, bool)
	Recheck(id client.ID) error
	Settings() client.Settings
}

type mode int

const (
	modeList mode = iota
	modeAdd
	modeConfirm // remove: keep or delete the data?
	modeDetail
)

// doneMsg and addedMsg carry back session calls made off the UI
// goroutine: an Add checks data on disk, and the others wait behind it.
type doneMsg struct{ err error }

// limitsMsg is a doneMsg for a detail view's speed limits.
type limitsMsg struct {
	src *torrentSource
	err error
}

type addedMsg struct {
	src string
	id  client.ID
	err error
}

type listKeyMap struct {
	Add, Pause, Force, Up, Down, Remove, Recheck, Open, DownLimit, UpLimit, Quit key.Binding
}

func (k listKeyMap) ShortHelp() []key.Binding {
	return []key.Binding{k.Add, k.Pause, k.Force, k.Up, k.Remove, k.Recheck, k.Open, k.DownLimit, k.Quit}
}
func (k listKeyMap) FullHelp() [][]key.Binding { return [][]key.Binding{k.ShortHelp()} }

var listKeys = listKeyMap{
	Add:       key.NewBinding(key.WithKeys("a"), key.WithHelp("a", "add")),
	Pause:     key.NewBinding(key.WithKeys("p"), key.WithHelp("p", "pause/resume")),
	Force:     key.NewBinding(key.WithKeys("f"), key.WithHelp("f", "force")),
	Up:        key.NewBinding(key.WithKeys("K"), key.WithHelp("K/J", "move")),
	Down:      key.NewBinding(key.WithKeys("J")),
	Remove:    key.NewBinding(key.WithKeys("x"), key.WithHelp("x", "remove")),
	Recheck:   key.NewBinding(key.WithKeys("c"), key.WithHelp("c", "recheck")),
	Open:      key.NewBinding(key.WithKeys("enter"), key.WithHelp("enter", "details")),
	DownLimit: key.NewBinding(key.WithKeys("d", "D"), key.WithHelp("d/D u/U", "total limits")),
	UpLimit:   key.NewBinding(key.WithKeys("u", "U")),
	Quit:      key.NewBinding(key.WithKeys("q", "ctrl+c"), key.WithHelp("q", "quit")),
}

// rates is a torrent's recent transfer, for its speed columns.
type rates struct {
	down, up         []transferSample
	downRate, upRate float64
}

// App is the torrent list, with one torrent's detail view on enter.
type App struct {
	s             Session
	defaults      client.TorrentConfig
	cancel        context.CancelFunc
	ctx           context.Context // ends on quit, stopping an Add's data check
	stop          context.CancelFunc
	width, height int
	ready         bool
	mode          mode
	entries       []client.Entry
	rates         map[client.ID]*rates
	table         table.Model
	cols          []int    // which of allColumns show, for the width
	input         string   // the add box
	adding        []string // sources whose Add is under way
	help          help.Model
	confirm       client.ID
	detail        Model
	src           *torrentSource // the detail view's torrent
	status        string
	statusUntil   time.Time
}

// NewApp lists s; torrents added from it get defaults. cancel is called on
// quit.
func NewApp(s Session, defaults client.TorrentConfig, cancel context.CancelFunc) App {
	styles := table.DefaultStyles()
	styles.Header = styles.Header.Foreground(indigo).Bold(true)
	// No cell colour: it would paint over the selected row's.
	styles.Selected = styles.Selected.Foreground(green).Bold(true)
	km := table.DefaultKeyMap() // without d and u, which set limits here
	km.HalfPageUp, km.HalfPageDown = key.NewBinding(key.WithDisabled()), key.NewBinding(key.WithDisabled())
	h := help.New()
	h.Styles = help.DefaultDarkStyles()
	ctx, stop := context.WithCancel(context.Background())
	a := App{s: s, defaults: defaults, cancel: cancel, ctx: ctx, stop: stop, rates: map[client.ID]*rates{},
		table: table.New(table.WithFocused(true), table.WithStyles(styles), table.WithKeyMap(km)), help: h}
	a.resize() // the table needs columns before rows
	a.refresh(client.ID{})
	return a
}

func (a App) Init() tea.Cmd { return a.tick() }

func (a App) tick() tea.Cmd {
	return tea.Tick(250*time.Millisecond, func(time.Time) tea.Msg { return TickMsg{} })
}

// selected is the torrent under the cursor, or the zero ID if none.
func (a App) selected() client.ID {
	if e, ok := a.current(); ok {
		return e.ID
	}
	return client.ID{}
}

func (a App) current() (client.Entry, bool) {
	if c := a.table.Cursor(); c >= 0 && c < len(a.entries) {
		return a.entries[c], true
	}
	return client.Entry{}, false
}

func (a *App) say(s string) {
	a.status, a.statusUntil = torrent.Printable(s), time.Now().Add(5*time.Second)
}

// call runs f off the UI goroutine.
func (a App) call(f func() error) tea.Cmd { return func() tea.Msg { return doneMsg{f()} } }

func (a App) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		a.width, a.height, a.ready = msg.Width, msg.Height, true
		focus := a.selected()
		a.resize()
		a.refresh(focus)
		if a.mode == modeDetail {
			d, _ := a.detail.Update(msg)
			a.detail = d.(Model)
		}
		return a, nil
	case TickMsg:
		if !a.statusUntil.IsZero() && time.Now().After(a.statusUntil) {
			a.status, a.statusUntil = "", time.Time{}
		}
		a.refresh(a.selected())
		if a.mode == modeDetail {
			d, _ := a.detail.Update(msg) // its own next tick is dropped: this one goes on
			a.detail = d.(Model)
		}
		return a, a.tick()
	case spinner.TickMsg:
		if a.mode != modeDetail {
			return a, nil
		}
		d, cmd := a.detail.Update(msg)
		a.detail = d.(Model)
		return a, cmd
	case doneMsg:
		if msg.err != nil {
			a.say("Error: " + msg.err.Error())
		}
		a.refresh(a.selected())
		return a, nil
	case limitsMsg:
		msg.src.sending = false
		if msg.err != nil {
			a.say("Error: " + msg.err.Error())
		}
		return a, msg.src.send()
	case addedMsg:
		if i := slices.Index(a.adding, msg.src); i >= 0 {
			a.adding = slices.Delete(slices.Clone(a.adding), i, i+1)
		}
		switch {
		case errors.Is(msg.err, client.ErrExists):
			a.say("Already in the session")
		case msg.err != nil:
			a.say("Error: " + msg.err.Error())
			a.refresh(a.selected())
			return a, nil
		default:
			a.say("Added")
		}
		a.refresh(msg.id)
		return a, nil
	case tea.PasteMsg:
		if a.mode == modeAdd {
			a.input += msg.Content
		}
		return a, nil
	case tea.KeyPressMsg:
		return a.key(msg)
	}
	return a, nil
}

func (a App) key(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if msg.String() == "ctrl+c" || msg.String() == "q" && a.mode != modeAdd {
		a.stop()
		if a.cancel != nil {
			a.cancel()
		}
		return a, tea.Quit
	}
	switch a.mode {
	case modeAdd:
		switch msg.String() {
		case "esc":
			a.mode = modeList
			return a, nil
		case "enter":
			a.mode = modeList
			src := strings.Trim(strings.TrimSpace(a.input), `"'`) // a dropped path arrives quoted
			if src == "" {
				return a, nil
			}
			a.adding = append(slices.Clone(a.adding), src)
			a.status = "" // shows it at once
			s, ctx, cfg := a.s, a.ctx, a.defaults
			return a, func() tea.Msg { id, err := s.Add(ctx, src, cfg); return addedMsg{src, id, err} }
		}
		if msg.String() == "backspace" {
			if r := []rune(a.input); len(r) > 0 {
				a.input = string(r[:len(r)-1])
			}
		} else {
			a.input += msg.Text
		}
		return a, nil
	case modeConfirm:
		a.mode = modeList
		id := a.confirm
		switch msg.String() {
		case "k":
			return a, a.call(func() error { return a.s.Remove(id, false) })
		case "d":
			return a, a.call(func() error { return a.s.Remove(id, true) })
		}
		return a, nil
	case modeDetail:
		if msg.String() == "esc" {
			a.mode = modeList
			return a, nil
		}
		d, cmd := a.detail.Update(msg)
		a.detail = d.(Model)
		return a, tea.Batch(cmd, a.src.send())
	}

	e, ok := a.current()
	switch {
	case key.Matches(msg, listKeys.Add):
		a.mode, a.input = modeAdd, ""
		return a, nil
	case key.Matches(msg, listKeys.DownLimit), key.Matches(msg, listKeys.UpLimit):
		down, up := a.s.GlobalLimits()
		var downRate, upRate float64
		for _, r := range a.rates {
			downRate, upRate = downRate+r.downRate, upRate+r.upRate
		}
		lower := msg.String() == "d" || msg.String() == "u"
		if key.Matches(msg, listKeys.DownLimit) {
			down = nextLimit(down, downRate, lower)
		} else {
			up = nextLimit(up, upRate, lower)
		}
		a.s.SetGlobalLimits(down, up)
		a.say("Total " + limitLine(down, up))
		return a, nil
	case !ok:
	case key.Matches(msg, listKeys.Pause):
		if e.State == client.StatePaused || e.State == client.StateError || e.State == client.StateFinished {
			return a, a.call(func() error { return a.s.Resume(e.ID) })
		}
		return a, a.call(func() error { return a.s.Pause(e.ID) })
	case key.Matches(msg, listKeys.Force):
		return a, a.call(func() error { return a.s.ForceStart(e.ID, !e.Force) })
	case key.Matches(msg, listKeys.Up):
		if e.Position == 0 {
			return a, nil
		}
		return a, a.call(func() error { return a.s.Move(e.ID, e.Position-1) })
	case key.Matches(msg, listKeys.Down):
		return a, a.call(func() error { return a.s.Move(e.ID, e.Position+1) })
	case key.Matches(msg, listKeys.Recheck):
		a.say("Checking " + e.Name + ": hashing all its data...")
		return a, a.call(func() error { return a.s.Recheck(e.ID) })
	case key.Matches(msg, listKeys.Remove):
		a.mode, a.confirm = modeConfirm, e.ID
		return a, nil
	case key.Matches(msg, listKeys.Open):
		if e.Stats == nil && e.Err != nil { // never opened: the details are why
			e.Stats = &client.Stats{Name: e.Name, State: e.State, Err: e.Err}
		}
		if e.Stats == nil {
			a.say("No details yet: " + e.State.String())
			return a, nil
		}
		a.mode, a.src = modeDetail, &torrentSource{s: a.s, id: e.ID, e: e, last: e.Stats}
		a.detail = NewModel(a.src, nil)
		d, _ := a.detail.Update(tea.WindowSizeMsg{Width: a.width, Height: a.height})
		a.detail = d.(Model)
		return a, a.detail.spinner.Tick
	}
	var cmd tea.Cmd
	a.table, cmd = a.table.Update(msg)
	return a, cmd
}

// refresh reads the list again and puts the cursor on focus, if it is
// still there.
func (a *App) refresh(focus client.ID) {
	a.entries = a.s.List()
	now, rows := time.Now(), make([]table.Row, 0, len(a.entries))
	seen := map[client.ID]bool{}
	cursor := min(a.table.Cursor(), max(0, len(a.entries)-1))
	for i, e := range a.entries {
		seen[e.ID] = true
		if a.src != nil && e.ID == a.src.id {
			if a.src.changed || a.src.sending { // the session does not have them yet
				e.MaxDown, e.MaxUp = a.src.Limits()
			}
			a.src.e = e
		}
		if e.ID == focus {
			cursor = i
		}
		r := a.rates[e.ID]
		if r == nil {
			r = &rates{}
			a.rates[e.ID] = r
		}
		done, peers := "—", "—"
		if e.Stats != nil {
			r.down = append(r.down, transferSample{now, e.Stats.Transferred})
			r.up = append(r.up, transferSample{now, e.Stats.Uploaded})
			r.down, r.downRate = rollingRate(r.down, now, 3*time.Second)
			r.up, r.upRate = rollingRate(r.up, now, 3*time.Second)
			done = fmt.Sprintf("%.0f%%", percent(e.Stats)*100)
			n := 0
			for _, s := range e.Stats.Sources {
				if s.Kind == piece.SourcePeer {
					n++
				}
			}
			peers = fmt.Sprint(n)
		}
		state := e.State.String()
		if e.Force {
			state += " (forced)"
		}
		cells := []string{fmt.Sprint(e.Position + 1), torrent.Printable(e.Name), state, done, peers, formatSpeed(r.downRate), formatSpeed(r.upRate)}
		row := make(table.Row, len(a.cols))
		for i, c := range a.cols {
			row[i] = cells[c]
		}
		rows = append(rows, row)
	}
	for id := range a.rates {
		if !seen[id] {
			delete(a.rates, id)
		}
	}
	a.table.SetRows(rows)
	a.table.SetCursor(cursor)
}

var allColumns = []table.Column{{Title: "#", Width: 3}, {Title: "Name"}, {Title: "State", Width: 20}, {Title: "Done", Width: 5},
	{Title: "Peers", Width: 5}, {Title: "↓", Width: 10}, {Title: "↑", Width: 10}}

// resize fits the columns to the width: the name takes what the others
// leave, and narrow terminals drop the peers, then the speeds, then the
// number and progress. refresh fills the rows again.
func (a *App) resize() {
	inner := max(20, a.width-2)
	if !a.bare() {
		inner = max(20, a.width-8)
	}
	switch {
	case inner < 50:
		a.cols = []int{1, 2}
	case inner < 80:
		a.cols = []int{0, 1, 2, 3}
	case inner < 90:
		a.cols = []int{0, 1, 2, 3, 5, 6}
	default:
		a.cols = []int{0, 1, 2, 3, 4, 5, 6}
	}
	cols := make([]table.Column, len(a.cols))
	used := 2 * len(cols) // cell padding
	for i, c := range a.cols {
		cols[i] = allColumns[c]
		used += cols[i].Width
	}
	for i := range cols {
		switch cols[i].Title {
		case "Name":
			cols[i].Width = max(6, inner-used)
		case "State":
			if inner < 50 {
				cols[i].Width = 12
			}
		}
	}
	a.table.SetRows(nil) // rows must match the columns
	a.table.SetColumns(cols)
	a.table.SetWidth(inner)
	chrome := 6 // title, totals, status, help, and the table's header and rule
	if !a.bare() {
		chrome += 2 // the box
	}
	a.table.SetHeight(max(2, a.height-chrome))
	a.help.SetWidth(inner)
}

func (a App) bare() bool { return a.width < 70 || a.height < 18 }

func (a App) View() tea.View {
	if a.mode == modeDetail {
		return a.detail.View()
	}
	var content string
	if !a.ready {
		content = "Loading..."
	} else {
		var b strings.Builder
		b.WriteString(HeaderStyle.Width(a.table.Width()).Render("SwarmRail") + "\n")
		b.WriteString(a.totals() + "\n")
		b.WriteString(a.table.View() + "\n")
		switch a.mode {
		case modeAdd:
			b.WriteString("Add (magnet link or .torrent path, enter adds, esc cancels): " + torrent.Printable(a.input) + "█")
		case modeConfirm:
			b.WriteString(ErrorStyle.Render(a.removePrompt()))
		default:
			e, _ := a.current()
			switch {
			case a.status != "":
				b.WriteString(a.status)
			case len(a.adding) > 0:
				b.WriteString(a.fit("Adding ", client.SourceName(a.adding[0]), ": checking any data already on disk..."))
			case e.Err != nil:
				b.WriteString(ErrorStyle.Render(a.fit("Error: ", torrent.Printable(e.Err.Error()), "")))
			}
		}
		b.WriteString("\n" + a.help.View(listKeys))
		content = frame(a.width, a.bare(), b.String())
	}
	v := tea.NewView(content)
	v.AltScreen = true
	v.WindowTitle = fmt.Sprintf("SwarmRail · %d torrents", len(a.entries))
	return v
}

// removePrompt names the torrent, cut to leave room for the choices.
func (a App) removePrompt() string {
	const choices = "? k keep the data · d delete the data · esc cancel"
	name := "it"
	for _, e := range a.entries {
		if e.ID == a.confirm {
			name = torrent.Printable(e.Name)
		}
	}
	return a.fit("Remove ", name, choices)
}

// fit is a line with name cut so that the rest of it fits.
func (a App) fit(before, name, after string) string {
	room := a.table.Width() - lipgloss.Width(before+after)
	return before + lipgloss.NewStyle().Inline(true).MaxWidth(max(8, room)).Render(name) + after
}

// totals is the top line: torrent counts, slot use, speeds and limits.
func (a App) totals() string {
	var downloading, seeding, queued int
	var downRate, upRate float64
	for _, e := range a.entries {
		switch {
		case e.State == client.StateQueued:
			queued++
		case e.Force: // runs without a slot
		case e.State == client.StateDownloading || e.State == client.StateFetching || e.State == client.StateChecking:
			downloading++
		case e.State == client.StateSeeding:
			seeding++
		}
	}
	for _, r := range a.rates {
		downRate, upRate = downRate+r.downRate, upRate+r.upRate
	}
	slots := func(n, max int) string {
		if max == 0 {
			return fmt.Sprint(n)
		}
		return fmt.Sprintf("%d/%d", n, max)
	}
	st := a.s.Settings()
	down, up := a.s.GlobalLimits()
	return fmt.Sprintf("%d torrents · downloading %s · seeding %s · queued %d · ↓ %s ↑ %s · limits ↓ %s ↑ %s",
		len(a.entries), slots(downloading, st.MaxDownloads), slots(seeding, st.MaxSeeds), queued,
		formatSpeed(downRate), formatSpeed(upRate), limitText(down), limitText(up))
}

// torrentSource is the detail view's Source: one torrent of the session,
// with its own speed limits.
type torrentSource struct {
	s    Session
	id   client.ID
	e    client.Entry  // as the list last read it
	last *client.Stats // shown once the torrent is gone or not open

	changed bool // e has speed limits still to send
	sending bool // a send is under way
}

// Stats are the torrent's, with the state the session gives it: a paused
// or queued torrent's run has ended, which alone would read as done.
func (t *torrentSource) Stats() *client.Stats {
	if st, ok := t.s.Torrent(t.id); ok && st != nil {
		cp := *st // snapshots are shared: never modify one
		cp.State = t.e.State
		if t.e.Err != nil {
			cp.Err = t.e.Err
		}
		t.last = &cp
	} else if t.last != nil { // never opened, or gone
		cp := *t.last
		cp.State, cp.Err = t.e.State, t.e.Err
		t.last = &cp
	}
	return t.last
}

func (t *torrentSource) Reannounce() (time.Duration, bool) { return t.s.Reannounce(t.id) }

func (t *torrentSource) Limits() (down, up int64) { return t.e.MaxDown, t.e.MaxUp }

// SetLimits leaves them for App to send.
func (t *torrentSource) SetLimits(down, up int64) {
	t.e.MaxDown, t.e.MaxUp, t.changed = down, up, true
}

// send gives the session changed limits, off the UI goroutine: the call
// waits for a check of data on disk, as every session control does. One at
// a time, so the last change wins.
func (t *torrentSource) send() tea.Cmd {
	if !t.changed || t.sending {
		return nil
	}
	t.changed, t.sending = false, true
	down, up := t.Limits()
	return func() tea.Msg { return limitsMsg{t, t.s.SetLimits(t.id, down, up)} }
}

// Run shows the torrent list until the user quits or a signal ends it;
// cancel is called either way, and any Add under way is stopped.
func Run(s Session, defaults client.TorrentConfig, cancel context.CancelFunc, opts ...tea.ProgramOption) error {
	a := NewApp(s, defaults, cancel)
	defer cancel()
	defer a.stop()
	_, err := tea.NewProgram(a, opts...).Run()
	return err
}

// frame draws content in the app's box, or bare on small terminals.
func frame(width int, bare bool, content string) string {
	if bare {
		return lipgloss.NewStyle().MaxWidth(max(1, width)).Padding(0, 1).Render(content)
	}
	return lipgloss.NewStyle().Border(lipgloss.RoundedBorder()).BorderForeground(indigo).Padding(0, 1).Width(max(1, width-4)).Render(content)
}
