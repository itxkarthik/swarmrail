package tracker

import (
	"context"
	"math/rand/v2"
	"net/netip"
	"sync"
	"time"
)

const (
	// minReannounce floors every schedule, so a tracker that asks for
	// interval 0 is not hammered.
	minReannounce = time.Minute
	// maxBackoff caps the wait after repeated failures.
	maxBackoff = 30 * time.Minute
	// maxSleep bounds how long Run sleeps, so a swarm that runs out of peers
	// (Starved) is noticed within a minute.
	maxSleep = time.Minute
)

// TrackerError is a tracker's own refusal: an HTTP "failure reason" or a UDP
// error action. Reason is quoted and safe to print.
type TrackerError struct{ Reason string }

func (e *TrackerError) Error() string { return "tracker failure: " + e.Reason }

// AnnouncerConfig sets up an Announcer.
type AnnouncerConfig struct {
	Tiers [][]string
	// Private torrents (BEP 27) follow BEP 12 strictly: one tracker at a
	// time, tiers in order. Public ones announce to every tracker, each on
	// its own schedule.
	Private bool
	Rand    *rand.Rand       // shuffles each tier once (BEP 12); nil = random
	Now     func() time.Time // nil = time.Now
	// Send performs one announce; nil = the real HTTP/UDP client.
	Send func(ctx context.Context, url string, r AnnounceRequest) (AnnounceResponse, error)
	// Request returns the current stats for an announce; TrackerID is
	// filled in per tracker.
	Request func(AnnounceEvent) AnnounceRequest
	// Peers receives each reply's peers. It may be called concurrently.
	Peers func([]netip.AddrPort)
	// Starved reports that we have no sources; trackers that answer are
	// then asked again as soon as their min interval allows.
	Starved func() bool
}

// TrackerStatus is one tracker's state, for display.
type TrackerStatus struct {
	URL                   string
	Tier                  int
	NextAt                time.Time
	Interval, MinInterval time.Duration
	Peers                 int
	Counts                Counts
	Err                   error
}

// Announcer keeps every tracker of one torrent on its schedule (BEP 3,
// BEP 12), honouring interval, min interval and tracker id per tracker.
type Announcer struct {
	cfg   AnnouncerConfig
	wake  chan struct{}
	mu    sync.Mutex
	units []*unit // public: one per tracker; private: one holding every tier
	// completed: the download finished; trackers that have not had
	// "completed" get it on their next announce.
	completed bool
}

// unit is one schedule. Announcing it walks its tiers and stops at the first
// tracker that answers, which moves to the front of its tier.
type unit struct {
	tiers       [][]*trackerState
	lastAt      time.Time // zero: never announced, so due now
	wait        time.Duration
	minInterval time.Duration
	failures    int
	answered    bool // the last announce succeeded
	force       bool // manual reannounce pending
	inFlight    bool // being announced now; lastAt is not updated yet
}

type trackerState struct {
	url, id     string
	tier        int
	started     bool // has accepted "started"
	answered    bool // ever answered: gets completed/stopped
	completed   bool // has accepted "completed"
	leeching    bool // accepted "started" with left > 0: owed "completed" (BEP 3)
	interval    time.Duration
	minInterval time.Duration
	peers       int
	counts      Counts
	err         error
}

// NewAnnouncer returns an Announcer; call Run to start it.
func NewAnnouncer(cfg AnnouncerConfig) *Announcer {
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Send == nil {
		cfg.Send = announceOne
	}
	if cfg.Peers == nil {
		cfg.Peers = func([]netip.AddrPort) {}
	}
	if cfg.Starved == nil {
		cfg.Starved = func() bool { return false }
	}
	a := &Announcer{cfg: cfg, wake: make(chan struct{}, 1)}
	var all [][]*trackerState
	for i, tier := range cfg.Tiers {
		ts := make([]*trackerState, len(tier))
		for j, url := range tier {
			ts[j] = &trackerState{url: url, tier: i}
		}
		cfg.Rand.Shuffle(len(ts), func(x, y int) { ts[x], ts[y] = ts[y], ts[x] })
		all = append(all, ts)
		if !cfg.Private {
			for _, t := range ts {
				a.units = append(a.units, &unit{tiers: [][]*trackerState{{t}}})
			}
		}
	}
	if cfg.Private && len(all) > 0 {
		a.units = []*unit{{tiers: all}}
	}
	return a
}

// Run announces "started" to every tracker, then keeps each on its schedule
// until ctx ends.
func (a *Announcer) Run(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		next := a.step(ctx)
		timer.Reset(min(max(next.Sub(a.cfg.Now()), 0), maxSleep))
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-a.wake:
		}
	}
}

// step announces every unit that is due now, in parallel, and returns when
// the next one falls due.
func (a *Announcer) step(ctx context.Context) time.Time {
	now := a.cfg.Now()
	a.mu.Lock()
	var due []*unit
	for _, u := range a.units {
		if !u.inFlight && (u.force || !now.Before(a.dueAt(u))) {
			u.force, u.inFlight = false, true
			due = append(due, u)
		}
	}
	a.mu.Unlock()
	var wg sync.WaitGroup
	for _, u := range due {
		wg.Go(func() { a.announce(ctx, u, now) })
	}
	wg.Wait()
	a.mu.Lock()
	defer a.mu.Unlock()
	next := now.Add(maxSleep)
	for _, u := range a.units {
		if at := a.dueAt(u); at.Before(next) {
			next = at
		}
	}
	return next
}

// dueAt is when u is next due; callers hold a.mu.
func (a *Announcer) dueAt(u *unit) time.Time {
	if u.lastAt.IsZero() {
		return u.lastAt
	}
	if u.answered && a.cfg.Starved() {
		return u.lastAt.Add(max(u.minInterval, minReannounce))
	}
	return u.lastAt.Add(u.wait)
}

// announce walks u's tiers (BEP 12) and records the outcome at now.
func (a *Announcer) announce(ctx context.Context, u *unit, now time.Time) {
	for _, tier := range u.tiers {
		for i, t := range tier {
			a.mu.Lock()
			ev, id := EventNone, t.id
			switch {
			case !t.started:
				ev = EventStarted
			case a.completed && t.leeching && !t.completed:
				ev = EventCompleted // missed when the download finished
			}
			a.mu.Unlock()
			req := a.cfg.Request(ev)
			req.TrackerID = id
			resp, err := a.send(ctx, t.url, req)
			a.mu.Lock()
			if err == nil || ctx.Err() == nil { // our own shutdown is not the tracker's error
				t.err = err
			}
			if err != nil {
				a.mu.Unlock()
				continue
			}
			t.started, t.answered = true, true
			t.completed = t.completed || ev == EventCompleted
			if ev == EventStarted {
				t.leeching = req.Left > 0
			}
			t.interval, t.minInterval, t.peers = resp.Interval, resp.MinInterval, len(resp.Peers)
			if resp.Counts.Known {
				t.counts = resp.Counts // else keep the last known
			}
			if resp.TrackerID != "" {
				t.id = resp.TrackerID
			}
			copy(tier[1:i+1], tier[:i]) // promote to the front of its tier
			tier[0] = t
			interval := resp.Interval
			if interval <= 0 {
				interval = DefaultAnnounceInterval
			}
			u.lastAt, u.answered, u.failures, u.inFlight = now, true, 0, false
			u.wait = max(interval, resp.MinInterval, minReannounce)
			u.minInterval = resp.MinInterval
			a.mu.Unlock()
			a.cfg.Peers(resp.Peers)
			return
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	u.failures++
	u.lastAt, u.answered, u.inFlight = now, false, false
	u.wait = maxBackoff
	if shift := u.failures - 1; shift < 5 { // 1 min << 5 is past the cap
		u.wait = min(minReannounce<<shift, maxBackoff)
	}
	u.wait = min(max(u.wait, u.minInterval), maxBackoff) // the tracker's floor, capped
}

func (a *Announcer) send(ctx context.Context, url string, req AnnounceRequest) (AnnounceResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, defaultAnnounceTimeout)
	defer cancel()
	return a.cfg.Send(ctx, url, req)
}

// Reannounce asks for an announce now to every tracker whose min interval
// (at least one minute) has passed since its last announce. If none has,
// it returns how long until the first one will; 0 when there are none.
func (a *Announcer) Reannounce() (retryAfter time.Duration, ok bool) {
	now := a.cfg.Now()
	a.mu.Lock()
	for _, u := range a.units {
		wait := u.lastAt.Add(max(u.minInterval, minReannounce)).Sub(now)
		if u.inFlight { // lastAt becomes now when it returns
			wait = max(u.minInterval, minReannounce)
		}
		if wait > 0 {
			if retryAfter == 0 || wait < retryAfter {
				retryAfter = wait
			}
			continue
		}
		u.force, ok = true, true
	}
	a.mu.Unlock()
	if !ok {
		return retryAfter, false
	}
	select {
	case a.wake <- struct{}{}:
	default:
	}
	return 0, true
}

// Event sends ev (completed or stopped) to every tracker that has answered,
// all at once, and returns when they have replied or ctx ends. A tracker
// that has not answered yet, or misses "completed" here, gets "completed"
// on its next regular announce.
func (a *Announcer) Event(ctx context.Context, ev AnnounceEvent) {
	var targets []*trackerState
	ids := map[*trackerState]string{}
	a.mu.Lock()
	if ev == EventCompleted {
		a.completed = true
	}
	for _, u := range a.units {
		for _, tier := range u.tiers {
			for _, t := range tier {
				if t.answered && (ev != EventCompleted || t.leeching && !t.completed) {
					targets = append(targets, t)
					ids[t] = t.id
					if ev == EventCompleted {
						t.completed = true // now, so a concurrent announce skips it
					}
				}
			}
		}
	}
	a.mu.Unlock()
	req := a.cfg.Request(ev)
	var wg sync.WaitGroup
	for _, t := range targets {
		r := req
		r.TrackerID = ids[t]
		wg.Go(func() {
			if _, err := a.cfg.Send(ctx, t.url, r); err != nil && ev == EventCompleted {
				a.mu.Lock()
				t.completed = false // the next regular announce sends it
				a.mu.Unlock()
			}
		})
	}
	wg.Wait()
}

// Snapshot returns every tracker's state, in tier order.
func (a *Announcer) Snapshot() []TrackerStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []TrackerStatus
	for _, u := range a.units {
		next := a.dueAt(u)
		for _, tier := range u.tiers {
			for _, t := range tier {
				out = append(out, TrackerStatus{URL: t.url, Tier: t.tier, NextAt: next,
					Interval: t.interval, MinInterval: t.minInterval, Peers: t.peers, Counts: t.counts, Err: t.err})
			}
		}
	}
	return out
}
