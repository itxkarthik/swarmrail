package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/itxkarthik/swarmrail/internal/metadata"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// A seed holding a slot that uploads under idleRate over idleWindow is
// idle: it keeps serving but gives its slot to the next queued seed.
const idleWindow, idleRate = 5 * time.Minute, 1024 // bytes/s

// fetchRetry is how long a magnet nobody could serve waits, without a
// slot, before its metadata is tried again.
const fetchRetry = 10 * time.Minute

// schedIn is what schedule knows of one queue entry.
type schedIn struct {
	ID                               ID
	Complete                         bool // every piece verified
	Paused, Finished, Errored, Force bool
	Running                          bool      // its running half (or metadata fetch) is up
	Slot                             bool      // it holds a slot of its pool now
	SlotSince                        time.Time // when it took that slot
	Idle                             bool      // made idle earlier, and still running
	UploadedWindow                   uint64    // payload bytes uploaded in the last idleWindow
}

// schedOut is what an entry should do: run, hold a slot of its pool, and
// show as an idle seed.
type schedOut struct{ Run, Slot, Idle bool }

// schedule decides, for queue in queue order, what each entry does. An
// incomplete entry (fetching metadata included) uses the download pool, a
// complete one the seed pool; 0 slots is unlimited. Holders keep their
// slot; free slots go to the first eligible entries in queue order, idle
// seeds last, and nothing reorders the queue.
func schedule(queue []schedIn, maxDownloads, maxSeeds int, now time.Time) []schedOut {
	out := make([]schedOut, len(queue))
	maxSlots := [2]int{maxDownloads, maxSeeds}
	var used [2]int
	free := func(pool int) bool { return maxSlots[pool] == 0 || used[pool] < maxSlots[pool] }
	pool := func(q schedIn) int {
		if q.Complete {
			return 1
		}
		return 0
	}
	eligible := func(q schedIn) bool { return !q.Paused && !q.Finished && !q.Errored }
	justIdle := make([]bool, len(queue))
	for i, q := range queue {
		switch {
		case !eligible(q):
		case q.Force:
			out[i].Run = true // and gives up any slot: force uses none
		case q.Slot && q.Complete && now.Sub(q.SlotSince) >= idleWindow && q.UploadedWindow < idleRate*uint64(idleWindow/time.Second):
			out[i], justIdle[i] = schedOut{Run: true, Idle: true}, true
		case q.Slot && free(pool(q)):
			out[i] = schedOut{Run: true, Slot: true}
			used[pool(q)]++
		}
	}
	// Idle seeds run already: they get what those waiting to run leave.
	for _, idle := range []bool{false, true} {
		for i, q := range queue {
			if !eligible(q) || q.Force || out[i].Slot || justIdle[i] || idle != (q.Idle && q.Running && q.Complete) {
				continue
			}
			if free(pool(q)) {
				out[i] = schedOut{Run: true, Slot: true}
				used[pool(q)]++
			} else if idle {
				out[i] = schedOut{Run: true, Idle: true} // keeps serving until a slot frees
			}
		}
	}
	return out
}

// upSample is a torrent's uploaded total at one time.
type upSample struct {
	at time.Time
	up uint64
}

// fetch is a magnet's metadata fetch under way.
type fetch struct {
	cancel context.CancelFunc
	done   chan struct{} // closed once tf and err are set
	tf     *torrent.TorrentFile
	err    error
}

// stop cancels f and waits for it.
func (f *fetch) stop() {
	f.cancel()
	<-f.done
}

// loop schedules every second, when woken, and saves seed progress every
// saveEvery, until ctx ends.
func (s *Session) loop(ctx context.Context) {
	defer close(s.loopDone)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	lastSave := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-s.wake:
		}
		s.ctl.Lock()
		s.pass()
		if time.Since(lastSave) >= saveEvery {
			lastSave = time.Now()
			for _, it := range s.snapshot() {
				s.keepProgress(it)
			}
			if err := s.save(); err != nil {
				s.log.Warn("could not save the session", "err", err)
			}
		}
		s.ctl.Unlock()
	}
}

// saveEvery is how often running torrents' seed progress is saved.
const saveEvery = 30 * time.Second

func (s *Session) kick() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Session) snapshot() []*item {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.items)
}

// set changes item fields: callers hold ctl, and set takes mu for readers.
func (s *Session) set(f func()) {
	s.mu.Lock()
	f()
	s.mu.Unlock()
}

// reschedule runs one scheduling pass now.
func (s *Session) reschedule() {
	s.ctl.Lock()
	defer s.ctl.Unlock()
	s.pass()
}

// pass takes in what changed (fetches done, runs ended on their own),
// asks schedule what each torrent should do, and does it. Callers hold
// ctl.
func (s *Session) pass() {
	now := s.hooks.now()
	items := s.snapshot()
	changed, started := false, false
	for _, it := range items {
		changed = s.settle(it) || changed
	}
	in := make([]schedIn, len(items))
	for i, it := range items {
		if !it.retryAt.IsZero() && !now.Before(it.retryAt) {
			s.set(func() { it.err, it.retryAt = nil, time.Time{} })
		}
		complete := it.t != nil && it.t.done()
		in[i] = schedIn{ID: it.id, Complete: complete, Paused: it.e.Paused, Finished: it.e.Finished,
			Errored: it.err != nil || it.tf != nil && it.t == nil || it.tf == nil && it.link == nil,
			Force:   it.e.Force || it.now, Running: it.running || it.fetch != nil,
			Slot: it.slot && it.slotSeed == complete, SlotSince: it.slotSince, Idle: it.idle,
			UploadedWindow: s.sample(it, now)}
	}
	for i, o := range schedule(in, s.cfg.MaxDownloads, s.cfg.MaxSeeds, now) {
		it := items[i]
		switch {
		case it.tf == nil && o.Run && it.fetch == nil:
			s.startFetch(it)
		case it.tf == nil && !o.Run:
			s.stopFetch(it)
		case it.t == nil:
		case o.Run && !it.running:
			it.t.Start(s.ctx)
			started = true
			s.set(func() { it.running, it.samples = true, nil })
		case !o.Run && it.running:
			it.t.Stop()
			s.takeRun(it)
			changed = true
		}
		s.set(func() {
			if o.Slot && !in[i].Slot {
				it.slotSince = now
			}
			it.slot, it.slotSeed, it.idle = o.Slot, in[i].Complete, o.Idle
		})
	}
	if started {
		select {
		case s.lsdWake <- struct{}{}:
		default:
		}
	}
	if changed {
		if err := s.save(); err != nil {
			s.log.Warn("could not save the session", "err", err)
		}
	}
}

// settle takes in a finished fetch and a run that ended on its own: a
// seed limit or NoSeed finishes the torrent, an error stops it. It
// reports whether the entry changed.
func (s *Session) settle(it *item) bool {
	if f := it.fetch; f != nil {
		select {
		case <-f.done:
			s.set(func() { it.fetch = nil })
			return s.opened(it, f)
		default:
		}
	}
	if !it.running || s.ctx.Err() != nil { // a run cut by the session ending is not finished
		return false
	}
	return s.takeRun(it)
}

// takeRun takes in how it's run ended, if it has: finished, by an error,
// or stopped by us. A complete NoSeed torrent is finished even if stopped
// before it could end on its own, but not before its files are checked.
func (s *Session) takeRun(it *item) bool {
	over, finished, err := it.t.ended()
	if !over {
		return false
	}
	s.set(func() {
		it.running, it.slot, it.samples = false, false, nil
		if err != nil {
			it.err = err
		} else if finished || it.e.NoSeed && it.t.done() && !it.t.checking.Load() {
			it.e.Finished = true
		}
	})
	s.keepProgress(it)
	return true
}

// keepProgress copies it's seed progress into its entry.
func (s *Session) keepProgress(it *item) {
	if it.t == nil {
		return
	}
	st := it.t.Stats()
	s.set(func() { it.e.Uploaded, it.e.Seeded = st.Uploaded, st.Seeded })
}

// sample records it's uploaded total and returns what it uploaded over
// the last idleWindow, or over as much of it as it has run.
func (s *Session) sample(it *item, now time.Time) uint64 {
	if !it.running {
		return 0
	}
	var window uint64
	s.set(func() {
		it.samples = append(it.samples, upSample{now, it.t.m.UploadedBytes()})
		for len(it.samples) > 1 && !it.samples[1].at.After(now.Add(-idleWindow)) {
			it.samples = it.samples[1:]
		}
		window = it.samples[len(it.samples)-1].up - it.samples[0].up
	})
	return window
}

// startFetch fetches it's metadata in the background; the next pass opens
// the torrent.
func (s *Session) startFetch(it *item) {
	ctx, cancel := context.WithCancel(s.ctx)
	f := &fetch{cancel: cancel, done: make(chan struct{})}
	link, cfg := *it.link, it.config()
	s.set(func() { it.fetch, it.retryAt = f, time.Time{} })
	go func() {
		defer s.kick()
		defer close(f.done)
		f.tf, f.err = s.hooks.fetch(ctx, link, cfg)
	}()
}

// stopFetch cancels it's fetch and waits for it; metadata that arrived
// meanwhile is kept.
func (s *Session) stopFetch(it *item) {
	f := it.fetch
	if f == nil {
		return
	}
	f.stop()
	s.set(func() { it.fetch = nil })
	if s.opened(it, f) {
		if err := s.save(); err != nil {
			s.log.Warn("could not save the session", "err", err)
		}
	}
}

// opened takes in f's result: the torrent opened in place of the magnet,
// or the error that stops it. A cancelled fetch changes nothing.
func (s *Session) opened(it *item, f *fetch) bool {
	if f.err != nil {
		if errors.Is(f.err, context.Canceled) {
			return false
		}
		s.set(func() {
			it.err = f.err
			if errors.Is(f.err, metadata.ErrNoPeer) {
				it.err = fmt.Errorf("%w; trying again in %v", f.err, fetchRetry)
				it.retryAt = s.hooks.now().Add(fetchRetry)
			}
		})
		return false
	}
	var t *Torrent
	var err error
	if s.cfg.StateDir != "" {
		err = saveMetainfo(s.cfg.StateDir, f.tf)
	}
	if err == nil {
		t, err = s.open(it, f.tf, openOptions{})
	}
	s.set(func() {
		it.tf, it.t, it.err, it.name = f.tf, t, err, torrent.Printable(f.tf.Name)
	})
	return true
}

// control changes torrent id with f, then schedules and saves.
func (s *Session) control(id ID, f func(it *item) error) error {
	if err := s.begin(); err != nil {
		return err
	}
	defer s.ctl.Unlock()
	s.mu.Lock()
	it := s.find(id)
	s.mu.Unlock()
	if it == nil {
		return fmt.Errorf("torrent %s is not in the session", id)
	}
	if err := f(it); err != nil {
		return err
	}
	s.pass()
	return s.save()
}

// Pause stops torrent id, or its metadata fetch, and frees its slot for
// the next in the queue before it returns.
func (s *Session) Pause(id ID) error {
	return s.control(id, func(it *item) error {
		s.set(func() { it.e.Paused = true })
		return nil
	})
}

// Resume lets torrent id run again in its queue position, clearing a
// finished or error state too. A torrent that failed to open is opened
// again, downloading files that are missing; one that reached its seed
// limit seeds on without a limit, as it would only finish again, unless
// its files are missing: that is reported first.
func (s *Session) Resume(id ID) error {
	return s.control(id, func(it *item) error {
		if it.e.Finished && !it.e.Paused && it.err == nil && it.t != nil {
			if err := it.t.missing(false); err != nil {
				s.set(func() { it.err = err })
				return nil
			}
			s.set(func() { it.e.SeedRatio, it.e.SeedTime, it.e.NoSeed = 0, 0, false })
			it.t.setSeedLimits(0, 0, false)
		}
		var t *Torrent
		var err error
		reopen := it.tf != nil && (it.t == nil || errors.Is(it.err, errMissing))
		if reopen {
			if it.t != nil {
				it.t.Close()
			}
			if s.cfg.StateDir != "" {
				err = saveMetainfo(s.cfg.StateDir, it.tf) // what stopped it may be that this failed
			}
			if err == nil {
				t, err = s.open(it, it.tf, openOptions{})
			}
		} else if it.tf == nil && it.link == nil {
			err = errMetainfoMissing
		}
		s.set(func() {
			it.e.Paused, it.e.Finished, it.err = false, false, err
			if reopen {
				it.t = t
			}
		})
		return nil
	})
}

// ForceStart runs torrent id without a slot while on, across restarts.
func (s *Session) ForceStart(id ID, on bool) error {
	return s.control(id, func(it *item) error {
		s.set(func() { it.e.Force = on })
		return nil
	})
}

// RunNow runs torrent id without a slot until the session ends.
func (s *Session) RunNow(id ID) error {
	return s.control(id, func(it *item) error {
		s.set(func() { it.now = true })
		return nil
	})
}

// SetSeedLimits replaces torrent id's seed limits. One that had finished
// seeds on under them, unless noSeed.
func (s *Session) SetSeedLimits(id ID, ratio float64, d time.Duration, noSeed bool) error {
	return s.control(id, func(it *item) error {
		s.set(func() { it.e.SeedRatio, it.e.SeedTime, it.e.NoSeed = ratio, d, noSeed })
		if it.t != nil {
			it.t.setSeedLimits(ratio, d, noSeed)
			if it.running {
				s.takeRun(it)
			}
		}
		if !noSeed {
			s.set(func() { it.e.Finished = false })
		}
		return nil
	})
}

// Move puts torrent id at position in the queue, clamped to it.
func (s *Session) Move(id ID, position int) error {
	return s.control(id, func(it *item) error {
		s.set(func() {
			s.items = slices.DeleteFunc(s.items, func(x *item) bool { return x == it })
			s.items = slices.Insert(s.items, max(0, min(position, len(s.items))), it)
		})
		return nil
	})
}

// Recheck stops torrent id, opens its files again and hashes them whole,
// keeping only the pieces that match: for data changed on disk in a way
// its size and modification time do not show. The scheduler then starts it
// as usual, unless its files cannot be opened, which stops it with that
// error. It holds every other control until done; ending the session's
// context stops it.
func (s *Session) Recheck(id ID) error {
	var openErr error
	err := s.control(id, func(it *item) error {
		if it.t == nil {
			return fmt.Errorf("%s has no data to check yet", it.name)
		}
		s.set(func() { it.checking = true })
		defer s.set(func() { it.checking = false })
		if it.running {
			it.t.Stop()
			s.takeRun(it)
		}
		if err := it.t.Close(); err != nil {
			s.log.Warn("closing the payload before a recheck", "err", err)
		}
		var t *Torrent
		t, openErr = s.open(it, it.tf, openOptions{mustExist: true, verify: true})
		s.set(func() {
			it.t, it.err = t, openErr
			if t != nil && !t.done() {
				it.e.Finished = false // pieces to download again
			}
		})
		return nil
	})
	return errors.Join(err, openErr)
}

// SetLimits sets torrent id's own speed limits, under the session's; 0 is
// unlimited.
func (s *Session) SetLimits(id ID, down, up int64) error {
	return s.control(id, func(it *item) error {
		s.set(func() { it.e.MaxDown, it.e.MaxUp = down, up })
		if it.t != nil {
			it.t.SetLimits(down, up)
		}
		return nil
	})
}
