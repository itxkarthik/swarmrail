package tracker

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"
)

// fakeTrackers answers Send from a script and records every call.
type fakeTrackers struct {
	mu    sync.Mutex
	reply map[string]AnnounceResponse
	fail  map[string]bool
	block map[string]bool // Send waits for ctx to end
	calls []call
}

type call struct {
	url string
	req AnnounceRequest
}

func (f *fakeTrackers) send(ctx context.Context, url string, r AnnounceRequest) (AnnounceResponse, error) {
	f.mu.Lock()
	f.calls = append(f.calls, call{url, r})
	resp, fail, block := f.reply[url], f.fail[url], f.block[url]
	f.mu.Unlock()
	if block {
		<-ctx.Done()
		return AnnounceResponse{}, ctx.Err()
	}
	if fail {
		return AnnounceResponse{}, errors.New("down")
	}
	return resp, nil
}

// take returns the URLs called since the last take, in call order.
func (f *fakeTrackers) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var urls []string
	for _, c := range f.calls {
		urls = append(urls, c.url)
	}
	f.calls = nil
	slices.Sort(urls)
	return urls
}

func (f *fakeTrackers) takeCalls() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.calls
	f.calls = nil
	return c
}

type testClock struct{ t time.Time }

func (c *testClock) now() time.Time          { return c.t }
func (c *testClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestAnnouncer(tiers [][]string, private bool, f *fakeTrackers) (*Announcer, *testClock) {
	clk := &testClock{t: time.Unix(1_000_000, 0)}
	a := NewAnnouncer(AnnouncerConfig{
		Tiers:   tiers,
		Private: private,
		Rand:    rand.New(rand.NewPCG(1, 2)),
		Now:     clk.now,
		Send:    f.send,
		Request: func(ev AnnounceEvent) AnnounceRequest { return AnnounceRequest{Event: ev} },
	})
	return a, clk
}

func TestAnnouncerHonoursMinInterval(t *testing.T) {
	f := &fakeTrackers{reply: map[string]AnnounceResponse{
		"a": {Interval: 10 * time.Minute, MinInterval: 20 * time.Minute},
		"b": {}, // neither given: DefaultAnnounceInterval
	}}
	a, clk := newTestAnnouncer([][]string{{"a"}, {"b"}}, false, f)
	a.step(context.Background())
	f.take()
	clk.advance(19 * time.Minute)
	a.step(context.Background())
	if got := f.take(); len(got) != 0 {
		t.Fatalf("announced %v before min interval", got)
	}
	clk.advance(time.Minute)
	a.step(context.Background())
	if got := f.take(); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("at min interval announced %v, want [a]", got)
	}
	clk.advance(10 * time.Minute) // 30 min since b's first announce
	a.step(context.Background())
	if got := f.take(); !slices.Equal(got, []string{"b"}) {
		t.Fatalf("at 30 min announced %v, want [b]", got)
	}
}

// #20: each tracker keeps its own schedule; "started" goes once per tracker.
func TestAnnouncerPerTrackerSchedules(t *testing.T) {
	f := &fakeTrackers{reply: map[string]AnnounceResponse{
		"a": {Interval: 10 * time.Minute}, "b": {Interval: 40 * time.Minute},
	}}
	a, clk := newTestAnnouncer([][]string{{"a", "b"}}, false, f)
	a.step(context.Background())
	for _, c := range f.takeCalls() {
		if c.req.Event != EventStarted {
			t.Fatalf("first announce to %s has event %d, want started", c.url, c.req.Event)
		}
	}
	var aCount int
	for range 4 {
		clk.advance(10 * time.Minute)
		a.step(context.Background())
		for _, c := range f.takeCalls() {
			if c.req.Event != EventNone {
				t.Fatalf("repeat announce to %s has event %d", c.url, c.req.Event)
			}
			if c.url == "a" {
				aCount++
			} else if clk.t.Sub(time.Unix(1_000_000, 0)) != 40*time.Minute {
				t.Fatalf("b announced at %v", clk.t)
			}
		}
	}
	if aCount != 4 {
		t.Fatalf("a announced %d times in 40 min, want 4", aCount)
	}
}

// BEP 12: when every tracker in tier 1 fails, tier 2 is tried in the same
// round; the next round starts again at tier 1.
func TestAnnouncerFallsThroughTiers(t *testing.T) {
	f := &fakeTrackers{fail: map[string]bool{"a": true}, reply: map[string]AnnounceResponse{"b": {Interval: 10 * time.Minute}}}
	a, clk := newTestAnnouncer([][]string{{"a"}, {"b"}}, true, f)
	a.step(context.Background())
	if got := f.take(); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("round 1 announced %v, want [a b]", got)
	}
	clk.advance(10 * time.Minute)
	a.step(context.Background())
	if got := f.takeCalls(); len(got) == 0 || got[0].url != "a" {
		t.Fatalf("round 2 started with %v, want a", got)
	}
}

func TestAnnouncerPrivateWalksTiersInOrder(t *testing.T) {
	f := &fakeTrackers{reply: map[string]AnnounceResponse{"a": {}, "b": {}}}
	a, _ := newTestAnnouncer([][]string{{"a"}, {"b"}}, true, f)
	a.step(context.Background())
	if got := f.take(); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("announced %v, want only tier 1", got)
	}
}

// BEP 12: a tracker that answers moves to the front of its tier.
func TestAnnouncerPromotesWorkingTracker(t *testing.T) {
	f := &fakeTrackers{reply: map[string]AnnounceResponse{"a": {Interval: time.Minute}, "b": {Interval: time.Minute}}}
	a, clk := newTestAnnouncer([][]string{{"a", "b"}}, true, f)
	a.step(context.Background())
	first := f.takeCalls()[0].url
	other := map[string]string{"a": "b", "b": "a"}[first]
	f.mu.Lock()
	f.fail = map[string]bool{first: true}
	f.mu.Unlock()
	clk.advance(time.Minute)
	a.step(context.Background())
	f.take()
	f.mu.Lock()
	f.fail = nil
	f.mu.Unlock()
	clk.advance(time.Minute)
	a.step(context.Background())
	if got := f.takeCalls(); len(got) != 1 || got[0].url != other {
		t.Fatalf("after %s answered, round tried %v, want only %s", other, got, other)
	}
}

// A manual reannounce reaches only trackers whose min interval has passed.
func TestAnnouncerManualCooldownPerTracker(t *testing.T) {
	f := &fakeTrackers{reply: map[string]AnnounceResponse{"a": {MinInterval: 2 * time.Minute}, "b": {}}}
	a, clk := newTestAnnouncer([][]string{{"a", "b"}}, false, f)
	a.step(context.Background())
	f.take()
	clk.advance(30 * time.Second)
	if wait, ok := a.Reannounce(); ok || wait != 30*time.Second {
		t.Fatalf("Reannounce at 30s = %v, %v; want 30s, false", wait, ok)
	}
	clk.advance(60 * time.Second)
	if _, ok := a.Reannounce(); !ok {
		t.Fatal("Reannounce refused after b's 1 min floor")
	}
	a.step(context.Background())
	if got := f.take(); !slices.Equal(got, []string{"b"}) {
		t.Fatalf("manual reannounce reached %v, want [b]", got)
	}
}

func TestAnnouncerEchoesTrackerID(t *testing.T) {
	f := &fakeTrackers{reply: map[string]AnnounceResponse{"a": {TrackerID: "id-a", Interval: time.Minute}, "b": {Interval: time.Minute}}}
	a, clk := newTestAnnouncer([][]string{{"a", "b"}}, false, f)
	a.step(context.Background())
	f.take()
	clk.advance(time.Minute)
	a.step(context.Background())
	for _, c := range f.takeCalls() {
		if want := map[string]string{"a": "id-a"}[c.url]; c.req.TrackerID != want {
			t.Fatalf("%s got tracker id %q, want %q", c.url, c.req.TrackerID, want)
		}
	}
}

// "stopped" goes to every tracker that answered, at once: one that hangs
// does not hold up the rest.
func TestAnnouncerEventGoesToTrackersThatAnswered(t *testing.T) {
	f := &fakeTrackers{fail: map[string]bool{"b": true}, reply: map[string]AnnounceResponse{"a": {}, "c": {}}}
	a, _ := newTestAnnouncer([][]string{{"a", "b", "c"}}, false, f)
	a.step(context.Background())
	f.take()
	f.mu.Lock()
	f.block = map[string]bool{"c": true}
	f.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	a.Event(ctx, EventStopped)
	got := f.takeCalls()
	var urls []string
	for _, c := range got {
		urls = append(urls, c.url)
		if c.req.Event != EventStopped {
			t.Fatalf("%s got event %d", c.url, c.req.Event)
		}
	}
	slices.Sort(urls)
	if !slices.Equal(urls, []string{"a", "c"}) {
		t.Fatalf("stopped sent to %v, want [a c]", urls)
	}
}

func TestHTTPFailureReasonIsTrackerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("d14:failure reason4:nopee"))
	}))
	defer srv.Close()
	_, err := announceOne(context.Background(), srv.URL, AnnounceRequest{})
	var te *TrackerError
	if !errors.As(err, &te) || te.Reason != `"nope"` {
		t.Fatalf("err = %v, want *TrackerError with reason \"nope\"", err)
	}
}
