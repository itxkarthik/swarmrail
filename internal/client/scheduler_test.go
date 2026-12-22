package client

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestSchedule(t *testing.T) {
	now := time.Now()
	run, slot, none := schedOut{Run: true}, schedOut{Run: true, Slot: true}, schedOut{}
	held := func(in schedIn) schedIn { in.Slot, in.Running, in.SlotSince = true, true, now; return in }
	done := schedIn{Complete: true}
	for _, c := range []struct {
		name       string
		maxD, maxS int
		queue      []schedIn
		want       []schedOut
	}{
		{"incomplete added, slot free", 1, 1, []schedIn{{}}, []schedOut{slot}},
		{"download slots full: queued", 1, 1, []schedIn{held(schedIn{}), {}}, []schedOut{slot, none}},
		{"completed, queued: seed slots full", 1, 1, []schedIn{held(done), {Complete: true, Running: true}}, []schedOut{slot, none}},
		{"download completes into a free seed slot", 1, 2, []schedIn{held(done), {Complete: true, Running: true}}, []schedOut{slot, slot}},
		{"finished uses no slot", 1, 1, []schedIn{{Complete: true, Finished: true}, done}, []schedOut{none, slot}},
		{"paused releases its slot to the next", 1, 1, []schedIn{held(schedIn{Paused: true}), {}}, []schedOut{none, slot}},
		{"error releases its slot", 1, 1, []schedIn{held(schedIn{Errored: true}), {}}, []schedOut{none, slot}},
		{"force runs with no slot", 1, 1, []schedIn{{Force: true}, {}, {}}, []schedOut{run, slot, none}},
		{"force gives its slot up", 1, 1, []schedIn{held(schedIn{Force: true}), {}}, []schedOut{run, slot}},
		{"paused force does not run", 1, 1, []schedIn{{Force: true, Paused: true}}, []schedOut{none}},
		{"FIFO", 2, 1, []schedIn{{}, {}, {}}, []schedOut{slot, slot, none}},
		{"holders are not reordered", 1, 1, []schedIn{{}, held(schedIn{})}, []schedOut{none, slot}},
		{"0 is unlimited", 0, 0, []schedIn{{}, {}, done, done}, []schedOut{slot, slot, slot, slot}},
		{"pools are separate", 1, 1, []schedIn{{}, done, {}, done}, []schedOut{slot, slot, none, none}},
		{"fewer slots: later holders lose theirs", 1, 1, []schedIn{held(schedIn{}), held(schedIn{})}, []schedOut{slot, none}},
	} {
		got := schedule(c.queue, c.maxD, c.maxS, now)
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

// The user's sequence: two seed slots, seeds A, B and C.
func TestScheduleIdleSeeds(t *testing.T) {
	now := time.Now()
	seed := func(slot bool, since time.Duration, window uint64) schedIn {
		return schedIn{Complete: true, Running: slot, Slot: slot, SlotSince: now.Add(-since), UploadedWindow: window}
	}
	// A and B upload nothing for 5 minutes: both idle, C gets a slot.
	got := schedule([]schedIn{seed(true, idleWindow, 0), seed(true, idleWindow, 0), seed(false, 0, 0)}, 1, 2, now)
	want := []schedOut{{Run: true, Idle: true}, {Run: true, Idle: true}, {Run: true, Slot: true}}
	if !slices.Equal(got, want) {
		t.Fatalf("after 5 idle minutes: %v, want %v", got, want)
	}
	// A serves a burst: it keeps running, and C keeps its slot.
	a := schedIn{Complete: true, Running: true, Idle: true, UploadedWindow: 1 << 30}
	b := schedIn{Complete: true, Running: true, Idle: true}
	c := seed(true, 0, 0)
	got = schedule([]schedIn{a, b, c}, 1, 2, now)
	if !got[2].Slot || !got[0].Run || !got[1].Run {
		t.Fatalf("after A's burst: %v; want all running, C keeping its slot", got)
	}
	// An idle seed never takes a slot from a holder.
	got = schedule([]schedIn{a, c}, 1, 1, now)
	if want := []schedOut{{Run: true, Idle: true}, {Run: true, Slot: true}}; !slices.Equal(got, want) {
		t.Fatalf("idle seed against a full pool: %v, want %v", got, want)
	}
	// A seed uploading 10 KiB/s is never made idle.
	for _, since := range []time.Duration{idleWindow, 10 * idleWindow} {
		got = schedule([]schedIn{seed(true, since, 10<<10*300)}, 1, 1, now)
		if want := []schedOut{{Run: true, Slot: true}}; !slices.Equal(got, want) {
			t.Fatalf("busy seed after %v: %v, want %v", since, got, want)
		}
	}
}

func (o schedOut) String() string {
	return fmt.Sprintf("{run %v slot %v idle %v}", o.Run, o.Slot, o.Idle)
}

// Quiet seeds take turns, and each one's turn comes: a seed waiting to run
// goes before idle ones, which run already.
func TestScheduleEverySeedRuns(t *testing.T) {
	now := time.Now()
	in := make([]schedIn, 3)
	for i := range in {
		in[i].Complete = true
	}
	ran := map[int]bool{}
	for range 30 {
		for i, o := range schedule(in, 0, 1, now) {
			ran[i] = ran[i] || o.Run
			if o.Slot && !in[i].Slot {
				in[i].SlotSince = now
			}
			in[i].Slot, in[i].Running, in[i].Idle = o.Slot, o.Run, o.Idle
		}
		now = now.Add(time.Minute)
	}
	if len(ran) != 3 || !ran[0] || !ran[1] || !ran[2] {
		t.Fatalf("in 30 minutes only these ran: %v", ran)
	}
}
