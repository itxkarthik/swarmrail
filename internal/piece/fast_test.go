package piece

import (
	"encoding/binary"
	"slices"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
)

func TestPickerRejectedReleasesOneBlock(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(2, 1, a, b)
	got := pk.Next(a, 3)
	if len(got) != 3 {
		t.Fatalf("Next = %v, want 3 blocks", got)
	}
	if !pk.Rejected(a, got[0]) {
		t.Fatal("Rejected of an outstanding block = false")
	}
	if n := pk.outstandingCount(a); n != 2 {
		t.Fatalf("outstanding = %d, want 2", n)
	}
	if next := pk.Next(b, 1); len(next) != 1 || next[0] != got[0] {
		t.Fatalf("Next(b) = %v, want the rejected block %v", next, got[0])
	}
}

func TestPickerRejectedIgnoresUnrequested(t *testing.T) {
	const a = peerKey(1)
	pk := fullPicker(4, 1, a)
	got := pk.Next(a, 3)
	if ok, _, _ := pk.Received(a, got[0]); !ok {
		t.Fatal("block not accepted")
	}
	pk.Release(a, got[1:2])
	before, unreq := pk.outstandingCount(a), pk.unrequested
	never := pk.block(3, 1)
	for _, blk := range []Block{never, got[0], got[1]} {
		if pk.Rejected(a, blk) {
			t.Fatalf("Rejected(%v) = true for a block not outstanding", blk)
		}
	}
	if pk.outstandingCount(a) != before || pk.unrequested != unreq {
		t.Fatalf("counts changed: outstanding %d→%d, unrequested %d→%d", before, pk.outstandingCount(a), unreq, pk.unrequested)
	}
}

func TestPickerRejectedRestartsOwnedParoledPiece(t *testing.T) {
	const a = peerKey(1)
	pk := fullPicker(1, 1, a)
	pk.Parole(0)
	got := pk.Next(a, 2)
	if ok, _, _ := pk.Received(a, got[1]); !ok {
		t.Fatal("block not accepted")
	}
	if !pk.Rejected(a, got[0]) {
		t.Fatal("Rejected = false")
	}
	if pk.pieces[0] != nil || pk.outstandingCount(a) != 0 {
		t.Fatalf("paroled piece not restarted: state %+v, outstanding %d", pk.pieces[0], pk.outstandingCount(a))
	}
}

func TestPickerNextIn(t *testing.T) {
	const a = peerKey(1)
	pk := fullPicker(8, 1, a)
	got := pk.NextIn(a, 10, []int{3})
	if len(got) != 2 {
		t.Fatalf("NextIn = %v, want the two blocks of piece 3", got)
	}
	for _, b := range got {
		if b.Piece != 3 {
			t.Fatalf("NextIn returned piece %d", b.Piece)
		}
	}
	if more := pk.NextIn(a, 10, []int{3}); len(more) != 0 {
		t.Fatalf("NextIn duplicated requests: %v", more)
	}
}

func TestPickerNextInSkipsPiecesPeerLacks(t *testing.T) {
	const a = peerKey(1)
	pk := newPicker(2*kib16, 4*2*kib16, make([]bool, 4), nil)
	pk.PeerHas(a, 1)
	if got := pk.NextIn(a, 10, []int{2}); len(got) != 0 {
		t.Fatalf("NextIn = %v for a piece the peer lacks", got)
	}
}

func allowedFastMsg(i uint32) *peer.Message {
	return &peer.Message{ID: peer.MsgAllowedFast, Payload: binary.BigEndian.AppendUint32(nil, i)}
}

func TestFastChokeKeepsOutstanding(t *testing.T) {
	tf, payload := oneBlockPieces(4)
	pc, remote := newFastScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0xf0}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)
	var works []peer.PieceWork
	for range 4 {
		w, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			t.Fatalf("got %d requests, want 4", len(works))
		}
		works = append(works, w)
	}
	remote.send(&peer.Message{ID: peer.MsgChoke})
	if w, ok := remote.nextRequest(200 * time.Millisecond); ok {
		t.Fatalf("request %v after a Fast choke", w)
	}
	for _, w := range works { // BEP 6: still valid after the choke
		serveFlat(remote, w, payload)
	}
	waitDownload(t, done, store, tf, payload)
}

// A rejected block is not asked of the same peer again until its backoff
// ends, even while the peer serves other blocks: re-asking at once would
// loop Reject → Request for a block it never serves.
func TestFastRejectNotReaskedBeforeBackoff(t *testing.T) {
	defer func(d time.Duration) { rejectBackoff = d }(rejectBackoff)
	rejectBackoff = 600 * time.Millisecond
	tf, payload := oneBlockPieces(4)
	pc, remote := newFastScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0xf0}})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)
	var works []peer.PieceWork
	for range 4 {
		w, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("missing request")
		}
		works = append(works, w)
	}
	remote.send(peer.BuildReject(works[0]))
	if w, ok := remote.nextRequest(200 * time.Millisecond); ok {
		t.Fatalf("re-asked %v right after the Reject", w)
	}
	for _, w := range works[1:] {
		serveFlat(remote, w, payload)
	}
	if w, ok := remote.nextRequest(200 * time.Millisecond); ok {
		t.Fatalf("re-asked %v as soon as the peer served other blocks", w)
	}
	again, ok := remote.nextRequest(3 * time.Second)
	if !ok || again != works[0] {
		t.Fatalf("after the backoff got %v (ok=%v), want %v again", again, ok, works[0])
	}
	serveFlat(remote, again, payload)
	waitDownload(t, done, store, tf, payload)
}

func TestAllowedFastWhileChoked(t *testing.T) {
	tf, _ := oneBlockPieces(8)
	pc, remote := newFastScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x24}}) // pieces 2 and 5
	remote.send(allowedFastMsg(5))
	m := NewManager(tf, []*peer.PeerConnection{pc})
	startDownload(t, m)
	w, ok := remote.nextRequest(2 * time.Second)
	if !ok || w.Index != 5 {
		t.Fatalf("request %v (ok=%v), want piece 5 only", w, ok)
	}
	if w, ok := remote.nextRequest(200 * time.Millisecond); ok {
		t.Fatalf("extra request %v while choked", w)
	}
}

func TestRestartParoledOnlyOwnedPieces(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(2, 1, a, b)
	pk.Parole(0)
	pk.requestFor(a, pk.block(0, 0))
	other := pk.Next(a, 1)[0] // a block of a piece that is not paroled
	pk.RestartParoled(a)
	if pk.pieces[0] != nil {
		t.Fatal("paroled piece owned by the choking peer was kept")
	}
	if _, ok := pk.outstanding[a][other]; !ok && other.Piece != 0 {
		t.Fatalf("non-paroled request %v released", other)
	}
}

// A peer that rejected the head of the pick order still gets the blocks
// after it, and never the rejected ones, until ClearRejected.
func TestPickerSkipsRejectedForThatPeer(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(2, 1, a, b)
	first := pk.Next(a, 2)
	for _, blk := range first {
		pk.Rejected(a, blk)
	}
	next := pk.Next(a, 2)
	if len(next) == 0 {
		t.Fatal("peer that rejected two blocks got no work at all")
	}
	for _, blk := range next {
		if slices.Contains(first, blk) {
			t.Fatalf("Next(a) = %v re-offers rejected %v", next, blk)
		}
	}
	if got := pk.Next(b, 1); len(got) != 1 || !slices.Contains(first, got[0]) {
		t.Fatalf("Next(b) = %v, want a block a rejected", got)
	}
	pk.ClearRejected(a)
	pk.Release(a, next)
	pk.Release(b, pk.outstandingBlocks(b))
	if got := pk.Next(a, 4); len(got) != 4 {
		t.Fatalf("after ClearRejected Next(a) = %v, want every block", got)
	}
}

// A peer that rejected every block of the only piece it has gets nothing,
// and Next returns instead of picking that piece again forever.
func TestPickerAllRejectedReturns(t *testing.T) {
	const a = peerKey(1)
	pk := fullPicker(1, 1, a)
	for _, blk := range pk.Next(a, 2) {
		pk.Rejected(a, blk)
	}
	done := make(chan []Block, 1)
	go func() { done <- pk.Next(a, 2) }()
	select {
	case got := <-done:
		if len(got) != 0 {
			t.Fatalf("Next = %v, want nothing", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Next never returned")
	}
}

// While a peer chokes us, serving one Allowed Fast piece does not undo its
// Reject of another: re-asking after every served block would loop.
func TestChokedServeKeepsRejections(t *testing.T) {
	tf, payload := oneBlockPieces(8)
	pc, remote := newFastScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x24}}) // pieces 2 and 5
	remote.send(allowedFastMsg(2))
	remote.send(allowedFastMsg(5))
	m := NewManager(tf, []*peer.PeerConnection{pc})
	startDownload(t, m)
	var works []peer.PieceWork
	for range 2 {
		w, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("missing Allowed Fast request")
		}
		works = append(works, w)
	}
	remote.send(peer.BuildReject(works[1]))
	serveFlat(remote, works[0], payload)
	if w, ok := remote.nextRequest(300 * time.Millisecond); ok {
		t.Fatalf("re-asked %v after an unrelated block while still choked", w)
	}
}

// The sole source of a paroled piece that rejects one of its blocks loses
// the piece to another peer, instead of retaking it without that block and
// locking everyone else out.
func TestPickerParoledRejectHandsPieceOver(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(1, 1, a, b)
	pk.Parole(0)
	got := pk.Next(a, 2)
	if len(got) != 2 {
		t.Fatalf("Next(a) = %v", got)
	}
	pk.Rejected(a, got[1]) // restarts the paroled piece
	if again := pk.Next(a, 2); len(again) != 0 {
		t.Fatalf("Next(a) = %v: the rejecting peer retook the paroled piece", again)
	}
	if other := pk.Next(b, 2); len(other) != 2 {
		t.Fatalf("Next(b) = %v, want the whole piece", other)
	}
}

// A peer that answers every request with a Reject is useless and, left
// connected, makes us track ever more rejected blocks: drop it.
func TestPeerRejectingEverythingIsDropped(t *testing.T) {
	tf, _ := oneBlockPieces(maxRejectStreak + 100) // more blocks than it may reject
	pc, remote := newFastScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgHaveAll})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	startDownload(t, m)
	for n := 0; ; n++ {
		w, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			break
		}
		if n > maxRejectStreak+64 {
			t.Fatalf("still asking after %d rejects", n)
		}
		if peer.WriteMessage(remote.conn, peer.BuildReject(w)) != nil {
			break // we hung up
		}
	}
	select {
	case <-pc.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("peer that rejects everything is still connected")
	}
}

// A rejection is not forever: when the only source rejects the last block
// (its queue was full), we ask again after rejectBackoff instead of
// hanging at 99.9%.
func TestRejectedBlockRetriedAfterBackoff(t *testing.T) {
	defer func(d time.Duration) { rejectBackoff = d }(rejectBackoff)
	rejectBackoff = 100 * time.Millisecond
	tf, payload := oneBlockPieces(1)
	pc, remote := newFastScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgHaveAll})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)
	w, ok := remote.nextRequest(2 * time.Second)
	if !ok {
		t.Fatal("no request")
	}
	remote.send(peer.BuildReject(w))
	again, ok := remote.nextRequest(3 * time.Second)
	if !ok || again != w {
		t.Fatalf("after the backoff got %v (ok=%v), want %v again", again, ok, w)
	}
	serveFlat(remote, again, payload)
	waitDownload(t, done, store, tf, payload)
}

// BEP 6 makes a choking peer reject everything we asked: those Rejects say
// nothing about the peer and must not get it dropped.
func TestChokeRejectsDoNotDropPeer(t *testing.T) {
	defer func(n int) { maxRejectStreak = n }(maxRejectStreak)
	maxRejectStreak = 2
	tf, payload := oneBlockPieces(4)
	pc, remote := newFastScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgHaveAll})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)
	var works []peer.PieceWork
	for range 4 {
		w, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("missing request")
		}
		works = append(works, w)
	}
	remote.send(&peer.Message{ID: peer.MsgChoke})
	for _, w := range works {
		remote.send(peer.BuildReject(w))
	}
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	for range 4 {
		w, ok := remote.nextRequest(2 * time.Second)
		if !ok {
			t.Fatal("peer dropped or not asked again after its choke")
		}
		serveFlat(remote, w, payload)
	}
	waitDownload(t, done, store, tf, payload)
}

// A slow peer whose request queue is shorter than ours rejects the extra
// requests. We learn its limit instead of re-sending at network speed, and
// it is never dropped while it serves.
func TestShortQueuePeerKept(t *testing.T) {
	defer func(n int) { maxRejectStreak = n }(maxRejectStreak)
	maxRejectStreak = 20 // without a learned limit, refills hit this fast
	const hold = 4
	tf, payload := oneBlockPieces(30)
	pc, remote := newFastScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgHaveAll})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{pc})
	store, done := startDownload(t, m)
	var held []peer.PieceWork
	for served := 0; served < 30; {
		if w, ok := remote.nextRequest(20 * time.Millisecond); ok {
			if len(held) >= hold {
				remote.send(peer.BuildReject(w))
			} else {
				held = append(held, w)
			}
			continue
		}
		if len(held) == 0 {
			t.Fatalf("no requests after %d served; active=%v", served, pc.Active())
		}
		serveFlat(remote, held[0], payload)
		held, served = held[1:], served+1
	}
	waitDownload(t, done, store, tf, payload)
}

// Only a Reject from a nearly full pipeline says the peer's queue is full;
// one refused block among few outstanding (a piece it cannot serve) must
// not throttle a fast peer.
func TestLowerLimit(t *testing.T) {
	for _, c := range []struct {
		limit, queue, outstanding, want int
		full                            bool
	}{
		{0, 64, 1, 0, false},   // refused one block of few: no limit
		{0, 64, 40, 40, true},  // full queue: learn it
		{40, 64, 30, 30, true}, // known limit, still near it: lower
		{40, 64, 5, 40, false}, // known limit, far below it: an odd block, keep
		{0, 16, 0, 0, false},
	} {
		if got, full := lowerLimit(c.limit, c.queue, c.outstanding); got != c.want || full != c.full {
			t.Errorf("lowerLimit(%d, %d, %d) = %d, %v; want %d, %v", c.limit, c.queue, c.outstanding, got, full, c.want, c.full)
		}
	}
}

// BEP 6: a choke does not cancel requests. A piece on probation whose sole
// source chokes us and then serves what we asked for completes; the choke
// must not throw its requests away.
func TestFastChokeKeepsParoledRequests(t *testing.T) {
	tf, payload := oneBlockPieces(1)
	pc, remote := newFastScriptedPeer(t, tf)
	remote.send(&peer.Message{ID: peer.MsgHaveAll})
	remote.send(&peer.Message{ID: peer.MsgUnchoke})
	waitFor(t, time.Second, func() bool { return !pc.PeerChoking() })
	m := NewManager(tf, nil)
	l := newLoop(m, NewMemStorage(tf.Length))
	t.Cleanup(func() { close(l.stop); l.storing.Wait() })
	l.pk.Parole(0)
	l.attach(pc)
	w, ok := remote.nextRequest(2 * time.Second)
	if !ok {
		t.Fatal("no request")
	}
	l.handle(peer.Event{Peer: pc, Msg: &peer.Message{ID: peer.MsgChoke}})
	l.handle(peer.Event{Peer: pc, Msg: peer.BuildPiece(uint32(w.Index), uint32(w.Begin), payload[:w.Length])})
	if l.inStore != 1 {
		t.Fatal("the block served after a Fast choke was thrown away")
	}
}
