package piece

import (
	"context"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
)

// runSeeding starts m with an onComplete that counts calls; Run keeps going
// after completion until the test ends.
func runSeeding(t *testing.T, m *Manager, store Storage) (completed <-chan struct{}, done <-chan error) {
	t.Helper()
	m.SetLogWriter(io.Discard)
	c := make(chan struct{}, 4)
	d := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	go func() { d <- m.Run(ctx, store, func() { c <- struct{}{} }); close(finished) }()
	t.Cleanup(func() { cancel(); <-finished })
	return c, d
}

func waitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s did not happen", what)
	}
}

// #32: finishing the download does not stop uploads.
func TestRunKeepsServingAfterCompletion(t *testing.T) {
	tf, payload := oneBlockPieces(1)
	src, srcSP := newScriptedPeer(t, tf)
	srcSP.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0x80}})
	srcSP.send(&peer.Message{ID: peer.MsgUnchoke})
	m := NewManager(tf, []*peer.PeerConnection{src})
	completed, done := runSeeding(t, m, NewMemStorage(tf.Length))
	w, ok := srcSP.nextRequest(2 * time.Second)
	if !ok {
		t.Fatal("no request")
	}
	srcSP.send(peer.BuildPiece(uint32(w.Index), uint32(w.Begin), payload[:w.Length]))
	waitSignal(t, completed, "onComplete")

	leech, sp := newScriptedPeer(t, tf)
	m.AddPeers([]*peer.PeerConnection{leech})
	sp.send(&peer.Message{ID: peer.MsgInterested})
	sp.waitControl(peer.MsgUnchoke)
	sp.send(peer.BuildRequest(0, 0, int(tf.Length)))
	sp.waitControl(peer.MsgPiece)
	select {
	case err := <-done:
		t.Fatalf("Run returned %v while seeding", err)
	case <-completed:
		t.Fatal("onComplete called twice")
	default:
	}
}

func TestRunAlreadyCompleteCallsOnCompleteAtStart(t *testing.T) {
	tf, _ := oneBlockPieces(2)
	m := NewManager(tf, nil)
	m.SetCompleted([]bool{true, true})
	completed, done := runSeeding(t, m, NewMemStorage(tf.Length))
	waitSignal(t, completed, "onComplete")
	select {
	case err := <-done:
		t.Fatalf("Run returned %v instead of seeding", err)
	case <-time.After(100 * time.Millisecond):
	}
}

// Two seeds have nothing to trade: a seed connected while we seed is closed.
func TestSeedingDropsOtherSeeds(t *testing.T) {
	tf, _ := oneBlockPieces(2)
	m := NewManager(tf, nil)
	m.SetCompleted([]bool{true, true})
	runSeeding(t, m, NewMemStorage(tf.Length))
	pc, sp := newScriptedPeer(t, tf)
	m.AddPeers([]*peer.PeerConnection{pc})
	sp.send(&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0xc0}})
	select {
	case <-pc.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("seed-to-seed connection kept open")
	}
}

// While seeding, upload slots go to the peers we upload to fastest, not
// the ones we download from fastest (we download from no one).
func TestSeedingRanksByUploadRate(t *testing.T) {
	tf, _ := twoBlockTorrent()
	m := NewManager(tf, nil)
	m.SetCompleted([]bool{true})
	m.SetLogWriter(io.Discard)
	l := newLoop(m, NewMemStorage(tf.Length))
	t.Cleanup(func() { close(l.stop); l.storing.Wait() })
	l.verified = 1
	pcs, _ := interestedPeers(t, 5)
	for _, pc := range pcs {
		l.attach(pc)
	}
	waitFor(t, time.Second, func() bool {
		return !slices.ContainsFunc(pcs, func(pc *peer.PeerConnection) bool { return !pc.PeerInterested() })
	})
	for _, lp := range l.peers {
		lp.upRate = float64(lp.key)          // peers 3, 4, 5 upload fastest
		lp.rate = float64(100 - int(lp.key)) // and download slowest
	}
	l.rounds = 1 // not an optimistic round
	l.chokeRound(time.Now())
	slow := 0 // peers 1 and 2: at most one, as the optimistic unchoke
	for _, lp := range l.peers {
		switch {
		case lp.key >= 3 && lp.pc.AmChoking():
			t.Errorf("fast uploader %d choked", lp.key)
		case lp.key < 3 && !lp.pc.AmChoking():
			slow++
		}
	}
	if slow > 1 {
		t.Errorf("%d slow uploaders unchoked, want at most 1", slow)
	}
}
