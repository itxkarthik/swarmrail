package piece

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// seedPeer is a scripted peer that has every piece of tf and serves the
// first n blocks it is asked for; n < 0 serves them all.
func seedPeer(t *testing.T, tf *torrent.TorrentFile, payload []byte, n int) *peer.PeerConnection {
	t.Helper()
	pc, sp := newScriptedPeer(t, tf)
	sp.send(&peer.Message{ID: peer.MsgBitfield, Payload: peer.BuildBitfieldBytes(slices.Repeat([]bool{true}, len(tf.PieceHashes)))})
	sp.send(&peer.Message{ID: peer.MsgUnchoke})
	go func() {
		for n != 0 && pc.Active() {
			w, ok := sp.nextRequest(10 * time.Millisecond)
			if !ok {
				continue
			}
			off := w.Index*blockSize + w.Begin
			_ = peer.WriteMessage(sp.conn, peer.BuildPiece(uint32(w.Index), uint32(w.Begin), payload[off:off+w.Length]))
			n--
		}
	}()
	return pc
}

// A torrent paused and resumed runs the same Manager again.
func TestManagerRunTwice(t *testing.T) {
	tf, payload := oneBlockPieces(8)
	m := NewManager(tf, nil)
	store := NewMemStorage(tf.Length)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	m.AddPeers([]*peer.PeerConnection{seedPeer(t, tf, payload, 3)})
	go func() { done <- m.Run(ctx, store, nil) }()
	waitFor(t, 3*time.Second, func() bool { return CountCompleted(m.Completed()) >= 3 })
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("first Run: %v", err)
	}
	m.ClosePeers()
	m.AdmitPeers()

	m.AddPeers([]*peer.PeerConnection{seedPeer(t, tf, payload, -1)})
	done = make(chan error, 1)
	go func() { done <- m.Run(context.Background(), store, nil) }()
	waitDownload(t, done, store, tf, payload)
}

// ClosePeers leaves no peer registered when it returns, and refuses new
// ones until AdmitPeers.
func TestClosePeersDrainsAndRefuses(t *testing.T) {
	tf, payload := oneBlockPieces(4)
	m := NewManager(tf, nil)
	m.AddPeers([]*peer.PeerConnection{seedPeer(t, tf, payload, -1), pipePeer(t, [20]byte{7})})
	m.ClosePeers()
	if n := m.PeerCount(); n != 0 {
		t.Fatalf("%d peers registered after ClosePeers", n)
	}
	late := pipePeer(t, [20]byte{8})
	if n := m.AddPeers([]*peer.PeerConnection{late}); n != 0 || late.Active() {
		t.Fatalf("AddPeers after ClosePeers took %d (active %v), want a refused, closed peer", n, late.Active())
	}
	m.AdmitPeers()
	if n := m.AddPeers([]*peer.PeerConnection{pipePeer(t, [20]byte{9})}); n != 1 {
		t.Fatalf("AddPeers after AdmitPeers took %d, want 1", n)
	}
}
