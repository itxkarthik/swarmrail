package piece

import (
	"math/rand/v2"
	"slices"
	"testing"
)

const kib16 = 16 * 1024

// fullPicker returns a picker for pieces two-block pieces where every peer in
// keys has every piece.
func fullPicker(pieces int, seed int64, keys ...peerKey) *picker {
	pk := newPicker(2*kib16, int64(pieces)*2*kib16, make([]bool, pieces), rand.New(rand.NewPCG(uint64(seed), 0)))
	for _, k := range keys {
		for i := range pieces {
			pk.PeerHas(k, i)
		}
	}
	return pk
}

// complete marks every block of piece as received from key and verifies it.
func complete(t *testing.T, pk *picker, key peerKey, piece int) {
	t.Helper()
	for _, b := range pk.blocks(piece) {
		pk.requestFor(key, b)
		if ok, _, _ := pk.Received(key, b); !ok {
			t.Fatalf("block %+v not accepted", b)
		}
	}
	pk.PieceVerified(piece)
}

func TestPickerNoSharedBlocksOutsideEndgame(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(8, 1, a, b)
	seen := map[Block]peerKey{}
	for {
		ga, gb := pk.Next(a, 4), pk.Next(b, 4)
		if len(ga) == 0 && len(gb) == 0 {
			break
		}
		for _, x := range ga {
			if _, dup := seen[x]; dup {
				t.Fatalf("block %+v handed out twice", x)
			}
			seen[x] = a
		}
		for _, x := range gb {
			if _, dup := seen[x]; dup {
				t.Fatalf("block %+v handed out twice", x)
			}
			seen[x] = b
		}
		if pk.Endgame() {
			break
		}
	}
	if len(seen) != 16 {
		t.Fatalf("handed out %d blocks, want all 16", len(seen))
	}
	if !pk.Endgame() {
		t.Fatal("every block requested but Endgame() is false")
	}
}

func TestPickerRandomFirstThenRarest(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(16, 1, a)
	for i := 1; i < 16; i++ { // piece 0 is the only one b lacks: the rarest
		pk.PeerHas(b, i)
	}
	var picks []int
	for range 4 {
		got := pk.Next(a, 2)
		if len(got) != 2 || got[0].Piece != got[1].Piece {
			t.Fatalf("Next = %+v, want both blocks of one piece", got)
		}
		picks = append(picks, got[0].Piece)
	}
	if slices.Contains(picks, 0) || slices.IsSorted(picks) {
		t.Fatalf("first picks %v look ordered, not random (seed 1)", picks)
	}
	for _, p := range picks {
		for _, blk := range pk.blocks(p) {
			pk.Received(a, blk)
		}
		pk.PieceVerified(p)
	}
	if got := pk.Next(a, 1); len(got) != 1 || got[0].Piece != 0 {
		t.Fatalf("after 4 complete, Next = %+v, want the rarest piece 0", got)
	}
}

func TestPickerPartialBeforeRarest(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(8, 1, a, b)
	for p := range 4 {
		complete(t, pk, a, p)
	}
	first := pk.Next(a, 1)
	if len(first) != 1 {
		t.Fatalf("Next = %+v", first)
	}
	if ok, _, _ := pk.Received(a, first[0]); !ok {
		t.Fatal("block not accepted")
	}
	got := pk.Next(b, 1)
	if len(got) != 1 || got[0].Piece != first[0].Piece {
		t.Fatalf("Next = %+v, want the rest of partial piece %d", got, first[0].Piece)
	}
}

func TestPickerEndgameDuplicatesAndCancels(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(1, 1, a, b)
	got := pk.Next(a, 10)
	if len(got) != 2 || !pk.Endgame() {
		t.Fatalf("Next = %+v, endgame %v; want both blocks and endgame", got, pk.Endgame())
	}
	dup := pk.Next(b, 10)
	if len(dup) != 2 {
		t.Fatalf("endgame Next(b) = %+v, want a's two blocks", dup)
	}
	ok, others, done := pk.Received(b, dup[0])
	if !ok || !slices.Equal(others, []peerKey{a}) || done {
		t.Fatalf("Received = %v %v %v, want accepted, cancel a, not done", ok, others, done)
	}
	if ok, _, _ := pk.Received(a, dup[0]); ok {
		t.Fatal("late duplicate from a accepted after cancel")
	}
	if again := pk.Next(a, 10); len(again) != 0 {
		t.Fatal("a re-offered blocks it already has outstanding")
	}
}

func TestPickerReleaseOnChoke(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(4, 1, a, b)
	for p := range 3 {
		complete(t, pk, a, p)
	}
	got := pk.Next(a, 2)
	if len(got) != 2 {
		t.Fatalf("setup: Next(a) = %+v", got)
	}
	pk.Release(a, got)
	if again := pk.Next(b, 2); !slices.Equal(again, got) {
		t.Fatalf("Next(b) = %+v, want released %+v", again, got)
	}
}

func TestPickerPeerGoneReleasesAndDropsAvailability(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(2, 1, a, b)
	got := pk.Next(a, 1)
	released := pk.PeerGone(a)
	if !slices.Equal(released, got) {
		t.Fatalf("PeerGone = %+v, want %+v", released, got)
	}
	if pk.avail[0] != 1 || pk.avail[1] != 1 {
		t.Fatalf("availability = %v, want [1 1]", pk.avail)
	}
}

func TestPickerSizesFinalBlock(t *testing.T) {
	pk := newPicker(2*kib16, 2*kib16+20*1024+100, make([]bool, 2), rand.New(rand.NewPCG(1, 0)))
	got := pk.blocks(1)
	want := []Block{{1, 0, kib16}, {1, kib16, 4196}}
	if !slices.Equal(got, want) {
		t.Fatalf("final piece blocks = %+v, want %+v", got, want)
	}
}

func TestPickerFailedPieceIsMissingAgain(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(1, 1, a, b)
	for _, blk := range pk.Next(a, 2) {
		pk.Received(a, blk)
	}
	pk.PieceFailed(0)
	if got := pk.Next(b, 2); len(got) != 2 || pk.Endgame() != true {
		t.Fatalf("after failure Next(b) = %+v", got)
	}
}

func BenchmarkPickerNext16k(b *testing.B) {
	const pieces, peers = 16384, 50
	pk := newPicker(2*kib16, pieces*2*kib16, make([]bool, pieces), rand.New(rand.NewPCG(1, 0)))
	rng := rand.New(rand.NewPCG(2, 0))
	for k := range peerKey(peers) {
		for i := range pieces {
			if rng.IntN(2) == 0 {
				pk.PeerHas(k, i)
			}
		}
	}
	pk.verified = 4 // past the random-first phase: rarest-first
	b.ResetTimer()
	for i := range b.N {
		k := peerKey(i % peers)
		pk.Release(k, pk.Next(k, 16))
	}
}

func TestPickerWantsTracksNeededPieces(t *testing.T) {
	const a = peerKey(1)
	pk := newPicker(2*kib16, 4*kib16, []bool{true, false}, rand.New(rand.NewPCG(1, 0)))
	if pk.Wants(a) {
		t.Fatal("wants from a peer with nothing")
	}
	pk.PeerHas(a, 0) // already ours
	if pk.Wants(a) {
		t.Fatal("wants a piece we have")
	}
	pk.PeerHas(a, 1)
	pk.PeerHas(a, 1) // duplicate Have
	if !pk.Wants(a) {
		t.Fatal("does not want a missing piece")
	}
	pk.PieceVerified(1)
	if pk.Wants(a) {
		t.Fatal("still wants after verifying the only needed piece")
	}
}

// A piece on parole comes from one source only, endgame and webseeds
// included, so its next hash result names a single sender.
func TestPickerParoledPieceHasOneSource(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(1, 1, a, b)
	pk.Parole(0)
	if got := pk.Next(a, 1); len(got) != 1 {
		t.Fatalf("owner got %v", got)
	}
	if got := pk.Next(b, 4); len(got) != 0 {
		t.Fatalf("second peer got %v from a paroled piece", got)
	}
	if got := pk.unclaimed(0); len(got) != 0 {
		t.Fatalf("webseed offered %v", got)
	}
	if got := pk.Next(a, 4); len(got) != 1 {
		t.Fatalf("owner should get the rest, got %v", got)
	}
}

// If the owner of a paroled piece stalls or leaves, the piece starts over
// so another source can take all of it.
func TestPickerParoledPieceResetsWhenOwnerLeaves(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(1, 1, a, b)
	pk.Parole(0)
	first := pk.Next(a, 1)
	if ok, _, _ := pk.Received(a, first[0]); !ok {
		t.Fatal("block not accepted")
	}
	pk.Next(a, 1)
	pk.PeerGone(a)
	if got := pk.Next(b, 4); len(got) != 2 {
		t.Fatalf("new owner got %v, want both blocks", got)
	}
}

// An owner holding part of a paroled piece with nothing of it outstanding
// (its slots went to other pieces) must not freeze the piece when it leaves
// or chokes us: nobody else may fetch a paroled piece's blocks.
func TestPickerParoledPieceResetsWhenIdleOwnerLeavesOrChokes(t *testing.T) {
	for name, letGo := range map[string]func(*picker, peerKey){
		"gone":   func(pk *picker, k peerKey) { pk.PeerGone(k) },
		"choked": func(pk *picker, k peerKey) { pk.PeerChoked(k) },
	} {
		t.Run(name, func(t *testing.T) {
			const a, b = peerKey(1), peerKey(2)
			pk := newPicker(4*kib16, 4*kib16, make([]bool, 1), rand.New(rand.NewPCG(1, 0)))
			pk.PeerHas(a, 0)
			pk.PeerHas(b, 0)
			pk.Parole(0)
			got := pk.Next(a, 1)
			if ok, _, _ := pk.Received(a, got[0]); !ok {
				t.Fatal("block not accepted")
			}
			letGo(pk, a)
			if got := pk.Next(b, 4); len(got) != 4 {
				t.Fatalf("next source got %v, want all 4 blocks", got)
			}
		})
	}
}

// A paroled piece whose blocks have all arrived is being hashed and
// written; its owner choking us or leaving then must not restart it, or a
// second source's requests would outlive the piece once the write lands.
func TestPickerCompleteParoledPieceSurvivesOwnerLeaving(t *testing.T) {
	const a, b = peerKey(1), peerKey(2)
	pk := fullPicker(1, 1, a, b)
	pk.Parole(0)
	for _, blk := range pk.Next(a, 2) {
		pk.Received(a, blk)
	}
	pk.PeerGone(a) // while the piece is being stored
	if got := pk.Next(b, 2); len(got) != 0 {
		t.Fatalf("a piece being stored was handed to %v again: %v", b, got)
	}
	pk.PieceVerified(0)
	if pk.outstandingCount(b) != 0 {
		t.Fatal("requests outlived the verified piece")
	}
}
