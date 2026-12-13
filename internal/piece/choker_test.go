package piece

import (
	"maps"
	"math/rand/v2"
	"testing"
	"time"
)

var chokeNow = time.Unix(1_000_000, 0)

func oldPeer(key peerKey, rate float64) chokeCandidate {
	return chokeCandidate{Key: key, Interested: true, Rate: rate, ConnectedAt: chokeNow.Add(-time.Hour)}
}

func TestChokerTopThreeByRate(t *testing.T) {
	c := newChoker(rand.New(rand.NewPCG(1, 0)))
	var cands []chokeCandidate
	for k := range peerKey(5) {
		cands = append(cands, oldPeer(k+1, float64(k+1)))
	}
	got := c.Unchoked(chokeNow, cands, true)
	if len(got) != 4 || !got[3] || !got[4] || !got[5] {
		t.Fatalf("unchoked %v, want 3, 4, 5 and one optimistic", got)
	}
}

func TestChokerSkipsUninterestedAndSnubbed(t *testing.T) {
	c := newChoker(rand.New(rand.NewPCG(1, 0)))
	bored := oldPeer(1, 100)
	bored.Interested = false
	snub := oldPeer(2, 90)
	snub.Snubbed = true
	got := c.Unchoked(chokeNow, []chokeCandidate{bored, snub, oldPeer(3, 1), oldPeer(4, 2), oldPeer(5, 3)}, true)
	want := map[peerKey]bool{3: true, 4: true, 5: true, 2: true} // the snubbed peer only as the optimistic
	if !maps.Equal(got, want) {
		t.Fatalf("unchoked %v, want %v", got, want)
	}
}

func TestChokerKeepsOptimisticUntilRotation(t *testing.T) {
	c := newChoker(rand.New(rand.NewPCG(1, 0)))
	var cands []chokeCandidate
	for k := range peerKey(8) {
		cands = append(cands, oldPeer(k, float64(k)))
	}
	first := c.Unchoked(chokeNow, cands, true)
	for range 20 {
		if got := c.Unchoked(chokeNow, cands, false); !maps.Equal(got, first) {
			t.Fatalf("optimistic changed without rotation: %v then %v", first, got)
		}
	}
}

func TestChokerFavoursNewPeers(t *testing.T) {
	c := newChoker(rand.New(rand.NewPCG(1, 0)))
	cands := []chokeCandidate{oldPeer(1, 100), oldPeer(2, 90), oldPeer(3, 80), oldPeer(4, 0), oldPeer(5, 0), oldPeer(6, 0)}
	fresh := oldPeer(7, 0)
	fresh.ConnectedAt = chokeNow.Add(-10 * time.Second)
	cands = append(cands, fresh)
	const rounds = 3000
	hits := 0
	for range rounds {
		if c.Unchoked(chokeNow, cands, true)[7] {
			hits++
		}
	}
	if share := float64(hits) / rounds; share < 0.45 || share > 0.55 {
		t.Fatalf("new peer picked %.2f of rotations, want about 0.50 (weight 3 of 6)", share)
	}
}
