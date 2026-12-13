package piece

import (
	"cmp"
	"math/rand/v2"
	"slices"
	"time"
)

const (
	// regularUnchokes is how many of the fastest interested peers we upload
	// to, as in BEP 3's tit-for-tat.
	regularUnchokes = 3
	// newPeerWindow is how long a peer counts as new for the optimistic
	// unchoke, which favours new peers 3 to 1 so they get something to
	// trade.
	newPeerWindow = 90 * time.Second
	newPeerWeight = 3
)

type chokeCandidate struct {
	Key         peerKey
	Interested  bool    // peer_interested
	Rate        float64 // bytes/s: download while leeching, upload while seeding
	Snubbed     bool
	ConnectedAt time.Time
}

// choker picks which peers to unchoke. It remembers the optimistic unchoke
// between calls. One owner goroutine calls it.
type choker struct {
	optimistic    peerKey
	hasOptimistic bool
	rng           *rand.Rand
}

func newChoker(rng *rand.Rand) *choker { return &choker{rng: rng} }

// Unchoked returns the peers to unchoke: the regularUnchokes fastest
// interested, non-snubbed peers, plus one optimistic interested peer from
// the rest. The optimistic peer is re-picked when rotateOptimistic is set or
// it is no longer a candidate.
func (c *choker) Unchoked(now time.Time, cands []chokeCandidate, rotateOptimistic bool) map[peerKey]bool {
	var regular, rest []chokeCandidate
	for _, p := range cands {
		if p.Interested && !p.Snubbed {
			regular = append(regular, p)
		}
	}
	slices.SortStableFunc(regular, func(a, b chokeCandidate) int { return cmp.Compare(b.Rate, a.Rate) })
	regular = regular[:min(regularUnchokes, len(regular))]
	out := make(map[peerKey]bool, regularUnchokes+1)
	for _, p := range regular {
		out[p.Key] = true
	}
	for _, p := range cands {
		if p.Interested && !out[p.Key] {
			rest = append(rest, p)
		}
	}
	stillThere := slices.ContainsFunc(rest, func(p chokeCandidate) bool { return p.Key == c.optimistic })
	if rotateOptimistic || !c.hasOptimistic || !stillThere {
		c.hasOptimistic = false
		total := 0
		weight := func(p chokeCandidate) int {
			if now.Sub(p.ConnectedAt) < newPeerWindow {
				return newPeerWeight
			}
			return 1
		}
		for _, p := range rest {
			total += weight(p)
		}
		if total > 0 {
			n := c.rng.IntN(total)
			for _, p := range rest {
				if n -= weight(p); n < 0 {
					c.optimistic, c.hasOptimistic = p.Key, true
					break
				}
			}
		}
	}
	if c.hasOptimistic {
		out[c.optimistic] = true
	}
	return out
}
