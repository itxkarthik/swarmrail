//go:build live

package lsd

import (
	"context"
	"net/netip"
	"testing"
	"time"
)

// go test -tags live -run Live -v ./internal/lsd
func TestLiveTwoNodesFindEachOther(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got := make(chan netip.AddrPort, 8)
	for _, port := range []uint16{40001, 40002} {
		go Run(ctx, Config{InfoHashes: one(ih), Port: port, Peers: func(_ [20]byte, p []netip.AddrPort) {
			t.Logf("node %d heard %v", port, p)
			got <- p[0]
		}})
	}
	seen := map[uint16]bool{}
	for len(seen) < 2 {
		select {
		case p := <-got:
			seen[p.Port()] = true
		case <-ctx.Done():
			t.Fatalf("heard only %v", seen)
		}
	}
}
