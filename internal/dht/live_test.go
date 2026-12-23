//go:build live

package dht

import (
	"context"
	"encoding/hex"
	"net/netip"
	"testing"
	"time"
)

func TestLiveDHT(t *testing.T) {
	s, err := newServer(Config{Bootstrap: DefaultBootstrap}, netip.AddrPortFrom(netip.IPv4Unspecified(), 0), netip.AddrPortFrom(netip.IPv6Unspecified(), 0))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	start := time.Now()
	<-s.ready
	t.Logf("joined, lookups may start, after %v", time.Since(start).Round(time.Millisecond))
	for range 2 {
		time.Sleep(30 * time.Second)
		s.mu.Lock()
		t.Logf("after %v: %d IPv4 nodes, %d IPv6 nodes", time.Since(start).Round(time.Second), s.t4.len(), s.t6.len())
		s.mu.Unlock()
	}
	for name, h := range map[string]string{
		"Sintel":         "08ada5a7a6183aae1e09d831df6748d566095a10",
		"Big Buck Bunny": "dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c",
	} {
		var ih ID
		b, _ := hex.DecodeString(h)
		copy(ih[:], b)
		lctx, lcancel := context.WithTimeout(ctx, 30*time.Second)
		t0 := time.Now()
		peers, _ := s.Peers(lctx, ih, 0, 0)
		lcancel()
		v6 := 0
		for _, p := range peers {
			if p.Addr().Is6() {
				v6++
			}
		}
		t.Logf("%s: %d peers (%d IPv6) in %v", name, len(peers), v6, time.Since(t0).Round(time.Millisecond))
	}
}
