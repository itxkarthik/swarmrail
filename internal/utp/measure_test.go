//go:build measure

package utp

// Upload ramp measurements, not pass/fail: go test -tags measure -run
// Measure -v ./internal/utp

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestMeasureUploadRamp(t *testing.T) {
	const linkRate = 5e6 // B/s upload bottleneck, 1 MB queue
	for _, rtt := range []time.Duration{20 * time.Millisecond, 100 * time.Millisecond, 300 * time.Millisecond} {
		t.Run(rtt.String(), func(t *testing.T) {
			p := newPair(t)
			p.ab.bottleneck(linkRate, 1e6)
			for _, l := range []*link{p.ab, p.ba} {
				l.mu.Lock()
				l.delay = rtt / 2
				l.mu.Unlock()
			}
			ca, cb := p.connect(t)
			got := stream(t, ca, cb)
			stop := make(chan struct{})
			var peak [2]atomic.Int64 // max queue delay, ms: ramp (0-20 s), competing (21-30 s)
			phase := atomic.Int32{}
			go func() {
				for {
					select {
					case <-stop:
						return
					case <-time.After(20 * time.Millisecond):
						q := p.ab.queueDelay().Milliseconds()
						if pk := &peak[phase.Load()]; q > pk.Load() {
							pk.Store(q)
						}
					}
				}
			}()
			var half, ninety time.Duration
			start := time.Now()
			var line []string
			for sec := 1; sec <= 30; sec++ {
				if sec == 21 { // a flow that does not yield: 60% of the link
					phase.Store(1)
					go func() {
						junk := make([]byte, 1000)
						tick := time.NewTicker(10 * time.Millisecond)
						defer tick.Stop()
						for {
							select {
							case <-stop:
								return
							case <-tick.C:
								for range int(0.6 * linkRate / 100 / 1000) {
									_ = p.ab.WriteTo(junk, p.addrB)
								}
							}
						}
					}()
				}
				r := rate(got, time.Second)
				if half == 0 && r >= min(linkRate, maxSendBuf/rtt.Seconds())/2 {
					half = time.Since(start)
				}
				if ninety == 0 && r >= 0.9*min(linkRate, maxSendBuf/rtt.Seconds()) {
					ninety = time.Since(start)
				}
				line = append(line, fmt.Sprintf("%2ds %5.2f MB/s q=%4dms", sec, r/1e6, p.ab.queueDelay().Milliseconds()))
			}
			close(stop)
			for _, l := range line {
				t.Log(l)
			}
			reach := min(linkRate, maxSendBuf/rtt.Seconds())
			t.Logf("RTT %v: 50%% of link after %v, 90%% after %v (0 = never); reachable %.2f MB/s; peak queue %d ms ramping, %d ms competing",
				rtt, half.Round(100*time.Millisecond), ninety.Round(100*time.Millisecond), reach/1e6, peak[0].Load(), peak[1].Load())
		})
	}
}
