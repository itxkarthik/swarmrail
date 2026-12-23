//go:build live

package portmap

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"
)

func TestLiveRouter(t *testing.T) {
	gw, err := defaultGateway()
	t.Logf("default gateway: %v (err %v)", gw, err)
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	m := New(Config{Port: 46881, UDP: true, Logger: log})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { m.Run(ctx); close(done) }()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if s := m.Status(); s.State == StateMapped || s.State == StateFailed {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("status: %s", m.Status())
	start := time.Now()
	cancel()
	<-done
	t.Logf("removed mappings in %v", time.Since(start))
}
