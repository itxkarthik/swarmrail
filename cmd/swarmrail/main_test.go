package main

import (
	"io"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/client"
)

func TestFlagsRejectNegativeSeedRatio(t *testing.T) {
	for _, args := range [][]string{{"-seed-ratio", "-1", "x.torrent"}, {"-seed-time", "-1s", "x.torrent"}} {
		if _, err := parseFlags(args, io.Discard); err == nil || !strings.Contains(err.Error(), "negative") {
			t.Fatalf("%v: err = %v, want a negative-value error", args, err)
		}
	}
	o, err := parseFlags([]string{"-seed-ratio", "1.5", "-seed-time", "2m", "-no-seed", "x.torrent"}, io.Discard)
	if err != nil || o.cfg.SeedRatio != 1.5 || o.cfg.SeedTime != 2*time.Minute || !o.cfg.NoSeed || o.torrentPath != "x.torrent" {
		t.Fatalf("parsed %+v, err %v", o, err)
	}
}

func TestProgressLineShowsSeedingRatio(t *testing.T) {
	prev := &client.Stats{Uploaded: 1_000_000}
	s := &client.Stats{State: client.StateSeeding, TotalLength: 2_000_000, Uploaded: 3_000_000}
	got := progressLine(s, prev, time.Second)
	for _, want := range []string{"Seeding", "ratio 1.50", "up 2.0 MB/s"} {
		if !strings.Contains(got, want) {
			t.Fatalf("progressLine = %q, missing %q", got, want)
		}
	}
}

// Test helpers (httptest servers, *testing.T) must not ship in the binary.
func TestBinaryDoesNotLinkTestingPackages(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for _, dep := range strings.Fields(string(out)) {
		if dep == "testing" || dep == "net/http/httptest" {
			t.Errorf("swarmrail links %s", dep)
		}
	}
}
