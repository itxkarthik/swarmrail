package piece

import (
	"net/netip"
	"slices"
	"testing"
)

var (
	ipA = netip.MustParseAddr("10.0.0.1")
	ipB = netip.MustParseAddr("10.0.0.2")
)

func TestLedgerBansOnThirdFailure(t *testing.T) {
	var l failureLedger
	for i := range 2 {
		if got := l.Failed([]netip.Addr{ipA}); len(got) != 0 {
			t.Fatalf("failure %d banned %v", i+1, got)
		}
	}
	if got := l.Failed([]netip.Addr{ipA}); !slices.Equal(got, []netip.Addr{ipA}) {
		t.Fatalf("third failure banned %v, want [A]", got)
	}
}

func TestLedgerCountsEveryContributor(t *testing.T) {
	var l failureLedger
	var got []netip.Addr
	for range 3 {
		got = l.Failed([]netip.Addr{ipA, ipB})
	}
	if !slices.Equal(got, []netip.Addr{ipA, ipB}) {
		t.Fatalf("third failure banned %v, want [A B]", got)
	}
}

func TestLedgerReportsBanOnce(t *testing.T) {
	var l failureLedger
	for range 3 {
		l.Failed([]netip.Addr{ipA})
	}
	if got := l.Failed([]netip.Addr{ipA}); len(got) != 0 {
		t.Fatalf("fourth failure banned %v again", got)
	}
}

func TestLedgerSkipsInvalidAddresses(t *testing.T) {
	var l failureLedger
	for range 3 {
		if got := l.Failed([]netip.Addr{{}}); len(got) != 0 {
			t.Fatalf("banned %v", got)
		}
	}
}
