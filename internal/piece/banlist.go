package piece

import "net/netip"

// banAfterFailures is how many failed pieces a peer may contribute to before
// it is banned. One bad piece can be bad luck; three is a pattern.
const banAfterFailures = 3

// failureLedger counts hash failures per peer IP. It is keyed by IP, not
// IP:port, because inbound peers come from a new port on every connection.
// One owner goroutine uses it.
type failureLedger struct {
	failures map[netip.Addr]int
}

// Failed records one failure for each contributor to a piece that failed its
// hash check, and returns the addresses that reached banAfterFailures on
// this call. Invalid addresses, such as in-memory test pipes, are skipped.
func (l *failureLedger) Failed(contributors []netip.Addr) (ban []netip.Addr) {
	if l.failures == nil {
		l.failures = map[netip.Addr]int{}
	}
	for _, ip := range contributors {
		if !ip.IsValid() {
			continue
		}
		l.failures[ip]++
		if l.failures[ip] == banAfterFailures {
			ban = append(ban, ip)
		}
	}
	return ban
}
