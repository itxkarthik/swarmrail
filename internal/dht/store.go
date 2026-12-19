package dht

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"net/netip"
	"time"
)

// Announce tokens (BEP 5): proof that an announcing node got our reply at
// its address, so nobody announces for an address they do not hold.
const (
	tokenRotation = 5 * time.Minute // a token is good for 5 to 10 minutes
	tokenLen      = 8
)

type tokens struct {
	cur, prev [32]byte
	rotated   time.Time
}

func newTokens(now time.Time) *tokens {
	t := &tokens{rotated: now}
	_, _ = rand.Read(t.cur[:])
	_, _ = rand.Read(t.prev[:])
	return t
}

func tokenFor(secret [32]byte, ip netip.Addr) string {
	mac := hmac.New(sha256.New, secret[:])
	mac.Write(ip.Unmap().AsSlice())
	return string(mac.Sum(nil)[:tokenLen])
}

func (t *tokens) make(ip netip.Addr) string { return tokenFor(t.cur, ip) }

func (t *tokens) valid(tok string, ip netip.Addr) bool {
	return len(tok) == tokenLen &&
		(hmac.Equal([]byte(tok), []byte(tokenFor(t.cur, ip))) || hmac.Equal([]byte(tok), []byte(tokenFor(t.prev, ip))))
}

func (t *tokens) rotate(now time.Time) {
	if now.Sub(t.rotated) < tokenRotation {
		return
	}
	t.prev, t.rotated = t.cur, now
	_, _ = rand.Read(t.cur[:])
}

// Limits on the peers other nodes announce to us.
const (
	peerTTL         = 30 * time.Minute
	maxHashes       = 2000
	maxPeersPerHash = 100
	maxStored       = 20000
	maxValues       = 50 // peers in one get_peers reply: about 300 bytes of a 1500-byte datagram
)

type stored struct {
	port uint16
	at   time.Time
}

// peerStore keeps announced peers, one port per IP and info-hash. When
// full, new announces are dropped until old ones expire.
type peerStore struct {
	byHash map[ID]map[netip.Addr]stored
	total  int
}

func newPeerStore() *peerStore { return &peerStore{byHash: map[ID]map[netip.Addr]stored{}} }

func (s *peerStore) add(ih ID, ap netip.AddrPort, now time.Time) {
	peers := s.byHash[ih]
	ip := ap.Addr().Unmap()
	if _, known := peers[ip]; known {
		peers[ip] = stored{ap.Port(), now}
		return
	}
	if s.total >= maxStored || len(peers) >= maxPeersPerHash || peers == nil && len(s.byHash) >= maxHashes {
		return
	}
	if peers == nil {
		peers = map[netip.Addr]stored{}
		s.byHash[ih] = peers
	}
	peers[ip] = stored{ap.Port(), now}
	s.total++
}

// get returns up to n peers of one family for ih, in random order.
func (s *peerStore) get(ih ID, v6 bool, n int) []netip.AddrPort {
	var out []netip.AddrPort
	for ip, p := range s.byHash[ih] { // map order is random
		if len(out) == n {
			break
		}
		if ip.Is6() == v6 {
			out = append(out, netip.AddrPortFrom(ip, p.port))
		}
	}
	return out
}

func (s *peerStore) expire(now time.Time) {
	for ih, peers := range s.byHash {
		for ip, p := range peers {
			if now.Sub(p.at) > peerTTL {
				delete(peers, ip)
				s.total--
			}
		}
		if len(peers) == 0 {
			delete(s.byHash, ih)
		}
	}
}
