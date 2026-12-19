package portmap

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// pmpPort is where gateways listen for PCP and NAT-PMP.
const pmpPort = 5351

// pmpTries caps the resends: RFC 6886 §3.1 goes on for 9 (about a minute)
// before giving up, but a gateway that is silent for 4 is not answering.
const pmpTries = 4

var errNoReply = errors.New("gateway did not answer")

// pmp maps ports with PCP (RFC 6887), or with NAT-PMP (RFC 6886) once the
// gateway turns out to speak only that.
type pmp struct {
	gw     netip.AddrPort
	natpmp bool
	key    []byte // PCP nonces derive from it: see nonce
}

func newPMP(gw netip.AddrPort, key []byte) *pmp { return &pmp{gw: gw, key: key} }

// nonce is the PCP mapping nonce for proto and the internal port. RFC 6887
// renews or deletes a mapping only under the nonce that made it, so it is
// derived from a secret kept on disk: a restarted process can still reach
// the mapping it left, and no one without the secret can.
func (p *pmp) nonce(proto string, internal uint16) [12]byte {
	h := hmac.New(sha256.New, p.key)
	fmt.Fprintf(h, "%s|%s|%d", p.gw, proto, internal)
	var n [12]byte
	copy(n[:], h.Sum(nil))
	return n
}

const keySize = 32

// loadKey reads the secret at path, or makes one and saves it there. With
// no path, or when the file cannot be written, the secret lasts only as
// long as the process.
func loadKey(path string, log *slog.Logger) []byte {
	if b, err := os.ReadFile(path); err == nil && len(b) == keySize {
		return b
	}
	key := make([]byte, keySize)
	_, _ = rand.Read(key)
	if path == "" {
		return key
	}
	err := os.MkdirAll(filepath.Dir(path), 0o700)
	if err == nil {
		err = os.WriteFile(path+".tmp", key, 0o600)
	}
	if err == nil {
		err = os.Rename(path+".tmp", path)
	}
	if err != nil && log != nil {
		log.Debug("could not save the PCP secret", "err", err)
	}
	return key
}

func (p *pmp) name() string {
	if p.natpmp {
		return "NAT-PMP"
	}
	return "PCP"
}

func (p *pmp) add(ctx context.Context, proto string, internal, external uint16, lease time.Duration) (netip.AddrPort, time.Duration, error) {
	return p.request(ctx, proto, internal, external, uint32(lease/time.Second))
}

func (p *pmp) remove(ctx context.Context, proto string, internal, external uint16) error {
	_, _, err := p.request(ctx, proto, internal, external, 0)
	return err
}

// request maps internal to external for lifetime seconds; lifetime 0
// deletes the mapping of internal.
func (p *pmp) request(ctx context.Context, proto string, internal, external uint16, lifetime uint32) (netip.AddrPort, time.Duration, error) {
	conn, err := net.DialUDP("udp4", nil, net.UDPAddrFromAddrPort(p.gw))
	if err != nil {
		return netip.AddrPort{}, 0, err
	}
	defer conn.Close() // connected: the kernel drops datagrams from anyone but the gateway
	if !p.natpmp {
		ext, life, err := p.pcp(ctx, conn, proto, internal, external, lifetime)
		if !errors.Is(err, errNATPMPOnly) {
			return ext, life, err
		}
		p.natpmp = true
	}
	return natpmp(ctx, conn, proto, internal, external, lifetime)
}

var errNATPMPOnly = errors.New("gateway speaks only NAT-PMP")

func protoNumber(proto string) byte {
	if proto == "UDP" {
		return 17
	}
	return 6
}

// pcp sends a PCP MAP request (RFC 6887 §11.1).
func (p *pmp) pcp(ctx context.Context, conn *net.UDPConn, proto string, internal, external uint16, lifetime uint32) (netip.AddrPort, time.Duration, error) {
	nonce := p.nonce(proto, internal)
	local := conn.LocalAddr().(*net.UDPAddr).AddrPort().Addr().Unmap()
	req := make([]byte, 60)
	req[0], req[1] = 2, 1 // version 2, MAP
	binary.BigEndian.PutUint32(req[4:8], lifetime)
	client := local.As16() // IPv4-mapped, as RFC 6887 §5 wants
	copy(req[8:24], client[:])
	copy(req[24:36], nonce[:])
	req[36] = protoNumber(proto)
	binary.BigEndian.PutUint16(req[40:42], internal)
	binary.BigEndian.PutUint16(req[42:44], external)
	req[54], req[55] = 0xff, 0xff // suggested external address ::ffff:0.0.0.0: any IPv4

	resp, err := exchange(ctx, conn, req, func(b []byte) bool {
		if len(b) >= 4 && b[0] == 0 {
			return true // a NAT-PMP gateway refusing version 2
		}
		return len(b) >= 60 && b[0] == 2 && b[1] == 0x81 &&
			bytes.Equal(b[24:36], nonce[:]) && b[36] == req[36] && bytes.Equal(b[40:42], req[40:42])
	})
	if err != nil {
		return netip.AddrPort{}, 0, err
	}
	if resp[0] == 0 || resp[3] == 1 { // RFC 6887 §9: 1 is UNSUPP_VERSION
		return netip.AddrPort{}, 0, errNATPMPOnly
	}
	if resp[3] != 0 {
		return netip.AddrPort{}, 0, fmt.Errorf("PCP result code %d", resp[3])
	}
	ip := netip.AddrFrom16([16]byte(resp[44:60])).Unmap()
	if !ip.Is4() || ip.IsUnspecified() {
		ip = netip.Addr{}
	}
	ext := netip.AddrPortFrom(ip, binary.BigEndian.Uint16(resp[42:44]))
	return ext, time.Duration(binary.BigEndian.Uint32(resp[4:8])) * time.Second, nil
}

// natpmp asks for the external address and sends a mapping request
// (RFC 6886 §3.2, §3.3).
func natpmp(ctx context.Context, conn *net.UDPConn, proto string, internal, external uint16, lifetime uint32) (netip.AddrPort, time.Duration, error) {
	op := byte(2) // TCP
	if proto == "UDP" {
		op = 1
	}
	req := make([]byte, 12)
	req[1] = op
	binary.BigEndian.PutUint16(req[4:6], internal)
	if lifetime != 0 {
		binary.BigEndian.PutUint16(req[6:8], external)
	}
	binary.BigEndian.PutUint32(req[8:12], lifetime)
	resp, err := exchange(ctx, conn, req, func(b []byte) bool {
		return len(b) >= 16 && b[0] == 0 && b[1] == 128+op && bytes.Equal(b[8:10], req[4:6]) ||
			len(b) >= 4 && b[0] == 0 && b[1] == 128+op && b[2]|b[3] != 0 // errors may be short
	})
	if err != nil {
		return netip.AddrPort{}, 0, err
	}
	if code := binary.BigEndian.Uint16(resp[2:4]); code != 0 {
		return netip.AddrPort{}, 0, fmt.Errorf("NAT-PMP result code %d", code)
	}
	port, life := binary.BigEndian.Uint16(resp[10:12]), binary.BigEndian.Uint32(resp[12:16])
	if lifetime == 0 {
		return netip.AddrPort{}, 0, nil
	}
	var ip netip.Addr // best effort: the mapping stands without it
	if addr, err := exchange(ctx, conn, []byte{0, 0}, func(b []byte) bool {
		return len(b) >= 12 && b[0] == 0 && b[1] == 128 && b[2] == 0 && b[3] == 0
	}); err == nil {
		ip = netip.AddrFrom4([4]byte(addr[8:12]))
	}
	return netip.AddrPortFrom(ip, port), time.Duration(life) * time.Second, nil
}

// exchange sends req and returns the first reply that ok accepts, sending
// again after 250 ms, then 500 ms, ... (RFC 6886 §3.1), pmpTries times.
func exchange(ctx context.Context, conn *net.UDPConn, req []byte, ok func([]byte) bool) ([]byte, error) {
	buf := make([]byte, 1100) // the largest PCP message (RFC 6887 §7)
	wait := 250 * time.Millisecond
	for range pmpTries {
		if _, err := conn.Write(req); err != nil {
			return nil, err
		}
		deadline := time.Now().Add(wait)
		if d, has := ctx.Deadline(); has && d.Before(deadline) {
			deadline = d
		}
		if err := conn.SetReadDeadline(deadline); err != nil {
			return nil, err
		}
		for {
			n, err := conn.Read(buf)
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				break
			}
			if err != nil {
				return nil, err // e.g. ICMP port unreachable: nothing listens
			}
			if ok(buf[:n]) {
				return slices.Clone(buf[:n]), nil
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		wait *= 2
	}
	return nil, errNoReply
}
