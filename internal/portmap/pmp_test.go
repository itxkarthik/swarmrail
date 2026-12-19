package portmap

import (
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

var fakeExternal = netip.MustParseAddr("203.0.113.5")

// fakeGateway answers PCP (RFC 6887) MAP requests, or only NAT-PMP
// (RFC 6886) when natpmpOnly is set, from 127.0.0.1.
type fakeGateway struct {
	conn       *net.UDPConn
	natpmpOnly bool
	lifetime   uint32 // granted; 0 grants what was asked
	strayFirst bool   // send a reply with a wrong nonce before each real one

	mu       sync.Mutex
	mappings map[byte]uint16 // protocol (6 TCP, 17 UDP) -> internal port
	adds     int
}

func startFakeGateway(t *testing.T, configure func(*fakeGateway)) *fakeGateway {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	g := &fakeGateway{conn: conn, mappings: map[byte]uint16{}}
	if configure != nil {
		configure(g)
	}
	t.Cleanup(func() { conn.Close() })
	go g.serve()
	return g
}

func (g *fakeGateway) addr() netip.AddrPort { return g.conn.LocalAddr().(*net.UDPAddr).AddrPort() }

func (g *fakeGateway) held(proto byte) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.mappings[proto]
	return ok
}

func (g *fakeGateway) addCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.adds
}

func (g *fakeGateway) record(proto byte, internal uint16, lifetime uint32) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if lifetime == 0 {
		delete(g.mappings, proto)
		return
	}
	g.mappings[proto] = internal
	g.adds++
}

func (g *fakeGateway) grant(asked uint32) uint32 {
	if g.lifetime != 0 && asked != 0 {
		return g.lifetime
	}
	return asked
}

func (g *fakeGateway) serve() {
	buf := make([]byte, 1100)
	for {
		n, from, err := g.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			return
		}
		req := buf[:n]
		var resp []byte
		switch {
		case n >= 2 && req[0] == 2 && !g.natpmpOnly && n == 60 && req[1] == 1:
			lifetime := g.grant(binary.BigEndian.Uint32(req[4:8]))
			g.record(req[36], binary.BigEndian.Uint16(req[40:42]), lifetime)
			resp = make([]byte, 60)
			resp[0], resp[1] = 2, 0x81
			binary.BigEndian.PutUint32(resp[4:8], lifetime)
			copy(resp[24:44], req[24:44]) // nonce, protocol, internal and suggested external port
			ext := fakeExternal.As16()
			ext[10], ext[11] = 0xff, 0xff
			copy(resp[44:60], ext[:])
			if g.strayFirst {
				stray := append([]byte(nil), resp...)
				stray[24] ^= 0xff
				_, _ = g.conn.WriteToUDPAddrPort(stray, from)
			}
		case n >= 2 && req[0] != 0:
			// RFC 6886 §3.5: a NAT-PMP gateway answers other versions with
			// result 1, Unsupported Version.
			resp = []byte{0, 128 + req[1], 0, 1, 0, 0, 0, 0}
		case n == 2 && req[1] == 0:
			resp = make([]byte, 12)
			resp[1] = 128
			copy(resp[8:12], fakeExternal.AsSlice())
		case n == 12 && (req[1] == 1 || req[1] == 2):
			lifetime := g.grant(binary.BigEndian.Uint32(req[8:12]))
			proto := byte(17)
			if req[1] == 2 {
				proto = 6
			}
			g.record(proto, binary.BigEndian.Uint16(req[4:6]), lifetime)
			resp = make([]byte, 16)
			resp[1] = 128 + req[1]
			copy(resp[8:12], req[4:8]) // internal port, external port = the one suggested
			binary.BigEndian.PutUint32(resp[12:16], lifetime)
		default:
			continue
		}
		_, _ = g.conn.WriteToUDPAddrPort(resp, from)
	}
}

func ctxFor(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestPCPMapsAndDeletes(t *testing.T) {
	g := startFakeGateway(t, func(g *fakeGateway) { g.lifetime = 600; g.strayFirst = true })
	p := newPMP(g.addr(), loadKey("", nil))
	ext, life, err := p.add(ctxFor(t), "TCP", 6881, 6881, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if ext != netip.AddrPortFrom(fakeExternal, 6881) || life != 10*time.Minute || p.name() != "PCP" {
		t.Fatalf("mapped %v for %v by %s", ext, life, p.name())
	}
	if !g.held(6) {
		t.Fatal("gateway holds no TCP mapping")
	}
	if err := p.remove(ctxFor(t), "TCP", 6881, ext.Port()); err != nil {
		t.Fatal(err)
	}
	if g.held(6) {
		t.Fatal("mapping not deleted")
	}
}

// A NAT-PMP-only gateway answers PCP with "unsupported version": we then
// speak NAT-PMP to it.
func TestNATPMPFallback(t *testing.T) {
	g := startFakeGateway(t, func(g *fakeGateway) { g.natpmpOnly = true })
	p := newPMP(g.addr(), loadKey("", nil))
	ext, life, err := p.add(ctxFor(t), "UDP", 6881, 6881, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if ext != netip.AddrPortFrom(fakeExternal, 6881) || life != time.Hour || p.name() != "NAT-PMP" {
		t.Fatalf("mapped %v for %v by %s", ext, life, p.name())
	}
	if err := p.remove(ctxFor(t), "UDP", 6881, 6881); err != nil || g.held(17) {
		t.Fatalf("remove: err %v, still held %v", err, g.held(17))
	}
}

func TestPMPNoGateway(t *testing.T) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	silent := conn.LocalAddr().(*net.UDPAddr).AddrPort() // reads nothing, answers nothing
	defer conn.Close()
	start := time.Now()
	if _, _, err := newPMP(silent, loadKey("", nil)).add(ctxFor(t), "TCP", 6881, 6881, time.Hour); err == nil {
		t.Fatal("mapped through a silent gateway")
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("gave up after %v, want under %v", took, 5*time.Second)
	}
}

// A restarted process reads the same secret, so it derives the same PCP
// nonce and can renew or delete the mapping it left (RFC 6887 refuses
// another nonce). Without the secret the nonce cannot be guessed.
func TestPCPNonceSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "swarmrail", "pcp.key")
	gw := netip.MustParseAddrPort("192.0.2.1:5351")
	first := newPMP(gw, loadKey(path, nil))
	again := newPMP(gw, loadKey(path, nil))
	if first.nonce("TCP", 6881) != again.nonce("TCP", 6881) {
		t.Fatal("restart changed the nonce")
	}
	if first.nonce("TCP", 6881) == first.nonce("UDP", 6881) {
		t.Fatal("TCP and UDP share a nonce")
	}
	if other := newPMP(gw, loadKey(filepath.Join(t.TempDir(), "k"), nil)); other.nonce("TCP", 6881) == first.nonce("TCP", 6881) {
		t.Fatal("another secret gave the same nonce")
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("secret file: %v, %v", fi, err)
	}
}
