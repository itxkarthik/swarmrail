package portmap

import (
	"context"
	"errors"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The mapper maps both protocols, renews before the lease runs out, and
// deletes its mappings when stopped.
func TestMapperMapsRenewsAndDeletes(t *testing.T) {
	g := startFakeGateway(t, func(g *fakeGateway) { g.lifetime = 1 }) // renew every 500 ms
	m := New(Config{Port: 6881, UDP: true})
	m.gateway = func() (netip.Addr, error) { return g.addr().Addr(), nil }
	m.pmpPort = g.addr().Port()
	m.ssdp = netip.AddrPort{} // no UPnP
	if s := m.Status(); s.State != StateSearching {
		t.Fatalf("before Run: %+v", s)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { m.Run(ctx); close(done) }()

	waitFor(t, "mapping", func() bool { return m.Status().State == StateMapped })
	if s := m.Status(); s.Method != "PCP" || s.External != netip.AddrPortFrom(fakeExternal, 6881) || s.UDPPort != 6881 {
		t.Fatalf("status %+v", s)
	}
	if !g.held(6) || !g.held(17) {
		t.Fatal("TCP and UDP not both mapped")
	}
	waitFor(t, "renewal", func() bool { return g.addCount() >= 4 })
	cancel()
	<-done
	if g.held(6) || g.held(17) {
		t.Fatal("mappings left behind after Run returned")
	}
}

func TestMapperReportsNoGateway(t *testing.T) {
	m := New(Config{Port: 6881})
	m.gateway = func() (netip.Addr, error) { return netip.Addr{}, errors.New("no default route") }
	m.ssdp = netip.AddrPort{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { m.Run(ctx); close(done) }()
	waitFor(t, "failure", func() bool { return m.Status().State == StateFailed })
	cancel()
	<-done
}

func TestStatusString(t *testing.T) {
	for _, tc := range []struct {
		s    Status
		want string
	}{
		{Status{State: StateOff}, "off"},
		{Status{State: StateSearching}, "searching"},
		{Status{State: StateFailed}, "no router answered"},
		{Status{State: StateMapped, Method: "UPnP", External: netip.MustParseAddrPort("203.0.113.5:6881")}, "UPnP 203.0.113.5:6881"},
		{Status{State: StateMapped, Method: "UPnP", External: netip.AddrPortFrom(netip.Addr{}, 6881)}, "UPnP port 6881"},
	} {
		if got := tc.s.String(); got != tc.want {
			t.Errorf("%+v: %q, want %q", tc.s, got, tc.want)
		}
	}
}

func TestParseProcRoute(t *testing.T) {
	const table = `Iface	Destination	Gateway 	Flags	RefCnt	Use	Metric	Mask		MTU	Window	IRTT
wlan0	0010A8C0	00000000	0001	0	0	600	00FFFFFF	0	0	0
docker0	00000000	010011AC	0001	0	0	0	00000000	0	0	0
wlan0	00000000	0101A8C0	0003	0	0	600	00000000	0	0	0
`
	gw, err := parseProcRoute(strings.NewReader(table))
	if err != nil || gw != netip.MustParseAddr("192.168.1.1") {
		t.Fatalf("gateway %v, err %v", gw, err)
	}
	if _, err := parseProcRoute(strings.NewReader("Iface\tDestination\n")); err == nil {
		t.Fatal("found a gateway in a table without a default route")
	}
}

// fakeMethod maps on a pretend router: grant picks the external port for
// each request (nil grants the one asked).
type fakeMethod struct {
	label     string // name(): "UPnP" deletes by external port, others by internal
	mu        sync.Mutex
	refuseUDP bool
	grant     func(asked uint16) uint16
	asked     []uint16          // external port of each TCP request
	removed   []uint16          // external port of each remove
	open      map[string]uint16 // protocol -> external port mapped
}

func (f *fakeMethod) name() string { return f.label }

func (f *fakeMethod) add(_ context.Context, proto string, _, external uint16, _ time.Duration) (netip.AddrPort, time.Duration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if proto == "UDP" && f.refuseUDP {
		return netip.AddrPort{}, 0, errors.New("conflict")
	}
	if proto == "TCP" {
		f.asked = append(f.asked, external)
	}
	ext := external
	if f.grant != nil {
		ext = f.grant(external)
	}
	if old, ok := f.open[proto]; ok && old != ext && f.label == "UPnP" {
		f.open[proto+"-stale"] = old // the router keeps the old one until told
	}
	f.open[proto] = ext
	return netip.AddrPortFrom(fakeExternal, ext), 100 * time.Millisecond, nil
}

func (f *fakeMethod) remove(_ context.Context, proto string, _, external uint16) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, external)
	if f.label != "UPnP" { // by internal port: whatever is mapped goes
		delete(f.open, proto)
		return nil
	}
	for k, v := range f.open {
		if strings.HasPrefix(k, proto) && v == external {
			delete(f.open, k)
		}
	}
	return nil
}

func (f *fakeMethod) mapped() map[string]uint16 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.open)
}

func holdFor(t *testing.T, m *Mapper, f *fakeMethod, d time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return m.hold(ctx, f)
}

// A router that refuses UDP still gets the TCP mapping kept: TCP is what
// peers dial.
func TestHoldKeepsTCPWhenUDPRefused(t *testing.T) {
	m := New(Config{Port: 6881, UDP: true})
	f := &fakeMethod{label: "PCP", refuseUDP: true, open: map[string]uint16{}}
	type seen struct {
		mapped map[string]uint16
		status Status
	}
	during := make(chan seen, 1)
	go func() {
		time.Sleep(120 * time.Millisecond)
		during <- seen{f.mapped(), m.Status()}
	}()
	if err := holdFor(t, m, f, 200*time.Millisecond); err != nil {
		t.Fatalf("hold = %v", err)
	}
	if got := <-during; got.mapped["TCP"] != 6881 || got.status.State != StateMapped {
		t.Fatalf("while held: mappings %v, status %v", got.mapped, got.status)
	}
}

// A renewal asks for the external port it holds; if the router moves it
// anyway, the old mapping is removed, not left open for its lease.
func TestHoldRenewsSamePortAndRemovesMovedOne(t *testing.T) {
	m := New(Config{Port: 6881})
	granted := uint16(50000) // the router picks; later it moves the mapping
	f := &fakeMethod{label: "UPnP", open: map[string]uint16{}, grant: func(uint16) uint16 { return granted }}
	time.AfterFunc(120*time.Millisecond, func() { f.mu.Lock(); granted = 50001; f.mu.Unlock() })
	if err := holdFor(t, m, f, 300*time.Millisecond); err != nil {
		t.Fatalf("hold = %v", err)
	}
	f.mu.Lock()
	asked := slices.Clone(f.asked)
	f.mu.Unlock()
	if len(asked) < 3 || asked[0] != 6881 || asked[1] != 50000 {
		t.Fatalf("asked for %v, want 6881 then the held 50000", asked)
	}
	if left := f.mapped(); len(left) != 0 {
		t.Fatalf("left on the router: %v", left)
	}
}

// PCP and NAT-PMP replace a moved mapping themselves, and delete by
// internal port: deleting the old external port would delete the new one.
func TestHoldPCPMovedMappingNotDeleted(t *testing.T) {
	m := New(Config{Port: 6881})
	granted := uint16(50000)
	f := &fakeMethod{label: "PCP", open: map[string]uint16{}, grant: func(uint16) uint16 { return granted }}
	time.AfterFunc(120*time.Millisecond, func() { f.mu.Lock(); granted = 50001; f.mu.Unlock() })
	if err := holdFor(t, m, f, 300*time.Millisecond); err != nil {
		t.Fatalf("hold = %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Equal(f.removed, []uint16{50001}) {
		t.Fatalf("removes %v, want only the one at shutdown", f.removed)
	}
}
