package portmap

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeIGD is an Internet Gateway Device: its description and a
// WANIPConnection control URL served over HTTP.
type fakeIGD struct {
	srv       *httptest.Server
	service   string // e.g. urn:schemas-upnp-org:service:WANIPConnection:1
	control   string // controlURL as the description gives it
	permanent bool   // refuse leases other than 0 with error 725

	mu       sync.Mutex
	mappings map[string]string // protocol -> lease
}

func startFakeIGD(t *testing.T, configure func(*fakeIGD)) *fakeIGD {
	t.Helper()
	d := &fakeIGD{service: "urn:schemas-upnp-org:service:WANIPConnection:1", control: "/ctl", mappings: map[string]string{}}
	if configure != nil {
		configure(d)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/desc.xml", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `<?xml version="1.0"?><root xmlns="urn:schemas-upnp-org:device-1-0"><device>
<deviceType>urn:schemas-upnp-org:device:InternetGatewayDevice:1</deviceType>
<deviceList><device><deviceType>urn:schemas-upnp-org:device:WANDevice:1</deviceType>
<deviceList><device><deviceType>urn:schemas-upnp-org:device:WANConnectionDevice:1</deviceType>
<serviceList><service><serviceType>%s</serviceType><controlURL>%s</controlURL></service></serviceList>
</device></deviceList></device></deviceList></device></root>`, d.service, d.control)
	})
	mux.HandleFunc("/ctl", d.soap)
	d.srv = httptest.NewServer(mux)
	t.Cleanup(d.srv.Close)
	return d
}

func (d *fakeIGD) soap(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	action := r.Header.Get("SOAPAction")
	field := func(name string) string {
		s := string(body)
		i := strings.Index(s, "<"+name+">")
		j := strings.Index(s, "</"+name+">")
		if i < 0 || j < i {
			return ""
		}
		return s[i+len(name)+2 : j]
	}
	fail := func(code int) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprintf(w, `<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body><s:Fault><detail><UPnPError xmlns="urn:schemas-upnp-org:control-1-0"><errorCode>%d</errorCode></UPnPError></detail></s:Fault></s:Body></s:Envelope>`, code)
	}
	reply := func(inner string) {
		fmt.Fprintf(w, `<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>%s</s:Body></s:Envelope>`, inner)
	}
	if !strings.HasPrefix(action, `"`+d.service+"#") {
		fail(401)
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	switch strings.TrimSuffix(strings.TrimPrefix(action, `"`+d.service+"#"), `"`) {
	case "AddPortMapping":
		if d.permanent && field("NewLeaseDuration") != "0" {
			fail(725)
			return
		}
		if field("NewInternalClient") != "127.0.0.1" || field("NewInternalPort") != field("NewExternalPort") {
			fail(402)
			return
		}
		d.mappings[field("NewProtocol")] = field("NewLeaseDuration")
		reply(`<u:AddPortMappingResponse xmlns:u="` + d.service + `"/>`)
	case "AddAnyPortMapping":
		d.mappings[field("NewProtocol")] = field("NewLeaseDuration")
		reply(`<u:AddAnyPortMappingResponse xmlns:u="` + d.service + `"><NewReservedPort>16881</NewReservedPort></u:AddAnyPortMappingResponse>`)
	case "GetExternalIPAddress":
		reply(`<u:GetExternalIPAddressResponse xmlns:u="` + d.service + `"><NewExternalIPAddress>203.0.113.5</NewExternalIPAddress></u:GetExternalIPAddressResponse>`)
	case "DeletePortMapping":
		delete(d.mappings, field("NewProtocol"))
		reply(`<u:DeletePortMappingResponse xmlns:u="` + d.service + `"/>`)
	default:
		fail(401)
	}
}

func (d *fakeIGD) lease(proto string) (string, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	l, ok := d.mappings[proto]
	return l, ok
}

// startSSDP answers every M-SEARCH with location, from 127.0.0.1.
func startSSDP(t *testing.T, location string) netip.AddrPort {
	t.Helper()
	return startSSDPOn(t, "127.0.0.1", location)
}

func startSSDPOn(t *testing.T, ip, location string) netip.AddrPort {
	t.Helper()
	conn, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(netip.AddrPortFrom(netip.MustParseAddr(ip), 0)))
	if err != nil {
		t.Skipf("cannot listen on %s: %v", ip, err)
	}
	t.Cleanup(func() { conn.Close() })
	go func() {
		buf := make([]byte, 2048)
		for {
			n, from, err := conn.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			if !strings.HasPrefix(string(buf[:n]), "M-SEARCH * HTTP/1.1\r\n") {
				continue
			}
			resp := "HTTP/1.1 200 OK\r\nCACHE-CONTROL: max-age=120\r\nST: urn:schemas-upnp-org:service:WANIPConnection:1\r\nLOCATION: " + location + "\r\n\r\n"
			_, _ = conn.WriteToUDPAddrPort([]byte(resp), from)
		}
	}()
	return conn.LocalAddr().(*net.UDPAddr).AddrPort()
}

func TestUPnPMapsAndDeletes(t *testing.T) {
	d := startFakeIGD(t, nil)
	u, err := findUPnP(ctxFor(t), startSSDP(t, d.srv.URL+"/desc.xml"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ext, life, err := u.add(ctxFor(t), "TCP", 6881, 6881, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if ext != netip.AddrPortFrom(fakeExternal, 6881) || life != time.Hour {
		t.Fatalf("mapped %v for %v", ext, life)
	}
	if lease, ok := d.lease("TCP"); !ok || lease != "3600" {
		t.Fatalf("lease %q, held %v", lease, ok)
	}
	if err := u.remove(ctxFor(t), "TCP", 6881, 6881); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.lease("TCP"); ok {
		t.Fatal("mapping not deleted")
	}
}

// IGD v1 routers may only take permanent mappings (error 725): we map
// with lease 0 and still delete it at shutdown.
func TestUPnPPermanentOnly(t *testing.T) {
	d := startFakeIGD(t, func(d *fakeIGD) { d.permanent = true })
	u, err := findUPnP(ctxFor(t), startSSDP(t, d.srv.URL+"/desc.xml"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, life, err := u.add(ctxFor(t), "UDP", 6881, 6881, time.Hour); err != nil || life != 0 {
		t.Fatalf("life %v, err %v", life, err)
	}
	if lease, ok := d.lease("UDP"); !ok || lease != "0" {
		t.Fatalf("lease %q, held %v", lease, ok)
	}
}

// IGD v2 picks the external port itself (AddAnyPortMapping).
func TestUPnPv2TakesReservedPort(t *testing.T) {
	d := startFakeIGD(t, func(d *fakeIGD) { d.service = "urn:schemas-upnp-org:service:WANIPConnection:2" })
	u, err := findUPnP(ctxFor(t), startSSDP(t, d.srv.URL+"/desc.xml"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ext, _, err := u.add(ctxFor(t), "TCP", 6881, 6881, time.Hour)
	if err != nil || ext.Port() != 16881 {
		t.Fatalf("mapped %v, err %v", ext, err)
	}
}

// Whoever answers SSDP may only point us at itself: a LOCATION on another
// host, or a controlURL moving us to another host or port, is refused, so
// a LAN device cannot steer our HTTP requests elsewhere. Every target here
// is a working gateway, so only these rules can refuse it.
func TestUPnPRefusesForeignURLs(t *testing.T) {
	d := startFakeIGD(t, nil)
	port := d.srv.Listener.Addr().(*net.TCPAddr).Port
	for _, location := range []string{
		fmt.Sprintf("http://localhost:%d/desc.xml", port),
		strings.Replace(d.srv.URL, "http://", "http://user@", 1) + "/desc.xml",
		strings.Replace(d.srv.URL, "http://", "https://", 1) + "/desc.xml",
	} {
		if _, err := findUPnP(ctxFor(t), startSSDP(t, location), 300*time.Millisecond); err == nil {
			t.Errorf("LOCATION %s accepted", location)
		}
	}
	t.Run("location on another host", func(t *testing.T) {
		if _, err := findUPnP(ctxFor(t), startSSDPOn(t, "127.0.0.2", d.srv.URL+"/desc.xml"), 300*time.Millisecond); err == nil {
			t.Error("a reply from 127.0.0.2 sent us to 127.0.0.1")
		}
	})
	other := startFakeIGD(t, nil)
	for _, control := range []string{other.srv.URL + "/ctl", strings.Replace(other.srv.URL, "http://", "//", 1) + "/ctl"} {
		d := startFakeIGD(t, func(d *fakeIGD) { d.control = control })
		if _, err := findUPnP(ctxFor(t), startSSDP(t, d.srv.URL+"/desc.xml"), 300*time.Millisecond); err == nil {
			t.Errorf("controlURL %s accepted", control)
		}
	}
}
