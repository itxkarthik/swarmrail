package portmap

import (
	"bufio"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ssdpAddr is where UPnP devices listen for searches.
var ssdpAddr = netip.MustParseAddrPort("239.255.255.250:1900")

// Limits on what LAN devices send us.
const (
	ssdpWait        = 3 * time.Second // how long replies to a search are read
	maxSSDPReplies  = 16
	maxSSDPReply    = 2 << 10
	maxDescription  = 64 << 10
	maxSOAPResponse = 16 << 10
)

// wanServices are the services that map ports, the preferred first.
var wanServices = []string{
	"urn:schemas-upnp-org:service:WANIPConnection:2",
	"urn:schemas-upnp-org:service:WANIPConnection:1",
	"urn:schemas-upnp-org:service:WANPPPConnection:1",
}

// upnpClient talks to LAN devices only: never through a proxy, never
// following a redirect elsewhere.
var upnpClient = &http.Client{
	Timeout:       5 * time.Second,
	Transport:     &http.Transport{Proxy: nil, DisableKeepAlives: true, MaxResponseHeaderBytes: 8 << 10},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// upnp maps ports through a UPnP Internet Gateway Device's WAN service.
type upnp struct {
	control string     // the service's SOAP control URL
	service string     // its service type
	local   netip.Addr // our address on the device's network: the mapping's internal client
}

func (u *upnp) name() string { return "UPnP" }

// findUPnP searches for a gateway with SSDP at ssdp and returns the first
// one whose description has a WAN service, reading replies for wait.
func findUPnP(ctx context.Context, ssdp netip.AddrPort, wait time.Duration) (*upnp, error) {
	if !ssdp.IsValid() {
		return nil, errors.New("UPnP disabled")
	}
	conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	for _, st := range wanServices {
		msg := "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nST: " + st + "\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\n\r\n"
		if _, err := conn.WriteToUDPAddrPort([]byte(msg), ssdp); err != nil {
			return nil, err
		}
	}
	deadline := time.Now().Add(wait)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := conn.SetReadDeadline(deadline); err != nil {
		return nil, err
	}
	buf := make([]byte, maxSSDPReply+1)
	tried := map[string]bool{}
	lastErr := errors.New("no UPnP gateway answered")
	for range maxSSDPReplies {
		n, from, err := conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			break // the deadline: every reply has had its chance
		}
		location, err := ssdpLocation(buf[:n], from.Addr().Unmap())
		if err != nil {
			lastErr = err
			continue
		}
		if tried[location] {
			continue // one reply per search target
		}
		tried[location] = true
		u, err := probe(ctx, location)
		if err == nil {
			return u, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

// ssdpLocation returns the description URL of an SSDP reply from ip. The
// device must be on this network and may only point at itself.
func ssdpLocation(reply []byte, ip netip.Addr) (string, error) {
	if len(reply) > maxSSDPReply {
		return "", errors.New("SSDP reply too large")
	}
	if !ip.Is4() || !ip.IsPrivate() && !ip.IsLinkLocalUnicast() && !ip.IsLoopback() {
		return "", fmt.Errorf("SSDP reply from %v, not a LAN address", ip)
	}
	resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(reply)), nil)
	if err != nil {
		return "", err
	}
	resp.Body.Close()
	location := resp.Header.Get("Location")
	u, err := url.Parse(location)
	if err != nil {
		return "", err
	}
	if host, err := netip.ParseAddr(u.Hostname()); u.Scheme != "http" || u.User != nil || err != nil || host != ip {
		return "", fmt.Errorf("SSDP LOCATION %q is not on the replying device %v", location, ip)
	}
	return location, nil
}

type service struct {
	ServiceType string `xml:"serviceType"`
	ControlURL  string `xml:"controlURL"`
}

type device struct {
	Services []service `xml:"serviceList>service"`
	Devices  []device  `xml:"deviceList>device"`
}

// all returns the services of d and every device inside it.
func (d device) all(out []service) []service {
	out = append(out, d.Services...)
	for _, sub := range d.Devices {
		out = sub.all(out)
	}
	return out
}

// probe reads the device description at location and finds its WAN service.
func probe(ctx context.Context, location string) (*upnp, error) {
	base, err := url.Parse(location)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil {
		return nil, err
	}
	resp, err := upnpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("UPnP description: HTTP %s", resp.Status)
	}
	body, err := readCapped(resp.Body, maxDescription)
	if err != nil {
		return nil, err
	}
	var root struct {
		Device device `xml:"device"`
	}
	if err := xml.Unmarshal(body, &root); err != nil {
		return nil, fmt.Errorf("UPnP description: %w", err)
	}
	services := root.Device.all(nil)
	for _, want := range wanServices {
		for _, s := range services {
			if strings.TrimSpace(s.ServiceType) != want {
				continue
			}
			control, err := base.Parse(strings.TrimSpace(s.ControlURL))
			if err != nil || control.Scheme != "http" || control.Host != base.Host || control.User != nil {
				return nil, fmt.Errorf("UPnP controlURL %q leaves the device", s.ControlURL)
			}
			local, err := localAddrTo(base.Hostname())
			if err != nil {
				return nil, err
			}
			return &upnp{control: control.String(), service: want, local: local}, nil
		}
	}
	return nil, errors.New("UPnP device has no WAN connection service")
}

// localAddrTo is the address this machine sends from to host.
func localAddrTo(host string) (netip.Addr, error) {
	conn, err := net.Dial("udp4", net.JoinHostPort(host, "1900")) // UDP: sends nothing
	if err != nil {
		return netip.Addr{}, err
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).AddrPort().Addr().Unmap(), nil
}

func readCapped(r io.Reader, limit int) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(body) > limit {
		return nil, fmt.Errorf("UPnP reply exceeds %d bytes", limit)
	}
	return body, nil
}

// errPermanentOnly is UPnP error 725, OnlyPermanentLeasesSupported.
const errPermanentOnly = 725

type soapError struct{ code int }

func (e *soapError) Error() string { return fmt.Sprintf("UPnP error %d", e.code) }

func (u *upnp) add(ctx context.Context, proto string, internal, external uint16, lease time.Duration) (netip.AddrPort, time.Duration, error) {
	args := func(lease time.Duration) []string {
		return []string{
			"NewRemoteHost", "", "NewExternalPort", strconv.Itoa(int(external)), "NewProtocol", proto,
			"NewInternalPort", strconv.Itoa(int(internal)), "NewInternalClient", u.local.String(), "NewEnabled", "1",
			"NewPortMappingDescription", "SwarmRail", "NewLeaseDuration", strconv.Itoa(int(lease / time.Second)),
		}
	}
	if strings.HasSuffix(u.service, ":2") {
		// IGD v2: the device picks another external port if this one is taken.
		f, err := u.call(ctx, "AddAnyPortMapping", args(lease)...)
		if err != nil {
			return netip.AddrPort{}, 0, err
		}
		n, err := strconv.ParseUint(f["NewReservedPort"], 10, 16)
		if err != nil || n == 0 {
			return netip.AddrPort{}, 0, fmt.Errorf("UPnP reserved port %q", f["NewReservedPort"])
		}
		external = uint16(n)
	} else {
		_, err := u.call(ctx, "AddPortMapping", args(lease)...)
		var se *soapError
		if errors.As(err, &se) && se.code == errPermanentOnly {
			lease = 0 // deleted at shutdown instead
			_, err = u.call(ctx, "AddPortMapping", args(0)...)
		}
		if err != nil {
			return netip.AddrPort{}, 0, err
		}
	}
	var ip netip.Addr // best effort: the mapping stands without it
	if f, err := u.call(ctx, "GetExternalIPAddress"); err == nil {
		if a, err := netip.ParseAddr(f["NewExternalIPAddress"]); err == nil && a.Is4() {
			ip = a
		}
	}
	return netip.AddrPortFrom(ip, external), lease, nil
}

func (u *upnp) remove(ctx context.Context, proto string, _, external uint16) error {
	_, err := u.call(ctx, "DeletePortMapping", "NewRemoteHost", "", "NewExternalPort", strconv.Itoa(int(external)), "NewProtocol", proto)
	return err
}

// call invokes a SOAP action with name, value argument pairs and returns
// the reply's fields by element name.
func (u *upnp) call(ctx context.Context, action string, args ...string) (map[string]string, error) {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><u:`)
	b.WriteString(action + ` xmlns:u="` + u.service + `">`)
	for i := 0; i+1 < len(args); i += 2 {
		b.WriteString("<" + args[i] + ">")
		_ = xml.EscapeText(&b, []byte(args[i+1]))
		b.WriteString("</" + args[i] + ">")
	}
	b.WriteString("</u:" + action + "></s:Body></s:Envelope>")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.control, strings.NewReader(b.String()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", `text/xml; charset="utf-8"`)
	req.Header.Set("SOAPAction", `"`+u.service+"#"+action+`"`)
	resp, err := upnpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := readCapped(resp.Body, maxSOAPResponse)
	if err != nil {
		return nil, err
	}
	fields := soapFields(body)
	switch {
	case resp.StatusCode == http.StatusOK:
		return fields, nil
	case fields["errorCode"] != "":
		code, _ := strconv.Atoi(fields["errorCode"])
		return nil, &soapError{code: code}
	}
	return nil, fmt.Errorf("UPnP %s: HTTP %s", action, resp.Status)
}

// soapFields maps each leaf element's local name to its text.
func soapFields(body []byte) map[string]string {
	fields := map[string]string{}
	d := xml.NewDecoder(bytes.NewReader(body))
	name := ""
	for {
		tok, err := d.Token()
		if err != nil {
			return fields
		}
		switch t := tok.(type) {
		case xml.StartElement:
			name = t.Name.Local
		case xml.CharData:
			if name != "" {
				fields[name] += strings.TrimSpace(string(t))
			}
		case xml.EndElement:
			name = ""
		}
	}
}
