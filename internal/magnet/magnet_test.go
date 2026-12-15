package magnet

import (
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const hexHash = "c12fe1c06bba254a9dc9f519b335aa7c1367a88a"

// b32Hash is the base32 of the same 20 bytes.
const b32Hash = "YEX6DQDLXISUVHOJ6UM3GNNKPQJWPKEK"

func TestParseInfoHash(t *testing.T) {
	want, err := Parse("magnet:?xt=urn:btih:" + hexHash)
	if err != nil {
		t.Fatal(err)
	}
	if want.InfoHash.String() != hexHash {
		t.Fatalf("hash = %s", want.InfoHash)
	}
	for _, uri := range []string{
		"magnet:?xt=urn:btih:" + strings.ToUpper(hexHash),
		"magnet:?xt=urn:btih:" + b32Hash,
		"magnet:?xt=urn:btih:" + strings.ToLower(b32Hash),
		"magnet:?xt=urn:btmh:1220" + strings.Repeat("ab", 32) + "&xt=urn:btih:" + hexHash,
	} {
		got, err := Parse(uri)
		if err != nil || got.InfoHash != want.InfoHash {
			t.Errorf("Parse(%q) = %s, %v; want %s", uri, got.InfoHash, err, hexHash)
		}
	}
}

func TestParseErrors(t *testing.T) {
	for _, tc := range []struct{ uri, want string }{
		{"magnet:?xt=urn:btmh:1220" + strings.Repeat("ab", 32), "v2 magnet links are not supported"},
		{"magnet:?dn=x", "no urn:btih"},
		{"magnet:?xt=urn:btih:abcd", "info hash"},
		{"http://example.com/?xt=urn:btih:" + hexHash, "not a magnet link"},
		{"magnet:?xt=urn:btih:" + strings.Repeat("z", 40), "info hash"},
	} {
		_, err := Parse(tc.uri)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Parse(%q) error = %v, want it to mention %q", tc.uri, err, tc.want)
		}
	}
}

func TestParseFields(t *testing.T) {
	uri := "magnet:?xt=urn:btih:" + hexHash +
		"&dn=My%20File+v2" +
		"&tr=udp%3A%2F%2Ft.example%3A80&tr=udp%3A%2F%2Ft.example%3A80" +
		"&tr=https%3A%2F%2Ft.example%2Fann%3Fpasskey%3Dab%26x%3D1" +
		"&ws=https%3A%2F%2Fws.example%2Ff" +
		"&x.pe=1.2.3.4:6881&x.pe=[::1]:5&x.pe=host.example:1&x.pe=1.2.3.4:0"
	got, err := Parse(uri)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "My File v2" {
		t.Errorf("Name = %q", got.Name)
	}
	if want := []string{"udp://t.example:80", "https://t.example/ann?passkey=ab&x=1"}; !reflect.DeepEqual(got.Trackers, want) {
		t.Errorf("Trackers = %q, want %q", got.Trackers, want)
	}
	if want := []string{"https://ws.example/f"}; !reflect.DeepEqual(got.WebSeeds, want) {
		t.Errorf("WebSeeds = %q, want %q", got.WebSeeds, want)
	}
	want := []netip.AddrPort{netip.MustParseAddrPort("1.2.3.4:6881"), netip.MustParseAddrPort("[::1]:5")}
	if !reflect.DeepEqual(got.Peers, want) {
		t.Errorf("Peers = %v, want %v", got.Peers, want)
	}
}

// Other clients accept links with a stray ';' or '%': only the broken
// parameter is lost, not the link.
func TestParseSkipsBrokenParameters(t *testing.T) {
	hash := "c12fe1c06bba254a9dc9f519b335aa7c1367a88a"
	for _, uri := range []string{
		"magnet:?xt=urn:btih:" + hash + "&tr=http://t/a?k=1;2",
		"magnet:?xt=urn:btih:" + hash + "&dn=100%&tr=udp://t:1",
	} {
		l, err := Parse(uri)
		if err != nil || l.InfoHash.String() != hash {
			t.Errorf("Parse(%q) = %v, %v", uri, l.InfoHash, err)
		}
	}
	if l, _ := Parse("magnet:?xt=urn:btih:" + hash + "&dn=100%&tr=udp://t:1"); len(l.Trackers) != 1 {
		t.Errorf("trackers = %v, want the good tr kept", l.Trackers)
	}
}

// x.pe addresses no peer can have are dropped; local ones stay, since the
// user chose the link and may mean a client on this machine or LAN.
func TestParseDropsImpossiblePeers(t *testing.T) {
	l, err := Parse("magnet:?xt=urn:btih:c12fe1c06bba254a9dc9f519b335aa7c1367a88a" +
		"&x.pe=224.0.0.1:1&x.pe=0.0.0.0:1&x.pe=[::]:1&x.pe=0.1.2.3:1&x.pe=240.0.0.1:1" +
		"&x.pe=127.0.0.1:6881&x.pe=192.168.1.5:6881")
	if err != nil {
		t.Fatal(err)
	}
	want := []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:6881"), netip.MustParseAddrPort("192.168.1.5:6881")}
	if !slices.Equal(l.Peers, want) {
		t.Fatalf("Peers = %v, want %v", l.Peers, want)
	}
}
