package magnet

import "testing"

// FuzzParse checks that untrusted links never panic.
func FuzzParse(f *testing.F) {
	f.Add("magnet:?xt=urn:btih:c12fe1c06bba254a9dc9f519b335aa7c1367a88a&tr=udp%3A%2F%2Fa%3A1&x.pe=[::1]:5")
	f.Add("magnet:?xt=urn:btih:YEX6DQDLXISUVHOJ6UM3GNNKPQJWPKEK&dn=%ZZ")
	f.Add("magnet:")
	f.Fuzz(func(t *testing.T, uri string) {
		l, err := Parse(uri)
		if err == nil && l.InfoHash == [20]byte{} && len(uri) < 20 {
			t.Fatalf("Parse(%q) accepted without an info hash", uri)
		}
	})
}
