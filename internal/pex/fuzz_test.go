package pex

import "testing"

// FuzzDecode checks that untrusted ut_pex messages never panic and never
// yield more than MaxRead addresses.
func FuzzDecode(f *testing.F) {
	f.Add([]byte("d5:added6:\x7f\x00\x00\x01\x1a\xe1e"))
	f.Add([]byte("d5:added7:abcdefg6:added618:aaaaaaaaaaaaaaaaaae"))
	f.Add([]byte("d5:added99999999999999999999:e"))
	f.Fuzz(func(t *testing.T, data []byte) {
		addrs, err := Decode(data)
		if err == nil && len(addrs) > MaxRead {
			t.Fatalf("decoded %d addresses", len(addrs))
		}
	})
}
