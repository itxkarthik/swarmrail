package peer

import (
	"bytes"
	"testing"
)

// FuzzReadMessage checks that framing and validation never panic on
// untrusted peer input and never allocate beyond MaxPeerMessageLength.
func FuzzReadMessage(f *testing.F) {
	for _, seed := range [][]byte{
		{0, 0, 0, 0},
		{0, 0, 0, 1, 1},
		{0, 0, 0, 5, 4, 0, 0, 0, 7},
		{0, 0, 0, 13, 6, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 64, 0},
		{0, 0, 0, 2, 5, 0xFF},
		{0xFF, 0xFF, 0xFF, 0xFF, 7},
	} {
		f.Add(seed, 8)
	}
	f.Fuzz(func(t *testing.T, data []byte, totalPieces int) {
		r := bytes.NewReader(data)
		for {
			msg, err := ReadMessage(r)
			if err != nil {
				return
			}
			if msg == nil {
				continue
			}
			if len(msg.Payload)+1 > MaxPeerMessageLength {
				t.Fatalf("accepted a %d-byte frame", len(msg.Payload)+1)
			}
			if ValidateMessage(msg, totalPieces) == nil && msg.ID == MsgBitfield && totalPieces >= 0 {
				_ = ParseBitfield(msg.Payload, min(totalPieces, 1<<16))
			}
		}
	})
}

// FuzzParseExtHandshake checks that a remote's extended handshake never
// panics and never yields out-of-range values.
func FuzzParseExtHandshake(f *testing.F) {
	for _, seed := range []string{
		"d1:md11:ut_metadatai1eee",
		"d1:md6:ut_pexi300ee13:metadata_sizei-1e1:pi70000ee",
		"d1:m99999999999999999999:",
		"d13:metadata_sizei9223372036854775808ee",
		"d1:md11:ut_metadatai-9223372036854775808eee",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		h, err := ParseExtHandshake(data)
		if err != nil {
			return
		}
		for name, id := range h.M {
			if id < 1 || id > 255 {
				t.Fatalf("m[%q] = %d", name, id)
			}
		}
		if h.MetadataSize < 0 {
			t.Fatalf("metadata_size = %d", h.MetadataSize)
		}
	})
}
