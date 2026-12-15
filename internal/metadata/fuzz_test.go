package metadata

import "testing"

// FuzzDecodeMsg checks that untrusted ut_metadata messages never panic and
// never pass with out-of-range fields.
func FuzzDecodeMsg(f *testing.F) {
	for _, seed := range []string{
		"d8:msg_typei1e5:piecei0e10:total_sizei5eeabcde",
		"d8:msg_typei0e5:piecei9223372036854775808ee",
		"d8:msg_typei0e5:piece99999999999999999999:",
		"d8:msg_typei2e5:piecei-9223372036854775808ee",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := DecodeMsg(data)
		if err != nil {
			return
		}
		if m.Type < 0 || m.Type > 2 || m.Piece < 0 || m.TotalSize < 0 || m.TotalSize > MaxSize {
			t.Fatalf("accepted %+v", m)
		}
	})
}
