package utp

import (
	"bytes"
	"testing"
)

func samePacket(a, b packet) bool {
	return a.h == b.h && bytes.Equal(a.sack, b.sack) && (a.sack == nil) == (b.sack == nil) && bytes.Equal(a.payload, b.payload)
}

func TestRoundTrip(t *testing.T) {
	for typ := uint8(stData); typ <= stSyn; typ++ {
		for _, sack := range [][]byte{nil, {0x81, 0, 0, 0x40}} {
			p := packet{
				h:    header{typ: typ, connID: 0xbeef, tsMicro: 1, tsDiff: 2, wnd: 1 << 20, seq: 0xfffe, ack: 7},
				sack: sack, payload: []byte("data"),
			}
			got, err := parse(p.append(nil))
			if err != nil || !samePacket(got, p) {
				t.Fatalf("type %d sack %x: got %+v, %v", typ, sack, got, err)
			}
		}
	}
}

// raw builds a datagram: a header of type typ and version ver with the
// extension chain exts (each: type, then its bytes) and payload.
func raw(typ, ver uint8, exts [][]byte, payload []byte) []byte {
	b := make([]byte, headerLen)
	b[0] = typ<<4 | ver
	if len(exts) > 0 {
		b[1] = exts[0][0]
	}
	for i, e := range exts {
		next := byte(0)
		if i+1 < len(exts) {
			next = exts[i+1][0]
		}
		b = append(b, next, byte(len(e)-1))
		b = append(b, e[1:]...)
	}
	return append(b, payload...)
}

func TestValidRejects(t *testing.T) {
	sack := []byte{1, 0, 0, 0, 1}
	if !Valid(raw(stSyn, 1, nil, nil)) || !Valid(raw(stData, 1, [][]byte{sack}, []byte("x"))) {
		t.Fatal("rejects good packets")
	}
	nine := make([][]byte, 9)
	for i := range nine {
		nine[i] = []byte{2, 0}
	}
	past := raw(stState, 1, nil, nil)
	past[1] = 1
	past = append(past, 0, 8, 1, 2) // claims 8 bytes, has 2
	for name, b := range map[string][]byte{
		"short":        make([]byte, 19),
		"version 0":    raw(stData, 0, nil, nil),
		"version 2":    raw(stData, 2, nil, nil),
		"type 5":       raw(5, 1, nil, nil),
		"past the end": past,
		"9 extensions": raw(stState, 1, nine, nil),
		"1501 bytes":   raw(stData, 1, nil, make([]byte, maxRecv+1-headerLen)),
	} {
		if Valid(b) {
			t.Errorf("%s: accepted", name)
		}
	}
	if !Valid(raw(stData, 1, [][]byte{{9, 1, 2}}, nil)) {
		t.Error("an unknown extension must be skipped, not refused")
	}
	if !Valid(raw(stData, 1, nil, make([]byte, maxRecv-headerLen))) {
		t.Error("1500 bytes refused")
	}
}

func TestSeqLess(t *testing.T) {
	for _, c := range []struct {
		a, b uint16
		want bool
	}{
		{1, 2, true}, {2, 1, false}, {1, 1, false},
		{0xffff, 0x0000, true}, {0x0000, 0xffff, false}, // wraparound
		{0, 0x7fff, true}, {0, 0x8001, false}, // half the space away is "before"
	} {
		if got := seqLess(c.a, c.b); got != c.want {
			t.Errorf("seqLess(%#x, %#x) = %v", c.a, c.b, got)
		}
	}
}

func FuzzPacket(f *testing.F) {
	f.Add(raw(stSyn, 1, nil, nil))
	f.Add(raw(stData, 1, [][]byte{{1, 0, 0, 0, 1}, {9, 7}}, []byte("payload")))
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := parse(b)
		if err != nil {
			return
		}
		again, err := parse(p.append(nil))
		if err != nil || !samePacket(again, p) {
			t.Fatalf("re-encoded %+v as %+v (%v)", p, again, err)
		}
	})
}

// libtorrent (qBittorrent, Deluge) cuts the SACK bitmask to the bytes it
// needs, not to the multiple of four BEP 29 asks for.
func TestSackOfAnyLength(t *testing.T) {
	for _, n := range []int{1, 3, 66} {
		sack := bytes.Repeat([]byte{0x40}, n)
		p, err := parse(raw(stData, 1, [][]byte{append([]byte{extSack}, sack...)}, []byte("x")))
		if err != nil || !bytes.Equal(p.sack, sack) || string(p.payload) != "x" {
			t.Errorf("%d bytes: sack %x, payload %q, %v", n, p.sack, p.payload, err)
		}
	}
}
