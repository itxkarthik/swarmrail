package metadata

import (
	"bytes"
	"testing"
)

func TestMsgRoundTrip(t *testing.T) {
	for _, m := range []Msg{
		{Type: MsgRequest, Piece: 3},
		{Type: MsgReject, Piece: 0},
		{Type: MsgData, Piece: 1, TotalSize: 20000, Data: []byte("block")},
	} {
		got, err := DecodeMsg(EncodeMsg(m))
		if err != nil {
			t.Fatalf("DecodeMsg(EncodeMsg(%+v)) = %v", m, err)
		}
		if got.Type != m.Type || got.Piece != m.Piece || got.TotalSize != m.TotalSize || !bytes.Equal(got.Data, m.Data) {
			t.Fatalf("round trip = %+v, want %+v", got, m)
		}
	}
}

func TestDecodeMsgRejects(t *testing.T) {
	for _, in := range []string{
		"d8:msg_typei3e5:piecei0ee",
		"d8:msg_typei0e5:piecei-1ee",
		"d8:msg_typei1e5:piecei0e10:total_sizei16777217ee",
		"d5:piecei0ee",
		"i1e",
		"",
	} {
		if _, err := DecodeMsg([]byte(in)); err == nil {
			t.Errorf("DecodeMsg(%q) accepted", in)
		}
	}
}

func TestNumPieces(t *testing.T) {
	for size, want := range map[int]int{1: 1, 16384: 1, 16385: 2, 16 << 20: 1024} {
		if got := NumPieces(size); got != want {
			t.Errorf("NumPieces(%d) = %d, want %d", size, got, want)
		}
	}
}
