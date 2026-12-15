// Package metadata exchanges torrent metadata with peers (BEP 9): it serves
// our info dictionary and fetches one for a magnet link.
package metadata

import (
	"errors"
	"fmt"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

// BEP 9 sizes: metadata moves in 16 KiB pieces, and we refuse more than
// 16 MiB of it from anyone.
const (
	PieceSize = 16 << 10
	MaxSize   = 16 << 20
)

// ut_metadata message types.
const (
	MsgRequest = 0
	MsgData    = 1
	MsgReject  = 2
)

// Msg is one ut_metadata message. Data follows the dict for MsgData.
type Msg struct {
	Type, Piece, TotalSize int
	Data                   []byte
}

// EncodeMsg encodes m; TotalSize and Data are written for MsgData only.
func EncodeMsg(m Msg) []byte {
	d := map[string]any{"msg_type": m.Type, "piece": m.Piece}
	if m.Type == MsgData {
		d["total_size"] = m.TotalSize
	}
	out, _ := bencode.Marshal(d) // ints only: cannot fail
	if m.Type == MsgData {
		out = append(out, m.Data...)
	}
	return out
}

// DecodeMsg decodes an untrusted ut_metadata payload. Data aliases payload.
func DecodeMsg(payload []byte) (Msg, error) {
	var m Msg
	v, rest, err := bencode.Decode(payload)
	if err != nil {
		return m, err
	}
	d, ok := v.(map[string]any)
	if !ok {
		return m, errors.New("ut_metadata: not a dict")
	}
	typ, ok1 := d["msg_type"].(int64)
	piece, ok2 := d["piece"].(int64)
	if !ok1 || !ok2 || typ < MsgRequest || typ > MsgReject || piece < 0 || piece >= MaxSize/PieceSize {
		return m, fmt.Errorf("ut_metadata: bad msg_type %v or piece %v", d["msg_type"], d["piece"])
	}
	m.Type, m.Piece = int(typ), int(piece)
	if size, ok := d["total_size"].(int64); ok {
		if size < 0 || size > MaxSize {
			return m, fmt.Errorf("ut_metadata: total_size %d outside 0..%d", size, MaxSize)
		}
		m.TotalSize = int(size)
	}
	m.Data = rest
	return m, nil
}

// NumPieces is how many metadata pieces size bytes take.
func NumPieces(size int) int { return (size + PieceSize - 1) / PieceSize }
