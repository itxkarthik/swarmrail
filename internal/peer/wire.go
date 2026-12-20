package peer

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
)

type MessageID uint8

const (
	MsgChoke         MessageID = 0
	MsgUnchoke       MessageID = 1
	MsgInterested    MessageID = 2
	MsgNotInterested MessageID = 3
	MsgHave          MessageID = 4
	MsgBitfield      MessageID = 5
	MsgRequest       MessageID = 6
	MsgPiece         MessageID = 7
	MsgCancel        MessageID = 8
	MsgPort          MessageID = 9 // BEP 5: the sender's DHT port

	// BEP 6 Fast extension.
	MsgSuggest     MessageID = 0x0D
	MsgHaveAll     MessageID = 0x0E
	MsgHaveNone    MessageID = 0x0F
	MsgReject      MessageID = 0x10
	MsgAllowedFast MessageID = 0x11

	// MsgExtended carries BEP 10 extension messages.
	MsgExtended MessageID = 20
)

const (
	MaxBlockLength       = 16 * 1024
	MaxPeerMessageLength = 4 * 1024 * 1024
)

var (
	ErrInvalidMessage  = errors.New("invalid message")
	ErrMessageTooLarge = errors.New("peer message too large")
)

type Message struct {
	ID      MessageID
	Payload []byte
}

func ReadMessage(r io.Reader) (*Message, error) {
	// Read the message length
	lenBuf := make([]byte, 4)
	_, err := io.ReadFull(r, lenBuf)
	if err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(lenBuf)

	// Keep alive (length == 0)
	if length == 0 {
		return nil, nil
	}
	if length > MaxPeerMessageLength {
		return nil, fmt.Errorf("%w: %d bytes", ErrMessageTooLarge, length)
	}

	// Read Payload: ID (1 byte) + Payload (length - 1 bytes)
	payloadBuf := make([]byte, length)
	_, err = io.ReadFull(r, payloadBuf)
	if err != nil {
		return nil, err
	}

	return &Message{
		ID:      MessageID(payloadBuf[0]),
		Payload: payloadBuf[1:],
	}, nil
}

// ValidateMessage enforces the BEP 3 payload shapes used by the client.
// Unknown IDs are permitted so extension messages can be ignored safely.
func ValidateMessage(msg *Message, totalPieces int) error {
	if msg == nil {
		return nil
	}
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrInvalidMessage, fmt.Sprintf(format, args...))
	}
	switch msg.ID {
	case MsgChoke, MsgUnchoke, MsgInterested, MsgNotInterested, MsgHaveAll, MsgHaveNone:
		if len(msg.Payload) != 0 {
			return invalid("message %d has %d-byte payload", msg.ID, len(msg.Payload))
		}
	case MsgHave, MsgSuggest, MsgAllowedFast:
		if len(msg.Payload) != 4 {
			return invalid("message %d payload is %d bytes", msg.ID, len(msg.Payload))
		}
		if totalPieces > 0 && binary.BigEndian.Uint32(msg.Payload) >= uint32(totalPieces) {
			return invalid("message %d piece index out of range", msg.ID)
		}
	case MsgBitfield:
		if totalPieces > 0 {
			if len(msg.Payload) != (totalPieces+7)/8 {
				return invalid("bitfield is %d bytes for %d pieces", len(msg.Payload), totalPieces)
			}
			if spare := totalPieces % 8; spare != 0 && msg.Payload[len(msg.Payload)-1]&(0xFF>>spare) != 0 {
				return invalid("bitfield sets bits beyond piece %d", totalPieces-1)
			}
		}
	case MsgRequest, MsgCancel, MsgReject:
		if len(msg.Payload) != 12 {
			return invalid("message %d payload is %d bytes", msg.ID, len(msg.Payload))
		}
		length := binary.BigEndian.Uint32(msg.Payload[8:12])
		if length == 0 || length > MaxBlockLength {
			return invalid("block length %d is outside 1..%d", length, MaxBlockLength)
		}
	case MsgPort:
		if len(msg.Payload) != 2 {
			return invalid("port payload is %d bytes", len(msg.Payload))
		}
	case MsgPiece:
		if len(msg.Payload) < 8 || len(msg.Payload) > 8+MaxBlockLength {
			return invalid("piece payload is %d bytes", len(msg.Payload))
		}
	}
	return nil
}

// ValidateRequest checks an upload request against the torrent's piece bounds.
func ValidateRequest(work PieceWork, totalPieces int, pieceLength, totalLength int64) bool {
	if work.Index < 0 || work.Index >= totalPieces || work.Begin < 0 || work.Length <= 0 || work.Length > MaxBlockLength {
		return false
	}
	if pieceLength <= 0 || totalLength < 0 {
		return false
	}
	pieceSize := pieceLength
	if work.Index == totalPieces-1 {
		pieceSize = totalLength - int64(work.Index)*pieceLength
	}
	begin, length := int64(work.Begin), int64(work.Length)
	return pieceSize >= 0 && begin <= pieceSize && length <= pieceSize-begin
}

// WriteMessage writes one length-prefixed frame. The header and payload go
// out as separate buffers (a single writev on TCP), so a 16 KiB piece is
// never copied into a new frame buffer.
func WriteMessage(w io.Writer, msg *Message) error {
	var hdr [5]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(1+len(msg.Payload)))
	hdr[4] = byte(msg.ID)
	bufs := net.Buffers{hdr[:], msg.Payload}
	var err error
	if bw, ok := w.(buffersWriter); ok {
		_, err = bw.WriteBuffers(bufs)
	} else {
		_, err = bufs.WriteTo(w)
	}
	return err
}

// buffersWriter is a connection that sends several buffers in one write,
// as an encrypted one does; for any writer but a socket, net.Buffers makes
// a write, so a packet, per buffer.
type buffersWriter interface {
	WriteBuffers(net.Buffers) (int64, error)
}

func ParseBitfield(payload []byte, totalPieces int) []bool {
	bitfield := make([]bool, totalPieces)
	for i := range totalPieces {
		byteIndex := i / 8
		bitIndex := 7 - (i % 8) // MSB first
		if byteIndex < len(payload) {
			bitfield[i] = (payload[byteIndex]>>bitIndex)&1 == 1
		}
	}
	return bitfield
}

// BuildBitfieldBytes encodes a bool slice into the wire-format byte slice.
func BuildBitfieldBytes(bits []bool) []byte {
	if len(bits) == 0 {
		return nil
	}
	size := (len(bits) + 7) / 8
	buf := make([]byte, size)
	for i, set := range bits {
		if !set {
			continue
		}
		byteIndex := i / 8
		bitIndex := 7 - (i % 8)
		buf[byteIndex] |= 1 << bitIndex
	}
	return buf
}

// BuildPiece constructs a MsgPiece response for the given index, begin offset, and block data.
func BuildPiece(index, begin uint32, data []byte) *Message {
	payload := make([]byte, 8+len(data))
	binary.BigEndian.PutUint32(payload[0:4], index)
	binary.BigEndian.PutUint32(payload[4:8], begin)
	copy(payload[8:], data)
	return &Message{ID: MsgPiece, Payload: payload}
}

// BuildReject constructs a BEP 6 RejectRequest naming exactly w.
func BuildReject(w PieceWork) *Message {
	msg := BuildRequest(w.Index, w.Begin, w.Length)
	msg.ID = MsgReject
	return msg
}

// BuildHave constructs a MsgHave for the given piece index.
func BuildHave(index uint32) *Message {
	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, index)
	return &Message{ID: MsgHave, Payload: payload}
}
