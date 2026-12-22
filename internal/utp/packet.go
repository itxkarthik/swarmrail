// Package utp is the Micro Transport Protocol (BEP 29): reliable, ordered
// byte streams over UDP whose LEDBAT congestion control yields to other
// traffic. It knows nothing of BitTorrent; conns are net.Conns.
package utp

import (
	"encoding/binary"
	"errors"
)

// Packet types (BEP 29).
const (
	stData  = 0
	stFin   = 1
	stState = 2
	stReset = 3
	stSyn   = 4
)

const (
	version   = 1
	headerLen = 20
	maxSend   = 1200 // UDP payload we send: under the IPv6 minimum MTU of 1280
	maxRecv   = 1500 // largest datagram accepted: peers with MTU discovery send more
	maxExts   = 8
	extSack   = 1
)

type header struct {
	typ      uint8
	connID   uint16
	tsMicro  uint32
	tsDiff   uint32
	wnd      uint32
	seq, ack uint16
}

// packet is a parsed datagram; sack and payload alias the bytes parsed.
type packet struct {
	h       header
	sack    []byte // selective ACK bitmask; nil without the extension
	payload []byte
}

var errPacket = errors.New("utp: malformed packet")

func parse(b []byte) (packet, error) {
	if len(b) < headerLen || b[0]&0xf != version || b[0]>>4 > stSyn {
		return packet{}, errPacket
	}
	p := packet{h: header{
		typ:     b[0] >> 4,
		connID:  binary.BigEndian.Uint16(b[2:]),
		tsMicro: binary.BigEndian.Uint32(b[4:]),
		tsDiff:  binary.BigEndian.Uint32(b[8:]),
		wnd:     binary.BigEndian.Uint32(b[12:]),
		seq:     binary.BigEndian.Uint16(b[16:]),
		ack:     binary.BigEndian.Uint16(b[18:]),
	}}
	ext, rest := b[1], b[headerLen:]
	for n := 0; ext != 0; n++ {
		if n == maxExts || len(rest) < 2 || len(rest) < 2+int(rest[1]) {
			return packet{}, errPacket
		}
		next, data := rest[0], rest[2:2+int(rest[1])]
		if ext == extSack {
			if p.sack != nil { // any length: libtorrent does not pad to BEP 29's multiple of 4
				return packet{}, errPacket
			}
			p.sack = data
		}
		ext, rest = next, rest[2+len(data):]
	}
	p.payload = rest
	return p, nil
}

// append encodes p after dst; unknown extensions parsed are not kept.
func (p *packet) append(dst []byte) []byte {
	ext := byte(0)
	if p.sack != nil {
		ext = extSack
	}
	dst = append(dst, p.h.typ<<4|version, ext)
	dst = binary.BigEndian.AppendUint16(dst, p.h.connID)
	dst = binary.BigEndian.AppendUint32(dst, p.h.tsMicro)
	dst = binary.BigEndian.AppendUint32(dst, p.h.tsDiff)
	dst = binary.BigEndian.AppendUint32(dst, p.h.wnd)
	dst = binary.BigEndian.AppendUint16(dst, p.h.seq)
	dst = binary.BigEndian.AppendUint16(dst, p.h.ack)
	if p.sack != nil {
		dst = append(dst, 0, byte(len(p.sack)))
		dst = append(dst, p.sack...)
	}
	return append(dst, p.payload...)
}

// Valid reports whether b is a well-formed uTP packet: the shared UDP
// socket routes those to uTP.
func Valid(b []byte) bool {
	if len(b) > maxRecv {
		return false
	}
	_, err := parse(b)
	return err == nil
}

// seqLess reports whether sequence number a comes before b, modulo 2^16.
func seqLess(a, b uint16) bool { return int16(a-b) < 0 }
