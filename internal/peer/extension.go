package peer

import (
	"encoding/binary"
	"errors"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"maps"
	"math"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

// Our local BEP 10 extension message IDs, advertised in our handshake's m.
const (
	ExtMetadataID uint8 = 1 // ut_metadata (BEP 9)
	ExtPEXID      uint8 = 2 // ut_pex (BEP 11)
)

// ExtHandshake is a BEP 10 extended handshake: message 20 with sub-ID 0.
type ExtHandshake struct {
	M            map[string]int // extension name → message ID, 1..255
	MetadataSize int            // BEP 9 metadata_size; 0 = absent
	Port         uint16         // p: the sender's listen port; 0 = absent
	Version      string         // v: client name and version
}

// Message encodes h as an extended message, leaving out zero fields.
func (h ExtHandshake) Message() *Message {
	m := map[string]any{}
	for name, id := range h.M {
		m[name] = id
	}
	d := map[string]any{"m": m}
	if h.MetadataSize > 0 {
		d["metadata_size"] = h.MetadataSize
	}
	if h.Port != 0 {
		d["p"] = int(h.Port)
	}
	if h.Version != "" {
		d["v"] = h.Version
	}
	payload, _ := bencode.Marshal(d) // only ints, strings and dicts: cannot fail
	return BuildExtended(0, payload)
}

// ParseExtHandshake decodes a remote's extended handshake, the payload after
// the sub-ID byte. It fails only if the payload is not one bencoded dict;
// fields that are missing or out of range are left zero, and extensions with
// an ID outside 1..255 are left out of M.
func ParseExtHandshake(payload []byte) (ExtHandshake, error) {
	h, _, err := parseExtHandshake(payload)
	return h, err
}

// knownExt lists the BEP 10 extensions we use; others are ignored.
var knownExt = map[string]bool{"ut_metadata": true, "ut_pex": true}

// parseExtHandshake is ParseExtHandshake that also returns the extensions
// the remote disabled (ID 0), for a later handshake to apply.
func parseExtHandshake(payload []byte) (h ExtHandshake, disabled []string, err error) {
	v, rest, err := bencode.Decode(payload)
	if err != nil {
		return h, nil, err
	}
	d, ok := v.(map[string]any)
	if !ok || len(rest) != 0 {
		return h, nil, errors.New("extended handshake is not a single dict")
	}
	h.M = map[string]int{}
	if m, ok := d["m"].(map[string]any); ok {
		for name, raw := range m {
			id, ok := raw.(int64)
			if !ok || !knownExt[name] {
				continue // keep only what we use: a peer cannot grow our state
			}
			if id == 0 {
				disabled = append(disabled, name)
			} else if id >= 1 && id <= 255 {
				h.M[name] = int(id)
			}
		}
	}
	if n, ok := d["metadata_size"].(int64); ok && n > 0 && n <= math.MaxInt32 { // fits int on 32-bit
		h.MetadataSize = int(n)
	}
	if p, ok := d["p"].(int64); ok && p > 0 && p <= 65535 {
		h.Port = uint16(p)
	}
	if s, ok := d["v"].(string); ok {
		h.Version = s
	}
	return h, disabled, nil
}

// merge applies a later handshake: BEP 10 lets it change only some entries.
func (h ExtHandshake) merge(next ExtHandshake, disabled []string) ExtHandshake {
	m := maps.Clone(h.M)
	if m == nil {
		m = map[string]int{}
	}
	maps.Copy(m, next.M)
	for _, name := range disabled {
		delete(m, name)
	}
	next.M = m
	if next.MetadataSize == 0 {
		next.MetadataSize = h.MetadataSize
	}
	if next.Port == 0 {
		next.Port = h.Port
	}
	if next.Version == "" {
		next.Version = h.Version
	}
	return next
}

// BuildExtended frames payload as extended message id, the ID the remote
// assigned to the extension (0 for the handshake).
func BuildExtended(id uint8, payload []byte) *Message {
	return &Message{ID: MsgExtended, Payload: append([]byte{id}, payload...)}
}

// Options sets up a connection's first messages and extensions.
type Options struct {
	// First returns the availability message to send first, given whether
	// Fast was negotiated; nil sends none.
	First func(fast bool) *Message
	// Handshake is sent right after First when BEP 10 was negotiated.
	Handshake ExtHandshake
	// OnExtended receives every extension message except the handshake, by
	// our local ID. It runs on the reader goroutine and must not block. Nil
	// drops them.
	OnExtended func(pc *PeerConnection, localID uint8, payload []byte)
	// DHTPort, when not 0, is sent in a PORT message to peers that run a
	// DHT node (BEP 5).
	DHTPort uint16
	// OnPort receives the DHT port of a peer that sends PORT. It runs on
	// the reader goroutine and must not block. Nil ignores PORT.
	OnPort func(pc *PeerConnection, port uint16)
	// Public, when set, gives the TCP and DHT ports this peer reaches us
	// on, in place of Handshake.Port and DHTPort: a router may have mapped
	// them to other numbers. It is asked as the connection starts.
	Public func(pc *PeerConnection) (tcp, udp uint16)
	// Encryption is the MSE policy for dialling this peer and, on a
	// listener, for accepting peers.
	Encryption mse.Policy
	// Transports are how to dial this peer; the zero value is TCP.
	Transports Transports
}

// Launch starts the connection: First, then our extended handshake when
// BEP 10 is on. Call it instead of Start.
func (pc *PeerConnection) Launch(opts Options) {
	pc.onExtended, pc.onPort = opts.OnExtended, opts.OnPort
	var first *Message
	if opts.First != nil {
		first = opts.First(pc.fast)
	}
	hs, dhtPort := opts.Handshake, opts.DHTPort
	if opts.Public != nil {
		tcp, udp := opts.Public(pc)
		hs.Port = tcp
		if dhtPort != 0 {
			dhtPort = udp
		}
	}
	pc.Start(first)
	if pc.extended {
		pc.Send(hs.Message())
	}
	if dhtPort != 0 && pc.remoteDHT {
		pc.Send(&Message{ID: MsgPort, Payload: binary.BigEndian.AppendUint16(nil, dhtPort)})
	}
}

// RemoteExt returns the remote's latest extended handshake; the zero value
// before one arrives.
func (pc *PeerConnection) RemoteExt() ExtHandshake {
	pc.extMu.RLock()
	defer pc.extMu.RUnlock()
	return pc.remoteExt
}

// SendExtended sends payload as the remote's message for extension name. It
// returns false, sending nothing, if the remote has not enabled name.
func (pc *PeerConnection) SendExtended(name string, payload []byte) bool {
	id := pc.RemoteExt().M[name]
	if id == 0 {
		return false
	}
	pc.Send(BuildExtended(uint8(id), payload))
	return true
}

// handleExtended applies one extended message from the reader; false means
// the connection must close.
func (pc *PeerConnection) handleExtended(payload []byte) bool {
	if len(payload) == 0 {
		return false
	}
	if payload[0] != 0 {
		if pc.onExtended != nil {
			pc.onExtended(pc, payload[0], payload[1:])
		}
		return true
	}
	h, disabled, err := parseExtHandshake(payload[1:])
	if err != nil {
		return false
	}
	pc.extMu.Lock()
	pc.remoteExt = pc.remoteExt.merge(h, disabled)
	pc.extMu.Unlock()
	return true
}
