package peer

import (
	"bufio"
	"context"
	"encoding/binary"
	"github.com/itxkarthik/swarmrail/internal/ratelimit"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// writeTimeout bounds a single socket write.
	writeTimeout = 30 * time.Second
	// keepAliveInterval is how long the writer may stay silent before it
	// sends a keep-alive. BEP 3 peers expect one about every two minutes and
	// commonly drop connections that are silent for longer.
	keepAliveInterval = 90 * time.Second
	// idleTimeout is how long the reader waits for any frame, keep-alives
	// included. A peer that is choking us may legitimately send nothing but
	// keep-alives, so this must exceed the two-minute keep-alive period.
	idleTimeout = 3 * time.Minute
)

// maxUploadQueue caps the upload requests queued from one peer; a peer that
// queues more is flooding us and is disconnected. libtorrent keeps up to 500
// outstanding when the peer advertises no BEP 10 reqq (we send none), so the
// cap sits well above that. Entries are 24 bytes, so memory is not the limit.
const maxUploadQueue = 2000

// maxSendQueue caps the messages waiting for a peer that is not reading,
// on top of one Have per piece (each piece is announced once, so Haves are
// bounded by the piece count). Requests are bounded by the owner, control
// messages are not, so a stalled or hostile peer is cut off past this.
const maxSendQueue = 8192

// PeerConnection manages a single peer's TCP connection with a reader/writer
// goroutine pair. Supports both downloading (requesting blocks) and uploading
// (responding to peer requests).
type PeerConnection struct {
	conn         net.Conn
	peerID       PeerID
	peerChoking  atomic.Bool // BEP 3 peer_choking: the remote is choking us
	amInterested atomic.Bool // BEP 3 am_interested: we told the remote we want data
	amChoking    atomic.Bool // BEP 3 am_choking: we refuse the remote's requests
	peerInterest atomic.Bool // BEP 3 peer_interested: the remote wants our data
	bitfield     []bool      // pieces the remote has
	allowed      []int       // BEP 6 Allowed Fast pieces; guarded by bitfieldMu
	// sendQueue holds messages for the writer in order. Send never blocks
	// the caller; past maxSendQueue the peer is disconnected instead. sendReady has a
	// buffer of one and wakes the writer.
	sendMu    sync.Mutex
	sendQueue []*Message
	sendReady chan struct{}
	// pieces carries upload data from the uploader to the writer. It is
	// bounded, so a remote that requests but never reads stalls only its
	// own uploads instead of growing memory.
	pieces       chan *Message
	ctx          context.Context
	cancel       context.CancelFunc
	closeOnce    sync.Once
	direction    Direction
	created      time.Time
	lastRead     atomic.Int64                         // unix nanoseconds of the last frame, keep-alives included
	extended     bool                                 // BEP 10 on both sides; set before Start
	fast         bool                                 // BEP 6 on both sides; set before Start
	onExtended   func(*PeerConnection, uint8, []byte) // set before Start
	remoteDHT    bool                                 // the remote set the BEP 5 bit; set before Start
	onPort       func(*PeerConnection, uint16)        // set before Start
	extMu        sync.RWMutex
	remoteExt    ExtHandshake // latest from the remote; guarded by extMu
	uploaded     atomic.Uint64
	totalPieces  int
	pieceLength  int64
	totalLength  int64
	metadataMu   sync.RWMutex
	bitfieldMu   sync.RWMutex
	stateChanged chan struct{} // cap 1; signalled on choke, unchoke, have and bitfield

	keepAliveInterval time.Duration
	idleTimeout       time.Duration

	// advertised is the bitfield payload written as the first message, or
	// nil. It is set before the goroutines start and never changes.
	advertised    []byte
	advertisedAll bool // first message was HaveAll (BEP 6)

	// eventsMu guards the owner attachment. readerDone is set when the
	// reader exits, after which no owner can attach.
	eventsMu   sync.Mutex
	events     chan<- Event
	ownerDone  <-chan struct{}
	readerDone bool

	// uploads holds the remote's requests that we have not served yet. The
	// reader appends and Cancel removes; the uploader pops. uploadReady has a
	// buffer of one and wakes the uploader.
	uploadMu    sync.Mutex
	uploads     []PieceWork
	uploadReady chan struct{}

	// Upload callback: set by Manager to serve piece data from disk
	getPieceData func(PieceWork) ([]byte, bool)
	upLimit      *ratelimit.Limiter // charged before each block is read; guarded by handlerMu
	handlerMu    sync.RWMutex
}

type Direction string

const (
	DirectionOutbound Direction = "outbound"
	DirectionInbound  Direction = "inbound"
)

type PieceWork struct {
	Index  int
	Begin  int
	Length int
}

func NewPeerConnection(conn net.Conn, peerID PeerID) *PeerConnection {
	return newPeerConnection(conn, peerID, DirectionOutbound)
}

func NewInboundPeerConnection(conn net.Conn, peerID PeerID) *PeerConnection {
	return newPeerConnection(conn, peerID, DirectionInbound)
}

func newPeerConnection(conn net.Conn, peerID PeerID, direction Direction) *PeerConnection {
	ctx, cancel := context.WithCancel(context.Background())
	pc := &PeerConnection{
		conn:         conn,
		peerID:       peerID,
		uploadReady:  make(chan struct{}, 1),
		sendReady:    make(chan struct{}, 1),
		pieces:       make(chan *Message, 4),
		ctx:          ctx,
		cancel:       cancel,
		direction:    direction,
		stateChanged: make(chan struct{}, 1),
		created:      time.Now(),

		keepAliveInterval: keepAliveInterval,
		idleTimeout:       idleTimeout,
	}
	pc.peerChoking.Store(true) // BEP 3: connections start choked
	pc.amChoking.Store(true)
	return pc
}

// Event is one message from a peer, delivered to the owner's channel. A nil
// Msg means the connection closed; it is sent exactly once, after every
// other event from that peer.
type Event struct {
	Peer *PeerConnection
	Msg  *Message
}

// AttachEvents makes the connection forward the messages the remote sends
// to events after applying it (keep-alives, Request, Cancel and extension
// messages excluded, as the connection handles them itself), then one close event
// when the reader stops. Forwarding stops when done is closed, so an owner
// that exits never strands the reader. Messages that arrived before the call
// are not replayed: read Bitfield and PeerChoking afterwards. It returns
// false if the reader has already stopped. Call it after Start.
func (pc *PeerConnection) AttachEvents(events chan<- Event, done <-chan struct{}) bool {
	pc.eventsMu.Lock()
	defer pc.eventsMu.Unlock()
	if pc.readerDone {
		return false
	}
	pc.events, pc.ownerDone = events, done
	return true
}

func (pc *PeerConnection) owner() (chan<- Event, <-chan struct{}) {
	pc.eventsMu.Lock()
	defer pc.eventsMu.Unlock()
	return pc.events, pc.ownerDone
}

// Start launches the reader and writer goroutines. If first is not nil it is
// written before any other message; callers pass the local bitfield so that,
// as BEP 3 requires, it is the first message after the handshake. Pass nil
// when we have no pieces: an all-zero bitfield is optional.
func (pc *PeerConnection) Start(first *Message) {
	switch {
	case first == nil:
	case first.ID == MsgBitfield:
		pc.advertised = first.Payload
	case first.ID == MsgHaveAll:
		pc.advertisedAll = true
	}
	go pc.reader()
	go pc.writer(first)
	go pc.uploader()
}

func (pc *PeerConnection) reader() {
	defer func() {
		pc.Close()
		pc.eventsMu.Lock()
		pc.readerDone = true
		events, done := pc.events, pc.ownerDone
		pc.eventsMu.Unlock()
		if events != nil {
			select {
			case events <- Event{Peer: pc}:
			case <-done:
			}
		}
	}()
	// BEP 3/BEP 6: one availability message (Bitfield, HaveAll or
	// HaveNone), before any other message. Extended messages may come
	// first: clients often send their extension handshake before it.
	seenAvailability, seenOther := false, false
	// One buffered reader per connection: most frames arrive in a few
	// syscalls instead of two each. The read deadline still applies to conn.
	in := bufio.NewReaderSize(pc.conn, 64<<10)
	for {
		if err := pc.conn.SetReadDeadline(time.Now().Add(pc.idleTimeout)); err != nil {
			return
		}

		msg, err := ReadMessage(in)
		if err != nil {
			return // connection lost
		}
		pc.lastRead.Store(time.Now().UnixNano())
		if msg == nil {
			continue // keep-alive
		}
		totalPieces, pieceLength, totalLength := pc.torrentMetadata()
		if err := ValidateMessage(msg, totalPieces); err != nil {
			return
		}
		switch msg.ID {
		case MsgBitfield, MsgHaveAll, MsgHaveNone:
			if seenAvailability || seenOther {
				return
			}
			seenAvailability = true
		case MsgExtended, MsgPort:
		default:
			seenOther = true
		}
		// BEP 6: Fast messages from a peer that did not negotiate it.
		if msg.ID >= MsgSuggest && msg.ID <= MsgAllowedFast && !pc.Fast() {
			return
		}

		// Fold protocol state into the connection here and forward only the
		// messages a download worker consumes. Anything else on the incoming
		// channel would sit there while the worker is idle, fill the buffer
		// and block this goroutine, which would also stop uploads.
		switch msg.ID {
		case MsgChoke:
			// BEP 3: a choking peer discards our outstanding requests.
			pc.peerChoking.Store(true)
			pc.signalStateChange()
		case MsgUnchoke:
			pc.peerChoking.Store(false)
			pc.signalStateChange()
		case MsgRequest:
			work := PieceWork{
				Index:  int(binary.BigEndian.Uint32(msg.Payload[0:4])),
				Begin:  int(binary.BigEndian.Uint32(msg.Payload[4:8])),
				Length: int(binary.BigEndian.Uint32(msg.Payload[8:12])),
			}
			// BEP 3: requests from a peer we choke are discarded; BEP 6
			// rejects them instead.
			if pc.AmChoking() || !ValidateRequest(work, totalPieces, pieceLength, totalLength) {
				pc.reject(work)
				continue
			}
			if !pc.queueUpload(work) {
				return // flooding: more than maxUploadQueue outstanding
			}
		case MsgCancel:
			work := PieceWork{
				Index:  int(binary.BigEndian.Uint32(msg.Payload[0:4])),
				Begin:  int(binary.BigEndian.Uint32(msg.Payload[4:8])),
				Length: int(binary.BigEndian.Uint32(msg.Payload[8:12])),
			}
			// BEP 6: a cancelled request still gets a Piece or a Reject. One
			// already being read goes out as the Piece.
			if pc.cancelUpload(work) {
				pc.reject(work)
			}
		case MsgInterested:
			pc.peerInterest.Store(true) // the owner's choker decides when to unchoke
		case MsgNotInterested:
			pc.peerInterest.Store(false)
		case MsgBitfield:
			pc.SetBitfield(ParseBitfield(msg.Payload, totalPieces))
			pc.signalStateChange()
		case MsgHave:
			pc.MarkPieceAvailable(binary.BigEndian.Uint32(msg.Payload))
		case MsgAllowedFast:
			pc.allowFast(int(binary.BigEndian.Uint32(msg.Payload)))
		case MsgExtended:
			if !pc.extended || !pc.handleExtended(msg.Payload) {
				return // BEP 10 not negotiated, or a malformed handshake
			}
		case MsgPort:
			if port := binary.BigEndian.Uint16(msg.Payload); port != 0 && pc.onPort != nil {
				pc.onPort(pc, port)
			}
		case MsgHaveAll:
			all := make([]bool, totalPieces)
			for i := range all {
				all[i] = true
			}
			pc.SetBitfield(all)
			pc.signalStateChange()
			// The owner handles it as the equivalent bitfield.
			msg = &Message{ID: MsgBitfield, Payload: BuildBitfieldBytes(all)}
		}
		// Upload traffic (Request, Cancel), HaveNone, Suggest, extension and
		// unknown messages stay here: a request flood must not clog the
		// owner's shared channel.
		switch msg.ID {
		case MsgChoke, MsgUnchoke, MsgInterested, MsgNotInterested, MsgHave, MsgBitfield, MsgPiece, MsgReject, MsgAllowedFast:
		default:
			continue
		}
		if events, done := pc.owner(); events != nil {
			select {
			case events <- Event{Peer: pc, Msg: msg}:
			case <-done:
			case <-pc.ctx.Done():
				return
			}
		}
	}
}

// SetChoking chokes or unchokes the remote. Choke or Unchoke is sent only
// when the state changes, and choking discards the queued upload requests,
// as BEP 3 allows; with Fast, each is answered with a Reject.
func (pc *PeerConnection) SetChoking(choking bool) {
	if !pc.amChoking.CompareAndSwap(!choking, choking) {
		return
	}
	if !choking {
		pc.Send(&Message{ID: MsgUnchoke})
		return
	}
	pc.uploadMu.Lock()
	dropped := pc.uploads
	pc.uploads = nil
	pc.uploadMu.Unlock()
	pc.Send(&Message{ID: MsgChoke})
	for _, w := range dropped {
		pc.reject(w) // BEP 6: every discarded request is rejected
	}
}

// reject answers w with a Reject when Fast is on; without it, discarded
// requests go unanswered (BEP 3).
func (pc *PeerConnection) reject(w PieceWork) {
	if pc.fast {
		pc.Send(BuildReject(w))
	}
}

// PeerInterested reports whether the remote last told us it is interested.
func (pc *PeerConnection) PeerInterested() bool { return pc.peerInterest.Load() }

// AmChoking reports whether we are choking the remote. Connections start
// choked.
func (pc *PeerConnection) AmChoking() bool { return pc.amChoking.Load() }

func (pc *PeerConnection) queueUpload(work PieceWork) bool {
	pc.uploadMu.Lock()
	defer pc.uploadMu.Unlock()
	if len(pc.uploads) >= maxUploadQueue {
		return false
	}
	pc.uploads = append(pc.uploads, work)
	select {
	case pc.uploadReady <- struct{}{}:
	default:
	}
	return true
}

// cancelUpload removes queued requests equal to work and reports whether
// there were any.
func (pc *PeerConnection) cancelUpload(work PieceWork) bool {
	pc.uploadMu.Lock()
	defer pc.uploadMu.Unlock()
	n := len(pc.uploads)
	pc.uploads = slices.DeleteFunc(pc.uploads, func(w PieceWork) bool { return w == work })
	return len(pc.uploads) < n
}

func (pc *PeerConnection) popUpload() (PieceWork, bool) {
	pc.uploadMu.Lock()
	defer pc.uploadMu.Unlock()
	if len(pc.uploads) == 0 {
		return PieceWork{}, false
	}
	work := pc.uploads[0]
	pc.uploads = pc.uploads[1:]
	return work, true
}

func (pc *PeerConnection) uploadQueueLen() int {
	pc.uploadMu.Lock()
	defer pc.uploadMu.Unlock()
	return len(pc.uploads)
}

// uploader serves queued requests one at a time. The disk read happens
// here, so a slow read delays only uploads to this peer, never the reader
// or our own requests on the writer.
func (pc *PeerConnection) uploader() {
	for {
		select {
		case <-pc.uploadReady:
		case <-pc.ctx.Done():
			return
		}
		for {
			work, ok := pc.popUpload()
			if !ok {
				break
			}
			pc.handlerMu.RLock()
			limit := pc.upLimit
			pc.handlerMu.RUnlock()
			if limit.Wait(pc.ctx, work.Length) != nil {
				return
			}
			data, ok := pc.pieceData(work)
			// A choke while the block was being read discards it too.
			if !ok || len(data) == 0 || pc.AmChoking() {
				pc.reject(work)
				continue
			}
			select {
			case pc.pieces <- BuildPiece(uint32(work.Index), uint32(work.Begin), data):
			case <-pc.ctx.Done():
				return
			}
		}
	}
}

// PeerChoking reports whether the remote is currently choking us.
func (pc *PeerConnection) PeerChoking() bool { return pc.peerChoking.Load() }

// SetPieceDataHandler registers a callback that the writer uses to look up
// piece data when serving upload requests from the remote peer.
func (pc *PeerConnection) SetPieceDataHandler(handler func(PieceWork) ([]byte, bool)) {
	pc.handlerMu.Lock()
	defer pc.handlerMu.Unlock()
	pc.getPieceData = handler
}

// SetUploadLimiter makes every block served to the remote wait on l; nil
// is unlimited.
func (pc *PeerConnection) SetUploadLimiter(l *ratelimit.Limiter) {
	pc.handlerMu.Lock()
	defer pc.handlerMu.Unlock()
	pc.upLimit = l
}

func (pc *PeerConnection) pieceData(work PieceWork) ([]byte, bool) {
	pc.handlerMu.RLock()
	handler := pc.getPieceData
	pc.handlerMu.RUnlock()
	if handler == nil {
		return nil, false
	}
	return handler(work)
}

// SendHave queues a Have message to announce a newly completed piece.
func (pc *PeerConnection) SendHave(index uint32) {
	pc.Send(BuildHave(index))
}

// Send queues msg for the writer and returns at once. Messages are written
// in Send order. After Close it does nothing. A peer with maxSendQueue
// messages already waiting, beyond one Have per piece, is not reading and
// is disconnected.
func (pc *PeerConnection) Send(msg *Message) {
	if pc.ctx.Err() != nil {
		return
	}
	totalPieces, _, _ := pc.torrentMetadata()
	pc.sendMu.Lock()
	full := len(pc.sendQueue) >= maxSendQueue+totalPieces
	if !full {
		pc.sendQueue = append(pc.sendQueue, msg)
	}
	pc.sendMu.Unlock()
	if full {
		pc.Close()
		return
	}
	select {
	case pc.sendReady <- struct{}{}:
	default:
	}
}

func (pc *PeerConnection) popSend() *Message {
	pc.sendMu.Lock()
	defer pc.sendMu.Unlock()
	if len(pc.sendQueue) == 0 {
		return nil
	}
	msg := pc.sendQueue[0]
	pc.sendQueue[0] = nil
	pc.sendQueue = pc.sendQueue[1:]
	return msg
}

// SetInterested tells the remote whether it has pieces we want. Interested
// or NotInterested is sent only when the state changes.
func (pc *PeerConnection) SetInterested(interested bool) {
	if !pc.amInterested.CompareAndSwap(!interested, interested) {
		return
	}
	id := MsgNotInterested
	if interested {
		id = MsgInterested
	}
	pc.Send(&Message{ID: id})
}

// AdvertisedHas reports whether the first message (a bitfield or HaveAll)
// included piece index.
func (pc *PeerConnection) AdvertisedHas(index int) bool {
	if pc.advertisedAll {
		return index >= 0
	}
	byteIndex := index / 8
	return index >= 0 && byteIndex < len(pc.advertised) && pc.advertised[byteIndex]&(0x80>>(index%8)) != 0
}

// AmInterested reports whether we last told the remote we are interested.
func (pc *PeerConnection) AmInterested() bool { return pc.amInterested.Load() }

// writer is the only goroutine that writes to the socket, so frames are never
// interleaved. It never blocks on peer state: a choke only affects which
// requests the worker queues, never whether Have, Unchoke or piece data can
// be sent. It sends a keep-alive after keepAliveInterval without writes.
func (pc *PeerConnection) writer(first *Message) {
	defer pc.Close()
	if first != nil {
		if err := pc.writeMessage(first); err != nil {
			return
		}
	}
	keepAlive := time.NewTimer(pc.keepAliveInterval)
	defer keepAlive.Stop()
	// write sends one frame and restarts the silence period. Only real
	// writes restart it: a request we cannot serve writes nothing, so it
	// must not postpone the keep-alive.
	write := func(msg *Message) error {
		if err := pc.writeMessage(msg); err != nil {
			return err
		}
		keepAlive.Reset(pc.keepAliveInterval) // Go 1.23+ timers need no drain
		return nil
	}
	for {
		select {
		case <-keepAlive.C:
			if err := write(nil); err != nil {
				return
			}

		case <-pc.sendReady:
			for msg := pc.popSend(); msg != nil; msg = pc.popSend() {
				if err := write(msg); err != nil {
					return
				}
			}

		case msg := <-pc.pieces:
			// A choke after the block was queued discards it; with Fast it
			// still needs an answer.
			if pc.AmChoking() {
				pc.reject(PieceWork{
					Index:  int(binary.BigEndian.Uint32(msg.Payload[0:4])),
					Begin:  int(binary.BigEndian.Uint32(msg.Payload[4:8])),
					Length: len(msg.Payload) - 8,
				})
				continue
			}
			if err := write(msg); err != nil {
				return
			}

		case <-pc.ctx.Done():
			return
		}
	}
}

// writeMessage sets the write deadline and writes one frame. A nil msg is
// written as a keep-alive.
func (pc *PeerConnection) writeMessage(msg *Message) error {
	if err := pc.conn.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		return err
	}
	if msg == nil {
		_, err := pc.conn.Write(make([]byte, 4)) // zero length prefix
		return err
	}
	if err := WriteMessage(pc.conn, msg); err != nil {
		return err
	}
	if msg.ID == MsgPiece && len(msg.Payload) >= 8 {
		pc.uploaded.Add(uint64(len(msg.Payload) - 8))
	}
	return nil
}

func BuildRequest(index, begin, length int) *Message {
	payload := make([]byte, 12)
	binary.BigEndian.PutUint32(payload[0:4], uint32(index))
	binary.BigEndian.PutUint32(payload[4:8], uint32(begin))
	binary.BigEndian.PutUint32(payload[8:12], uint32(length))
	return &Message{ID: MsgRequest, Payload: payload}
}

func (pc *PeerConnection) Close() {
	pc.closeOnce.Do(func() {
		pc.cancel()
		pc.conn.Close()
	})
}

// SetBitfield updates the peer's bitfield (which pieces the peer has).
func (pc *PeerConnection) SetBitfield(bitfield []bool) {
	pc.bitfieldMu.Lock()
	defer pc.bitfieldMu.Unlock()
	pc.bitfield = bitfield
}

// Bitfield returns the peer's current bitfield.
func (pc *PeerConnection) Bitfield() []bool {
	pc.bitfieldMu.RLock()
	defer pc.bitfieldMu.RUnlock()
	out := make([]bool, len(pc.bitfield))
	copy(out, pc.bitfield)
	return out
}

func (pc *PeerConnection) MarkPieceAvailable(index uint32) {
	pc.bitfieldMu.Lock()
	defer pc.bitfieldMu.Unlock()
	if int(index) < len(pc.bitfield) {
		pc.bitfield[index] = true
	}
	pc.signalStateChange()
}

func (pc *PeerConnection) signalStateChange() {
	select {
	case pc.stateChanged <- struct{}{}:
	default:
	}
}

// StateChanged is signalled when the remote chokes or unchokes us or
// announces new pieces. It has a buffer of one, so a burst of changes
// produces a single wake-up; callers re-read the state after waking.
func (pc *PeerConnection) StateChanged() <-chan struct{} { return pc.stateChanged }

// ConfigureTorrent enables semantic validation of peer bitfields and requests.
func (pc *PeerConnection) ConfigureTorrent(totalPieces int, pieceLength, totalLength int64) {
	pc.metadataMu.Lock()
	defer pc.metadataMu.Unlock()
	pc.totalPieces = totalPieces
	pc.pieceLength = pieceLength
	pc.totalLength = totalLength
}

func (pc *PeerConnection) torrentMetadata() (int, int64, int64) {
	pc.metadataMu.RLock()
	defer pc.metadataMu.RUnlock()
	return pc.totalPieces, pc.pieceLength, pc.totalLength
}

// maxAllowedFast caps the Allowed Fast set kept per peer; BEP 6 suggests 10.
const maxAllowedFast = 64

// allowFast records piece i as Allowed Fast unless it is already there or
// the set is full. ValidateMessage has checked the range.
func (pc *PeerConnection) allowFast(i int) {
	pc.bitfieldMu.Lock()
	defer pc.bitfieldMu.Unlock()
	if len(pc.allowed) < maxAllowedFast && !slices.Contains(pc.allowed, i) {
		pc.allowed = append(pc.allowed, i)
	}
}

// AllowedFast returns the pieces the remote lets us request while it chokes
// us (BEP 6), at most maxAllowedFast.
func (pc *PeerConnection) AllowedFast() []int {
	pc.bitfieldMu.RLock()
	defer pc.bitfieldMu.RUnlock()
	return slices.Clone(pc.allowed)
}

// SetExtensions records the remote's reserved bytes. We always set every
// bit we know, so the remote's bits alone decide. Call it before Start.
func (pc *PeerConnection) SetExtensions(r Reserved) {
	pc.extended, pc.fast, pc.remoteDHT = r.Extended(), r.Fast(), r.DHT()
}

// Extended reports whether both sides support BEP 10.
func (pc *PeerConnection) Extended() bool { return pc.extended }

// Fast reports whether both sides support the BEP 6 Fast extension.
func (pc *PeerConnection) Fast() bool { return pc.fast }

func (pc *PeerConnection) Direction() Direction { return pc.direction }

// Created is when the connection finished its handshake.
func (pc *PeerConnection) Created() time.Time { return pc.created }

// LastRead is when the last frame arrived, or Created if none has.
func (pc *PeerConnection) LastRead() time.Time {
	if n := pc.lastRead.Load(); n != 0 {
		return time.Unix(0, n)
	}
	return pc.created
}
func (pc *PeerConnection) PeerID() PeerID        { return pc.peerID }
func (pc *PeerConnection) UploadedBytes() uint64 { return pc.uploaded.Load() }
func (pc *PeerConnection) Active() bool          { return pc.ctx.Err() == nil }

// Done returns a channel that's closed when the peer connection is closed.
// Workers can select on this alongside Incoming() to detect disconnection.
func (pc *PeerConnection) Done() <-chan struct{} {
	return pc.ctx.Done()
}

// AddrPort returns the remote address, TCP or uTP's UDP, IPv4-unmapped, or
// the zero value for other connections (such as net.Pipe in tests).
func (pc *PeerConnection) AddrPort() netip.AddrPort {
	var ap netip.AddrPort
	switch a := pc.conn.RemoteAddr().(type) {
	case *net.TCPAddr:
		ap = a.AddrPort()
	case *net.UDPAddr:
		ap = a.AddrPort()
	default:
		return netip.AddrPort{}
	}
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

// Transport is "tcp", "utp" (peer connections over UDP are uTP), or "" for
// other connections.
func (pc *PeerConnection) Transport() string {
	switch pc.conn.RemoteAddr().(type) {
	case *net.TCPAddr:
		return "tcp"
	case *net.UDPAddr:
		return "utp"
	}
	return ""
}

// RemoteAddr returns the peer's IP:port as a string.
func (pc *PeerConnection) RemoteAddr() string {
	return pc.conn.RemoteAddr().String()
}
