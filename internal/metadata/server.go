package metadata

import (
	"sync"

	"github.com/itxkarthik/swarmrail/internal/peer"
)

// maxServes is how often one connection gets each metadata piece; later
// requests are rejected, so a peer can make us queue at most twice the
// metadata.
const maxServes = 2

// Server answers ut_metadata requests with our info dictionary. It is safe
// for concurrent use.
type Server struct {
	info []byte

	mu     sync.Mutex
	served map[*peer.PeerConnection][]uint8 // per connection, per piece
}

// NewServer serves info; nil info rejects every request.
func NewServer(info []byte) *Server {
	return &Server{info: info, served: map[*peer.PeerConnection][]uint8{}}
}

// Handle answers one ut_metadata message from pc. Only requests are
// answered; anything else, or a malformed message, is ignored.
func (s *Server) Handle(pc *peer.PeerConnection, payload []byte) {
	m, err := DecodeMsg(payload)
	if err != nil || m.Type != MsgRequest {
		return
	}
	reply := Msg{Type: MsgReject, Piece: m.Piece}
	if s.take(pc, m.Piece) {
		end := min((m.Piece+1)*PieceSize, len(s.info))
		reply = Msg{Type: MsgData, Piece: m.Piece, TotalSize: len(s.info), Data: s.info[m.Piece*PieceSize : end]}
	}
	pc.SendExtended("ut_metadata", EncodeMsg(reply))
}

// take counts one serve of piece to pc, if it exists and is not used up.
func (s *Server) take(pc *peer.PeerConnection, piece int) bool {
	n := NumPieces(len(s.info))
	if piece >= n {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	counts, ok := s.served[pc]
	if !ok {
		counts = make([]uint8, n)
		s.served[pc] = counts
		go func() { // forget pc once it closes
			<-pc.Done()
			s.mu.Lock()
			delete(s.served, pc)
			s.mu.Unlock()
		}()
	}
	if counts[piece] >= maxServes {
		return false
	}
	counts[piece]++
	return true
}
