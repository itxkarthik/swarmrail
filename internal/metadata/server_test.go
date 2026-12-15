package metadata

import (
	"bytes"
	"net"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
)

// servedPeer launches a BEP 10 connection whose ut_metadata messages go to
// s; the remote advertised ut_metadata as ID 3. It returns the remote end.
func servedPeer(t *testing.T, s *Server) (*peer.PeerConnection, net.Conn) {
	t.Helper()
	client, server := net.Pipe()
	pc := peer.NewPeerConnection(client, [20]byte{1})
	pc.SetExtensions(peer.Reserved{5: 0x10})
	pc.Launch(peer.Options{OnExtended: func(pc *peer.PeerConnection, id uint8, payload []byte) {
		if id == peer.ExtMetadataID {
			s.Handle(pc, payload)
		}
	}})
	t.Cleanup(func() {
		pc.Close()
		server.Close()
	})
	if _, err := peer.ReadMessage(server); err != nil { // our handshake
		t.Fatal(err)
	}
	if err := peer.WriteMessage(server, peer.ExtHandshake{M: map[string]int{"ut_metadata": 3}}.Message()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for pc.RemoteExt().M["ut_metadata"] != 3 {
		if time.Now().After(deadline) {
			t.Fatal("remote handshake not applied")
		}
		time.Sleep(time.Millisecond)
	}
	return pc, server
}

func ask(t *testing.T, remote net.Conn, piece int) Msg {
	t.Helper()
	if err := peer.WriteMessage(remote, peer.BuildExtended(peer.ExtMetadataID, EncodeMsg(Msg{Type: MsgRequest, Piece: piece}))); err != nil {
		t.Fatal(err)
	}
	msg, err := peer.ReadMessage(remote)
	if err != nil {
		t.Fatal(err)
	}
	if msg.ID != peer.MsgExtended || msg.Payload[0] != 3 {
		t.Fatalf("reply %d/%d, want extended message 3", msg.ID, msg.Payload[0])
	}
	m, err := DecodeMsg(msg.Payload[1:])
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestServerServesAndCaps(t *testing.T) {
	info := bytes.Repeat([]byte("i"), PieceSize+10)
	s := NewServer(info)
	_, remote := servedPeer(t, s)
	for range 2 {
		m := ask(t, remote, 0)
		if m.Type != MsgData || m.TotalSize != len(info) || !bytes.Equal(m.Data, info[:PieceSize]) {
			t.Fatalf("reply %+v, want piece 0 data", m)
		}
	}
	if m := ask(t, remote, 0); m.Type != MsgReject {
		t.Fatalf("third request for piece 0: %+v, want reject", m)
	}
	if m := ask(t, remote, 1); m.Type != MsgData || len(m.Data) != 10 {
		t.Fatalf("last piece: %+v, want 10 bytes", m)
	}
	if m := ask(t, remote, 2); m.Type != MsgReject {
		t.Fatalf("piece past the end: %+v, want reject", m)
	}
}

func TestServerWithoutMetadataRejects(t *testing.T) {
	_, remote := servedPeer(t, NewServer(nil))
	if m := ask(t, remote, 0); m.Type != MsgReject {
		t.Fatalf("reply %+v, want reject", m)
	}
}

func TestServerDropsStateOnClose(t *testing.T) {
	s := NewServer([]byte("info"))
	pc, remote := servedPeer(t, s)
	ask(t, remote, 0)
	pc.Close()
	deadline := time.Now().Add(time.Second)
	for s.peers() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("per-connection state kept after close")
		}
		time.Sleep(time.Millisecond)
	}
}

// peers is how many connections the server keeps state for.
func (s *Server) peers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.served)
}
