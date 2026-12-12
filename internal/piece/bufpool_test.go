package piece

import (
	"context"
	"crypto/sha1"
	"encoding/binary"
	"io"
	"net"
	"testing"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

func TestBufListReusesAndBounds(t *testing.T) {
	l := newBufList(8, 2)
	a := l.get(8)
	l.put(a)
	if b := l.get(5); len(b) != 5 || &b[:8][0] != &a[0] {
		t.Fatal("buffer not reused or wrong length")
	}
	for range 3 {
		l.put(make([]byte, 8))
	}
	if len(l.free) != 2 {
		t.Fatalf("kept %d buffers, want 2", len(l.free))
	}
	l.put(make([]byte, 4)) // wrong capacity: dropped, no panic
	if len(l.free) != 2 {
		t.Fatalf("kept %d buffers after a wrong-size put, want 2", len(l.free))
	}
}

func TestDownloadRecyclesPieceBuffers(t *testing.T) {
	const pieces, size = 16, 4
	payload := make([]byte, pieces*size)
	hashes := make([][20]byte, pieces)
	for i := range payload {
		payload[i] = byte(i)
	}
	for i := range hashes {
		hashes[i] = sha1.Sum(payload[i*size : (i+1)*size])
	}
	tf := &torrent.TorrentFile{Name: "out.bin", Length: pieces * size, PieceLength: size, PieceHashes: hashes}

	client, server := net.Pipe()
	pc := peer.NewPeerConnection(client, [20]byte{1})
	t.Cleanup(func() { pc.Close(); server.Close() })
	have := make([]bool, pieces)
	for i := range have {
		have[i] = true
	}
	pc.SetBitfield(have)
	pc.Start(nil)
	go func() { // serve every request from payload, one at a time
		_ = peer.WriteMessage(server, &peer.Message{ID: peer.MsgUnchoke})
		for {
			msg, err := peer.ReadMessage(server)
			if err != nil {
				return
			}
			if msg == nil || msg.ID != peer.MsgRequest {
				continue
			}
			idx := binary.BigEndian.Uint32(msg.Payload[0:4])
			begin := binary.BigEndian.Uint32(msg.Payload[4:8])
			n := binary.BigEndian.Uint32(msg.Payload[8:12])
			off := int(idx)*size + int(begin)
			_ = peer.WriteMessage(server, peer.BuildPiece(idx, begin, payload[off:off+int(n)]))
		}
	}()

	m := NewManager(tf, []*peer.PeerConnection{pc})
	m.SetLogWriter(io.Discard)
	if err := m.Run(context.Background(), NewMemStorage(tf.Length), nil); err != nil {
		t.Fatal(err)
	}
	// Pieces overlap now: a few are partly received or being hashed at
	// once. Without reuse every piece would get a fresh buffer.
	if n := m.bufs.fresh.Load(); n > pieces/2 {
		t.Fatalf("allocated %d piece buffers for %d pieces, want at most %d", n, pieces, pieces/2)
	}
}
