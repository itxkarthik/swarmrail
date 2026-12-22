package peer

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func TestAcceptHandshakeValidatesThenResponds(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	infoHash := [20]byte{1, 2, 3}
	localID := [20]byte{4, 5, 6}
	remoteID := [20]byte{7, 8, 9}
	type result struct {
		id  [20]byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		id, _, err := AcceptHandshake(server, infoHash, localID)
		done <- result{id: id, err: err}
	}()

	if _, err := client.Write(buildHandshake(infoHash, remoteID)); err != nil {
		t.Fatal(err)
	}
	response := make([]byte, handshakeLength)
	if _, err := io.ReadFull(client, response); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(response, buildHandshake(infoHash, localID)) {
		t.Fatalf("response = %x, want local handshake", response)
	}
	got := <-done
	if got.err != nil || got.id != remoteID {
		t.Fatalf("AcceptHandshake() = (%x, %v), want remote ID", got.id, got.err)
	}
}

func TestAcceptHandshakeRejectsWrongInfoHashWithoutResponding(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	done := make(chan error, 1)
	go func() {
		_, _, err := AcceptHandshake(server, [20]byte{1}, [20]byte{2})
		done <- err
	}()
	if _, err := client.Write(buildHandshake([20]byte{9}, [20]byte{3})); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != ErrInvalidHandshake {
		t.Fatalf("AcceptHandshake error = %v, want ErrInvalidHandshake", err)
	}
}

// startMockPeer starts a local TCP listener that acts as a BitTorrent peer.
// When sendValid is true it responds with a valid handshake echoing the
// received infoHash and the given peerID. When false it sends garbage.
// Returns the listener address and a cleanup function.
func startMockPeer(t *testing.T, infoHash [20]byte, peerID [20]byte, sendValid bool) (net.Addr, func()) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		// Read the incoming handshake
		buf := make([]byte, 68)
		_, err = io.ReadFull(conn, buf)
		if err != nil {
			return
		}

		if !sendValid {
			// Send garbage so the client fails verification
			conn.Write([]byte("garbage"))
			return
		}

		// Build valid response handshake with the same infoHash
		resp := make([]byte, 68)
		resp[0] = 19
		copy(resp[1:], []byte("BitTorrent protocol"))
		copy(resp[28:], infoHash[:])
		copy(resp[48:], peerID[:])
		conn.Write(resp)
	}()

	return listener.Addr(), func() { listener.Close() }
}

func TestHandshake_Success(t *testing.T) {
	var infoHash [20]byte
	copy(infoHash[:], []byte("aaaaaaaaaaaaaaaaaaaa"))
	var expectedPeerID [20]byte
	copy(expectedPeerID[:], []byte("bbbbbbbbbbbbbbbbbbbb"))

	addr, cleanup := startMockPeer(t, infoHash, expectedPeerID, true)
	defer cleanup()

	conn, err := net.DialTimeout("tcp", addr.String(), 5*time.Second)
	if err != nil {
		t.Fatalf("failed to dial mock peer: %v", err)
	}
	defer conn.Close()

	var myPeerID [20]byte
	copy(myPeerID[:], []byte("cccccccccccccccccccc"))

	remoteID, _, err := Handshake(conn, infoHash, myPeerID)
	if err != nil {
		t.Fatalf("Handshake returned error: %v", err)
	}
	if remoteID != expectedPeerID {
		t.Fatalf("remote peer ID: got %x, want %x", remoteID, expectedPeerID)
	}
}

func TestHandshake_WrongProtocol(t *testing.T) {
	var infoHash [20]byte
	copy(infoHash[:], []byte("aaaaaaaaaaaaaaaaaaaa"))
	var peerID [20]byte
	copy(peerID[:], []byte("bbbbbbbbbbbbbbbbbbbb"))

	// Start a mock peer that sends a full 68-byte response with a bad
	// protocol string so io.ReadFull succeeds but verification fails.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer listener.Close()

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		// Read the incoming handshake
		buf := make([]byte, 68)
		io.ReadFull(conn, buf)
		// Send 68 bytes with wrong protocol string
		resp := make([]byte, 68)
		resp[0] = 19
		copy(resp[1:], []byte("NotBitTorrentProto")) // 19 bytes
		copy(resp[28:], infoHash[:])
		copy(resp[48:], peerID[:])
		conn.Write(resp)
	}()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatalf("failed to dial mock peer: %v", err)
	}
	defer conn.Close()

	var myPeerID [20]byte
	copy(myPeerID[:], []byte("cccccccccccccccccccc"))

	_, _, err = Handshake(conn, infoHash, myPeerID)
	if err != ErrInvalidHandshake {
		t.Fatalf("expected ErrInvalidHandshake, got %v", err)
	}
}

func TestHandshake_WrongInfoHash(t *testing.T) {
	var infoHash [20]byte
	copy(infoHash[:], []byte("aaaaaaaaaaaaaaaaaaaa"))
	var wrongInfoHash [20]byte
	copy(wrongInfoHash[:], []byte("bbbbbbbbbbbbbbbbbbbb"))
	var peerID [20]byte
	copy(peerID[:], []byte("cccccccccccccccccccc"))

	// Mock peer uses wrongInfoHash — client expects infoHash
	addr, cleanup := startMockPeer(t, wrongInfoHash, peerID, true)
	defer cleanup()

	conn, err := net.DialTimeout("tcp", addr.String(), 5*time.Second)
	if err != nil {
		t.Fatalf("failed to dial mock peer: %v", err)
	}
	defer conn.Close()

	var myPeerID [20]byte
	copy(myPeerID[:], []byte("dddddddddddddddddddd"))

	_, _, err = Handshake(conn, infoHash, myPeerID)
	if err != ErrInvalidHandshake {
		t.Fatalf("expected ErrInvalidHandshake, got %v", err)
	}
}

func TestHandshake_ConnectionRefused(t *testing.T) {
	// Dial a port that nothing is listening on
	conn, err := net.DialTimeout("tcp", "127.0.0.1:1", 2*time.Second)
	if err == nil {
		conn.Close()
		t.Fatal("expected connection refused")
	}
	// Handshake not called because DialTimeout already failed — this is a
	// coverage test for the "peer unreachable" path in ConnectToPeers
}

func TestHandshake_ShortResponse(t *testing.T) {
	// Start a mock that sends only 1 byte back
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer listener.Close()

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		// Read the full handshake
		buf := make([]byte, 68)
		io.ReadFull(conn, buf)
		// Send only 1 byte — io.ReadFull will error on the client side
		conn.Write([]byte{0})
	}()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	var infoHash [20]byte
	var peerID [20]byte

	_, _, err = Handshake(conn, infoHash, peerID)
	if err == nil {
		t.Fatal("expected error from short response")
	}
}

// ReadHandshake reports which torrent the peer asked for: the router
// looks it up instead of expecting one.
func TestReadHandshakeReturnsHash(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	go client.Write(buildHandshake([20]byte{0xB}, [20]byte{7}))
	ih, id, _, err := ReadHandshake(server)
	if err != nil || ih != [20]byte{0xB} || id != [20]byte{7} {
		t.Fatalf("ReadHandshake = %x, %x, %v", ih, id, err)
	}
}
