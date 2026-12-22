package peer

import (
	"errors"
	"io"
	"net"
	"time"

	"github.com/itxkarthik/swarmrail/internal/torrent"
)

var ErrInvalidHandshake = errors.New("invalid handshake")

const handshakeLength = 68

// Reserved is the handshake's 8 reserved bytes, where peers flag extensions.
type Reserved [8]byte

// Extended reports the BEP 10 extension protocol bit.
func (r Reserved) Extended() bool { return r[5]&0x10 != 0 }

// Fast reports the BEP 6 Fast extension bit.
func (r Reserved) Fast() bool { return r[7]&0x04 != 0 }

// DHT reports the BEP 5 bit: the peer runs a DHT node and takes PORT.
func (r Reserved) DHT() bool { return r[7]&0x01 != 0 }

func buildHandshake(infoHash torrent.InfoHash, peerID PeerID) []byte {
	buf := make([]byte, handshakeLength)
	buf[0] = 19
	copy(buf[1:20], []byte("BitTorrent protocol"))
	buf[25] |= 0x10 // BEP 10
	buf[27] |= 0x04 // BEP 6
	// BEP 5. Set on every torrent: a PORT from a peer is ignored where we
	// run no DHT (private torrents, -no-dht).
	buf[27] |= 0x01
	copy(buf[28:48], infoHash[:])
	copy(buf[48:68], peerID[:])
	return buf
}

// ReadHandshake reads a peer's BitTorrent handshake and returns the
// torrent it asks for. It sets no deadline: the caller owns it.
func ReadHandshake(conn net.Conn) (ih torrent.InfoHash, remotePeerID PeerID, reserved Reserved, err error) {
	resp := make([]byte, handshakeLength)
	if _, err = io.ReadFull(conn, resp); err != nil {
		return ih, remotePeerID, reserved, err
	}
	const protocol = "BitTorrent protocol"
	if resp[0] != byte(len(protocol)) || string(resp[1:20]) != protocol {
		return ih, remotePeerID, reserved, ErrInvalidHandshake
	}
	copy(ih[:], resp[28:48])
	copy(reserved[:], resp[20:28])
	copy(remotePeerID[:], resp[48:68])
	return ih, remotePeerID, reserved, nil
}

// WriteHandshake sends our handshake for ih.
func WriteHandshake(conn net.Conn, ih torrent.InfoHash, peerID PeerID) error {
	_, err := conn.Write(buildHandshake(ih, peerID))
	return err
}

func readHandshake(conn net.Conn, expectedInfoHash torrent.InfoHash) (remotePeerID PeerID, reserved Reserved, err error) {
	ih, remotePeerID, reserved, err := ReadHandshake(conn)
	if err == nil && ih != expectedInfoHash {
		err = ErrInvalidHandshake
	}
	return remotePeerID, reserved, err
}

// Handshake sends a handshake message to an outbound peer and validates its
// response. It returns the remote's ID and reserved bytes.
func Handshake(conn net.Conn, infoHash torrent.InfoHash, peerID PeerID) (remotePeerID PeerID, reserved Reserved, err error) {
	if err = conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return remotePeerID, reserved, err
	}
	defer conn.SetDeadline(time.Time{})
	if _, err = conn.Write(buildHandshake(infoHash, peerID)); err != nil {
		return remotePeerID, reserved, err
	}
	return readHandshake(conn, infoHash)
}

// AcceptHandshake answers an inbound peer of the one torrent infoHash, with
// its own 10 s deadline, and returns the remote's ID and reserved bytes.
// The session's router serves many torrents with ReadHandshake instead;
// this serves a single-torrent acceptor, such as a test's fake peer.
func AcceptHandshake(conn net.Conn, infoHash torrent.InfoHash, peerID PeerID) (remotePeerID PeerID, reserved Reserved, err error) {
	if err = conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return remotePeerID, reserved, err
	}
	defer conn.SetDeadline(time.Time{})
	remotePeerID, reserved, err = readHandshake(conn, infoHash)
	if err != nil {
		return remotePeerID, reserved, err
	}
	return remotePeerID, reserved, WriteHandshake(conn, infoHash, peerID)
}
