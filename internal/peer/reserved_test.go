package peer

import (
	"context"
	"github.com/itxkarthik/swarmrail/internal/mse"
	"io"
	"net"
	"testing"

	"github.com/itxkarthik/swarmrail/internal/torrent"
)

func TestHandshakeSetsReservedBits(t *testing.T) {
	buf := buildHandshake([20]byte{1}, [20]byte{2})
	if buf[25]&0x10 == 0 || buf[27]&0x04 == 0 {
		t.Fatalf("reserved = %x, want BEP 10 and BEP 6 bits", buf[20:28])
	}
}

// remoteHandshake is a peer handshake with the given reserved bytes.
func remoteHandshake(ih, id [20]byte, reserved Reserved) []byte {
	buf := buildHandshake(ih, id)
	copy(buf[20:28], reserved[:])
	return buf
}

func TestHandshakeReturnsRemoteReserved(t *testing.T) {
	for _, tc := range []struct {
		name           string
		reserved       Reserved
		extended, fast bool
	}{
		{"both", Reserved{5: 0x10, 7: 0x04}, true, true},
		{"none", Reserved{}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, remote := net.Pipe()
			defer local.Close()
			go func() {
				defer remote.Close()
				buf := make([]byte, handshakeLength)
				if _, err := io.ReadFull(remote, buf); err != nil {
					return
				}
				_, _ = remote.Write(remoteHandshake([20]byte{1}, [20]byte{9}, tc.reserved))
			}()
			_, r, err := Handshake(local, [20]byte{1}, [20]byte{2})
			if err != nil {
				t.Fatal(err)
			}
			if r.Extended() != tc.extended || r.Fast() != tc.fast {
				t.Fatalf("Extended, Fast = %v, %v; want %v, %v", r.Extended(), r.Fast(), tc.extended, tc.fast)
			}
		})
	}
}

func TestAcceptHandshakeReturnsRemoteReserved(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	go func() {
		_, _ = remote.Write(remoteHandshake([20]byte{1}, [20]byte{9}, Reserved{5: 0x10, 7: 0x04}))
		_, _ = io.Copy(io.Discard, remote)
	}()
	_, r, err := AcceptHandshake(local, [20]byte{1}, [20]byte{2})
	local.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !r.Extended() || !r.Fast() {
		t.Fatalf("reserved %x: want Extended and Fast", r)
	}
}

func TestDialSetsExtensions(t *testing.T) {
	tf := &torrent.TorrentFile{InfoHash: [20]byte{3}, PieceHashes: make([][20]byte, 1), PieceLength: 1, Length: 1}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, handshakeLength)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		_, _ = conn.Write(remoteHandshake(tf.InfoHash, [20]byte{9}, Reserved{5: 0x10}))
		_, _ = io.Copy(io.Discard, conn)
	}()
	pc, err := Dial(context.Background(), tf, ln.Addr().(*net.TCPAddr).AddrPort(), [20]byte{8}, Options{Encryption: mse.Disable})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	if !pc.Extended() || pc.Fast() {
		t.Fatalf("Extended, Fast = %v, %v; want true, false", pc.Extended(), pc.Fast())
	}
}
