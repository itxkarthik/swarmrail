package peer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/mse"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

var (
	raceHash  = torrent.InfoHash{1}
	raceLocal = PeerID{2}
	raceAP    = netip.MustParseAddrPort("1.2.3.4:5")
)

// taggedConn is a pipe end naming the transport it came from.
type taggedConn struct {
	net.Conn
	transport string
}

// script is how a fake peer behaves once dialled.
type script struct {
	transport string
	dialFor   time.Duration // before the connection is up
	dialErr   error         // the dial fails with it
	answerIn  time.Duration // before the handshake reply
	silent    bool          // never replies
	hash      torrent.InfoHash
	id        PeerID
	dials     atomic.Int32
	closed    chan struct{} // closed when we hang up on it
}

func peerScript(transport string) *script {
	return &script{transport: transport, hash: raceHash, id: PeerID{9}, closed: make(chan struct{})}
}

func (s *script) dial(ctx context.Context, _ netip.AddrPort) (net.Conn, error) {
	s.dials.Add(1)
	select {
	case <-time.After(s.dialFor):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if s.dialErr != nil {
		return nil, s.dialErr
	}
	ours, theirs := net.Pipe()
	go func() {
		defer close(s.closed)
		buf := make([]byte, handshakeLength)
		if _, err := io.ReadFull(theirs, buf); err != nil {
			return
		}
		if !s.silent {
			time.Sleep(s.answerIn)
			if _, err := theirs.Write(buildHandshake(s.hash, s.id)); err != nil {
				return
			}
		}
		_, _ = io.Copy(io.Discard, theirs) // until we hang up
	}()
	return taggedConn{ours, s.transport}, nil
}

func runRace(t *testing.T, utp, tcp *script) (string, time.Duration, error) {
	t.Helper()
	start := time.Now()
	conn, _, _, err := DialHandshake(t.Context(), raceHash, raceAP, raceLocal, mse.Disable, Transports{UTP: utp.dial, TCP: tcp.dial})
	d := time.Since(start)
	if err != nil {
		return "", d, err
	}
	t.Cleanup(func() { conn.Close() })
	return conn.(taggedConn).transport, d, nil
}

func TestRaceUTPWins(t *testing.T) {
	utp, tcp := peerScript("utp"), peerScript("tcp")
	if won, _, err := runRace(t, utp, tcp); won != "utp" || err != nil {
		t.Fatalf("won %q, err %v", won, err)
	}
	if tcp.dials.Load() != 0 {
		t.Fatal("TCP dialled though uTP answered at once")
	}
}

// uTP connected inside its head start: TCP is not dialled while its
// handshake runs on (spec: TCP starts if uTP has not connected after 1 s).
func TestRaceNoTCPOnceUTPConnected(t *testing.T) {
	utp, tcp := peerScript("utp"), peerScript("tcp")
	utp.answerIn = utpHead + 500*time.Millisecond
	if won, _, err := runRace(t, utp, tcp); won != "utp" || err != nil {
		t.Fatalf("won %q, err %v", won, err)
	}
	if tcp.dials.Load() != 0 {
		t.Fatal("TCP dialled though uTP had connected")
	}
}

func TestRaceTCPAfterHead(t *testing.T) {
	utp, tcp := peerScript("utp"), peerScript("tcp")
	utp.dialFor = time.Hour
	won, d, err := runRace(t, utp, tcp)
	if won != "tcp" || err != nil || d < utpHead || d > utpHead+500*time.Millisecond {
		t.Fatalf("won %q after %v, err %v; want TCP at about %v", won, d, err, utpHead)
	}
}

func TestRaceTCPAtOnceOnFailure(t *testing.T) {
	utp, tcp := peerScript("utp"), peerScript("tcp")
	utp.dialFor, utp.dialErr = 50*time.Millisecond, errors.New("refused")
	won, d, err := runRace(t, utp, tcp)
	if won != "tcp" || err != nil || d > 200*time.Millisecond {
		t.Fatalf("won %q after %v, err %v; want TCP right after uTP failed", won, d, err)
	}
}

// uTP connects but the peer never answers the handshake: TCP wins.
func TestRaceRetryOnHandshakeTimeout(t *testing.T) {
	utp, tcp := peerScript("utp"), peerScript("tcp")
	utp.silent = true
	if won, _, err := runRace(t, utp, tcp); won != "tcp" || err != nil {
		t.Fatalf("won %q, err %v", won, err)
	}
}

func TestRaceNoRetryOnWrongInfoHash(t *testing.T) {
	utp, tcp := peerScript("utp"), peerScript("tcp")
	utp.hash = torrent.InfoHash{7}
	if _, _, err := runRace(t, utp, tcp); !errors.Is(err, ErrInvalidHandshake) {
		t.Fatalf("err %v, want ErrInvalidHandshake", err)
	}
	if tcp.dials.Load() != 0 {
		t.Fatal("TCP dialled a peer that serves another torrent")
	}
}

func TestRaceNoRetryOnSelf(t *testing.T) {
	utp, tcp := peerScript("utp"), peerScript("tcp")
	utp.id = raceLocal
	if _, _, err := runRace(t, utp, tcp); !errors.Is(err, ErrSelfConnection) {
		t.Fatalf("err %v, want ErrSelfConnection", err)
	}
	if tcp.dials.Load() != 0 {
		t.Fatal("TCP dialled ourselves")
	}
}

// Both silent: one deadline covers the whole race, not one per transport.
func TestRaceOneDeadline(t *testing.T) {
	d := dialDeadline
	t.Cleanup(func() { dialDeadline = d })
	dialDeadline = 2 * time.Second
	utp, tcp := peerScript("utp"), peerScript("tcp")
	utp.dialFor, tcp.dialFor = time.Hour, time.Hour
	if _, took, err := runRace(t, utp, tcp); err == nil || took > dialDeadline+500*time.Millisecond {
		t.Fatalf("err %v after %v, want failure by %v", err, took, dialDeadline)
	}
}

// uTP connects after its head start and TCP wins while uTP's handshake
// runs: the uTP connection is closed.
func TestRaceLoserClosed(t *testing.T) {
	utp, tcp := peerScript("utp"), peerScript("tcp")
	utp.dialFor, utp.answerIn = utpHead+200*time.Millisecond, time.Second
	tcp.dialFor = 300 * time.Millisecond
	if won, _, err := runRace(t, utp, tcp); won != "tcp" || err != nil {
		t.Fatalf("won %q, err %v", won, err)
	}
	select {
	case <-utp.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the losing uTP connection was left open")
	}
}

// The zero Transports dials TCP, as before uTP.
func TestTCPOnlyDefault(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, handshakeLength)
		if _, err := io.ReadFull(c, buf); err == nil {
			_, _ = c.Write(buildHandshake(raceHash, PeerID{9}))
			_, _ = io.Copy(io.Discard, c)
		}
	}()
	conn, id, _, err := DialHandshake(t.Context(), raceHash, ln.Addr().(*net.TCPAddr).AddrPort(), raceLocal, mse.Disable, Transports{})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, ok := conn.RemoteAddr().(*net.TCPAddr); !ok || id != (PeerID{9}) {
		t.Fatalf("remote %v, id %x", conn.RemoteAddr(), id)
	}
}

// UTP alone dials only uTP: its failure is the answer, with no TCP
// attempt behind it.
func TestUTPOnlyNoTCP(t *testing.T) {
	d := dialDeadline
	t.Cleanup(func() { dialDeadline = d })
	dialDeadline = 2 * time.Second
	utp := peerScript("utp")
	utp.dialFor, utp.dialErr = 50*time.Millisecond, errors.New("refused")
	start := time.Now()
	_, _, _, err := DialHandshake(t.Context(), raceHash, raceAP, raceLocal, mse.Disable, Transports{UTP: utp.dial})
	if !errors.Is(err, utp.dialErr) || time.Since(start) > 500*time.Millisecond {
		t.Fatalf("err %v after %v, want uTP's failure at once", err, time.Since(start))
	}
}
