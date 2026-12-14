package session

import (
	"errors"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// failOnce makes the first Accept fail the way EMFILE does.
type failOnce struct {
	net.Listener
	failed atomic.Bool
	err    error // returned by the first Accept instead of EMFILE
}

func (f *failOnce) Accept() (net.Conn, error) {
	if f.failed.CompareAndSwap(false, true) {
		if f.err != nil {
			return nil, f.err
		}
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept", syscall.EMFILE)}
	}
	return f.Listener.Accept()
}

// A failed Accept (out of file descriptors while seeding) must not stop
// the listener for good: it backs off and keeps accepting.
func TestPeerListenerSurvivesAcceptError(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "retry", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
	l, err := NewPeerListener("127.0.0.1:0", tf, [20]byte{2}, piece.NewManager(tf, nil))
	if err != nil {
		t.Fatal(err)
	}
	l.listener = &failOnce{Listener: l.listener}
	done := make(chan error, 1)
	go func() { done <- l.Run(t.Context()) }()

	conn, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	deadline := time.Now().Add(2 * time.Second)
	for l.Snapshot().ActiveHandshakes == 0 { // our raw conn sends no handshake: it stays in progress
		select {
		case err := <-done:
			t.Fatalf("listener stopped after an Accept error: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("connection never accepted after the Accept error")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if l.Snapshot().AcceptError == "" {
		t.Fatal("the Accept error was not recorded")
	}
	// A peer that fails its handshake is a rejection, not a listener failure.
	conn.Close()
	waitRejected := time.Now().Add(2 * time.Second)
	for l.Snapshot().Rejected == 0 && time.Now().Before(waitRejected) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := l.Snapshot().AcceptError; got != "accept tcp: accept: too many open files" {
		t.Fatalf("AcceptError = %q after a rejected peer; want only Accept failures there", got)
	}
}

// An error that is not temporary stops the listener and is returned, rather
// than retried forever while claiming to accept.
func TestPeerListenerStopsOnPermanentAcceptError(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "retry", Length: 4, PieceLength: 4, PieceHashes: make([][20]byte, 1), InfoHash: [20]byte{1}}
	l, err := NewPeerListener("127.0.0.1:0", tf, [20]byte{2}, piece.NewManager(tf, nil))
	if err != nil {
		t.Fatal(err)
	}
	broken := errors.New("socket is broken")
	l.listener = &failOnce{Listener: l.listener, err: broken}
	done := make(chan error, 1)
	go func() { done <- l.Run(t.Context()) }()
	select {
	case err := <-done:
		if !errors.Is(err, broken) {
			t.Fatalf("Run = %v, want %v", err, broken)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("listener kept retrying a permanent Accept error")
	}
	if l.Snapshot().Running {
		t.Fatal("listener still reports Running")
	}
}
