package client

import (
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/pex"
	"github.com/itxkarthik/swarmrail/internal/piece"
)

// connectedTo reports a connection to the peer listening at ap, whoever dialled.
func connectedTo(tor *Torrent, ap netip.AddrPort) bool {
	return slices.ContainsFunc(tor.m.Peers(), func(pc *peer.PeerConnection) bool {
		adv, _, ok := pex.Advertised(pc)
		return ok && adv == ap && pc.Active()
	})
}

// L2 knows only L1; L1 knows S. PEX from L1 must lead L2 to S.
func TestPEXThreePeers(t *testing.T) {
	saved := pexInterval
	t.Cleanup(func() { pexInterval = saved }) // after the torrents close
	pexInterval = 100 * time.Millisecond
	tf, payload := infoTorrent(t, "pex.bin")
	// S has half the pieces, so nobody completes: a finished peer drops
	// seeds and dials nobody, which would hide what PEX did.
	half := int64(2 * tf.PieceLength)
	store := piece.NewMemStorage(tf.Length)
	store.WriteAt(payload[:half], 0)
	dir := t.TempDir()
	if err := piece.SaveResume(piece.StateFilePath(dir, tf.Name, tf.InfoHash), tf.InfoHash, []bool{true, true, false, false}); err != nil {
		t.Fatal(err)
	}
	s, err := New(t.Context(), tf, Config{OutputDir: dir, Storage: store})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	s.Start(t.Context())
	seed := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), s.Stats().Port)
	leech := func(peers ...netip.AddrPort) *Torrent {
		tor, err := New(t.Context(), tf, Config{OutputDir: t.TempDir(), Storage: piece.NewMemStorage(tf.Length), Peers: peers})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { tor.Close() })
		tor.Start(t.Context())
		return tor
	}
	l1 := leech(seed)
	l1Addr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), l1.Stats().Port)
	l2 := leech(l1Addr)
	waitUntil(t, "L2 to connect to S, heard of by PEX", func() bool { return connectedTo(l2, seed) })
}

func TestPrivateTorrentNoLSD(t *testing.T) {
	tf := &torrent.TorrentFile{}
	on := &Torrent{cfg: Config{LSD: true}, tf: tf}
	if !on.useLSD() || (&Torrent{tf: tf}).useLSD() {
		t.Fatal("public torrent: LSD should follow Config.LSD")
	}
	tf.Private = true
	if on.useLSD() {
		t.Fatal("private torrent uses LSD")
	}
}

func TestPrivateTorrentNoPEX(t *testing.T) {
	tf, payload := infoTorrent(t, "private.bin")
	tf.Private = true
	tor := newSeeder(t, tf, payload, Config{})
	defer tor.Close()
	opts := tor.peerOptions()
	if _, ok := opts.Handshake.M["ut_pex"]; ok {
		t.Fatalf("private torrent offers ut_pex: %v", opts.Handshake.M)
	}
	// A ut_pex message reaching a private torrent is dropped before any use
	// of the connection, so a nil one is safe.
	opts.OnExtended(nil, peer.ExtPEXID, pex.Encode(map[netip.AddrPort]byte{netip.MustParseAddrPort("10.0.0.1:1"): 0}, nil))
}
