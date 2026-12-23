//go:build live

package client

// Interop over uTP (BEP 29) with qBittorrent (libtorrent) and Transmission
// (libutp) on loopback, TCP off on both sides: each remote seeds to
// SwarmRail and leeches from it, and each transfer is cut once and resumed.
// Run: go test -tags live -run Interop -v ./internal/client

import (
	"bytes"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/bencode"
	"github.com/itxkarthik/swarmrail/internal/piece"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// remote is another BitTorrent client driven through its API, holding one
// torrent.
type remote interface {
	add(t *testing.T, raw []byte, ih [20]byte, dir string, seed bool) // dir holds the payload
	progress(t *testing.T) float64
	transports(t *testing.T) []string // "utp" or "tcp", per connected peer
	reannounce(t *testing.T)
	port() int
}

func TestInteropQBittorrentDownload(t *testing.T)  { interopDownload(t, startQBit(t, false)) }
func TestInteropQBittorrentUpload(t *testing.T)    { interopUpload(t, startQBit(t, false)) }
func TestInteropTransmissionDownload(t *testing.T) { interopDownload(t, startTransmission(t)) }
func TestInteropTransmissionUpload(t *testing.T)   { interopUpload(t, startTransmission(t)) }

// TestInteropFallback: qBittorrent takes TCP only, so SwarmRail's uTP dial
// gets no answer and TCP takes over.
func TestInteropFallback(t *testing.T) {
	r := startQBit(t, true)
	ft, url := lanTracker(t)
	raw, tf, payload := interopTorrent(t, url)
	seedRemote(t, r, ft, raw, tf, payload)
	cfg := utpConfig(t, Config{OutputDir: t.TempDir(), NoSeed: true, MaxDown: 4e6}) // slow enough to watch
	cfg.UTPOnly = false
	leecher := start(t, tf, cfg)
	eventually(t, "a TCP source", time.Minute, func() bool { return hasTransport(leecher.Stats().Sources, "tcp") })
	if hasTransport(leecher.Stats().Sources, "utp") {
		t.Fatal("a uTP source on a TCP-only remote")
	}
	if err := waitDone(t, leecher, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	checkFile(t, filepath.Join(cfg.OutputDir, tf.Name), payload)
}

func interopDownload(t *testing.T, r remote) {
	ft, url := lanTracker(t)
	raw, tf, payload := interopTorrent(t, url)
	seedRemote(t, r, ft, raw, tf, payload)
	out := t.TempDir()

	cfg := utpConfig(t, Config{OutputDir: out, NoSeed: true, MaxDown: 4e6}) // ~5 s: time to cut it
	leecher := start(t, tf, cfg)
	eventually(t, "a quarter downloaded", time.Minute, func() bool { return leecher.Stats().Completed >= uint64(tf.Length/4) })
	utpOnly(t, "SwarmRail", sourceTransports(leecher.Stats().Sources))
	utpOnly(t, "remote", r.transports(t))
	leecher.Close()

	leecher = start(t, tf, utpConfig(t, Config{OutputDir: out, NoSeed: true, MaxDown: 4e6})) // slow enough to watch
	eventually(t, "a source after reconnecting", time.Minute, func() bool { return len(leecher.Stats().Sources) > 0 })
	utpOnly(t, "SwarmRail", sourceTransports(leecher.Stats().Sources))
	if err := waitDone(t, leecher, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	checkFile(t, filepath.Join(out, tf.Name), payload)
}

func interopUpload(t *testing.T, r remote) {
	if _, ok := r.(*transmission); ok && hostIP().IsLoopback() {
		t.Skip("Transmission takes no loopback peers from a tracker, and this host has no other address")
	}
	ft, url := lanTracker(t)
	raw, tf, payload := interopTorrent(t, url)
	dir := t.TempDir()

	seeder := newSeeder(t, tf, payload, utpConfig(t, Config{MaxUp: 4e6})) // ~5 s: time to cut it
	seeder.Start(t.Context())
	eventually(t, "seeder announce", 10*time.Second, func() bool { return len(ft.events(int(seeder.Stats().Port))) > 0 })
	r.add(t, raw, tf.InfoHash, dir, false)
	eventually(t, "remote has a quarter", time.Minute, func() bool { return r.progress(t) >= 0.25 })
	utpOnly(t, "SwarmRail", sourceTransports(seeder.Stats().Sources))
	utpOnly(t, "remote", r.transports(t))
	seeder.Close()

	seeder = newSeeder(t, tf, payload, utpConfig(t, Config{MaxUp: 4e6})) // slow enough to watch
	defer seeder.Close()
	seeder.Start(t.Context())
	eventually(t, "seeder announce", 10*time.Second, func() bool { return len(ft.events(int(seeder.Stats().Port))) > 0 })
	// The remote learns the new port from the tracker; Transmission refuses
	// a manual announce for a while after the last one, so keep asking.
	asked := time.Time{}
	eventually(t, "remote complete", 4*time.Minute, func() bool {
		if time.Since(asked) > 15*time.Second {
			r.reannounce(t)
			asked = time.Now()
		}
		if len(seeder.Stats().Sources) > 0 {
			utpOnly(t, "SwarmRail", sourceTransports(seeder.Stats().Sources))
		}
		return r.progress(t) == 1
	})
	checkFile(t, filepath.Join(dir, tf.Name), payload)
}

// hostIP is a non-loopback address of this host, IPv4 first, then IPv6
// (not link-local), else 127.0.0.1.
func hostIP() net.IP {
	var v6 net.IP
	ifaces, _ := net.Interfaces()
	for _, ifc := range ifaces {
		if ifc.Flags&net.FlagUp == 0 || ifc.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, _ := ifc.Addrs()
		for _, a := range addrs {
			n, ok := a.(*net.IPNet)
			switch {
			case !ok || !n.IP.IsGlobalUnicast():
			case n.IP.To4() != nil:
				return n.IP.To4()
			case v6 == nil:
				v6 = n.IP
			}
		}
	}
	if v6 != nil {
		return v6
	}
	return net.IPv4(127, 0, 0, 1).To4()
}

// lanTracker is a fakeTracker handing out peers at hostIP, in peers6
// (BEP 7) for IPv6: Transmission drops loopback peers from a tracker.
func lanTracker(t *testing.T) (*fakeTracker, string) {
	t.Helper()
	ip, key := hostIP(), "peers"
	if ip.To4() == nil {
		key = "peers6"
	}
	ft := &fakeTracker{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		port, _ := strconv.Atoi(q.Get("port"))
		ft.mu.Lock()
		var compact []byte
		for _, a := range ft.seen {
			if a.port != port {
				compact = binary.BigEndian.AppendUint16(append(compact, ip...), uint16(a.port))
			}
		}
		ft.seen = append(ft.seen, announce{port: port, event: q.Get("event"), left: q.Get("left")})
		ft.mu.Unlock()
		body, _ := bencode.Marshal(map[string]any{"interval": int64(1800), key: string(compact)})
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return ft, srv.URL + "/announce"
}

// interopTorrent is a fresh 20 MiB single-file torrent of random data.
func interopTorrent(t *testing.T, trackerURL string) ([]byte, *torrent.TorrentFile, []byte) {
	t.Helper()
	const size, pieceLen = 20 << 20, 256 << 10
	payload := make([]byte, size)
	rand.Read(payload)
	var pieces []byte
	for i := 0; i < size; i += pieceLen {
		h := sha1.Sum(payload[i : i+pieceLen])
		pieces = append(pieces, h[:]...)
	}
	raw, err := bencode.Marshal(map[string]any{
		"announce": trackerURL,
		"info": map[string]any{"name": "interop.bin", "length": int64(size),
			"piece length": int64(pieceLen), "pieces": string(pieces)},
	})
	if err != nil {
		t.Fatal(err)
	}
	tf, err := torrent.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return raw, tf, payload
}

func seedRemote(t *testing.T, r remote, ft *fakeTracker, raw []byte, tf *torrent.TorrentFile, payload []byte) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, tf.Name), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	r.add(t, raw, tf.InfoHash, dir, true)
	eventually(t, "remote seeding", time.Minute, func() bool { return r.progress(t) == 1 && len(ft.events(r.port())) > 0 })
}

func start(t *testing.T, tf *torrent.TorrentFile, cfg Config) *Torrent {
	t.Helper()
	tor, err := New(t.Context(), tf, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tor.Close() })
	tor.Start(t.Context())
	return tor
}

func sourceTransports(sources []piece.SourceSnapshot) []string {
	var out []string
	for _, s := range sources {
		if s.Kind == piece.SourcePeer {
			out = append(out, s.Transport)
		}
	}
	return out
}

func hasTransport(sources []piece.SourceSnapshot, tr string) bool {
	for _, got := range sourceTransports(sources) {
		if got == tr {
			return true
		}
	}
	return false
}

func utpOnly(t *testing.T, who string, transports []string) {
	t.Helper()
	if len(transports) == 0 {
		t.Fatalf("%s: no peers", who)
	}
	for _, tr := range transports {
		if tr != "utp" {
			t.Fatalf("%s: peers over %v, want uTP only", who, transports)
		}
	}
}

func checkFile(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s differs from the payload", path)
	}
}

func eventually(t *testing.T, what string, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", within, what)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// freeLoopbackPort is a port free for both TCP and UDP.
func freeLoopbackPort(t *testing.T) int {
	t.Helper()
	for range 20 {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		pc, err := net.ListenPacket("udp4", fmt.Sprintf("127.0.0.1:%d", port))
		ln.Close()
		if err == nil {
			pc.Close()
			return port
		}
	}
	t.Fatal("no port free for TCP and UDP")
	return 0
}

// run starts a remote client, logging to dir/remote.log, shown if the test
// fails; it is stopped when the test ends.
func run(t *testing.T, dir, name string, args ...string) {
	t.Helper()
	if _, err := exec.LookPath(name); err != nil {
		t.Skipf("%s not installed", name)
	}
	logPath := filepath.Join(dir, "remote.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(name, args...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			cmd.Process.Kill()
			<-done
		}
		log.Close()
		if t.Failed() {
			b, _ := os.ReadFile(logPath)
			t.Logf("%s log:\n%s", name, b[max(0, len(b)-4096):])
		}
	})
}

// qbit is qBittorrent-nox through its Web API.
type qbit struct {
	base     string
	peerPort int
	hash     string
}

// startQBit runs qBittorrent with uTP only, or TCP only if tcp.
func startQBit(t *testing.T, tcp bool) *qbit {
	t.Helper()
	dir := t.TempDir()
	conf := filepath.Join(dir, "qBittorrent", "config")
	if err := os.MkdirAll(conf, 0o700); err != nil {
		t.Fatal(err)
	}
	ini := "[LegalNotice]\nAccepted=true\n\n[Preferences]\nWebUI\\Address=127.0.0.1\nWebUI\\LocalHostAuth=false\nWebUI\\CSRFProtection=false\n"
	if err := os.WriteFile(filepath.Join(conf, "qBittorrent.conf"), []byte(ini), 0o600); err != nil {
		t.Fatal(err)
	}
	web := freeLoopbackPort(t)
	run(t, dir, "qbittorrent-nox", "--profile="+dir, "--webui-port="+strconv.Itoa(web), "--confirm-legal-notice")
	q := &qbit{base: fmt.Sprintf("http://127.0.0.1:%d/api/v2/", web), peerPort: freeLoopbackPort(t)}
	eventually(t, "qBittorrent's Web API", 30*time.Second, func() bool { _, err := q.do("app/version", nil); return err == nil })
	v, _ := q.do("app/version", nil)
	t.Logf("qBittorrent %s", v)
	proto := 2 // uTP
	if tcp {
		proto = 1
	}
	prefs, _ := json.Marshal(map[string]any{
		"listen_port": q.peerPort, "bittorrent_protocol": proto, "encryption": 0, // encryption allowed
		"dht": false, "pex": false, "lsd": false, "upnp": false, "queueing_enabled": false,
		"enable_multi_connections_from_same_ip": true,
	})
	q.must(t, "app/setPreferences", url.Values{"json": {string(prefs)}})
	return q
}

func (q *qbit) do(path string, form url.Values) ([]byte, error) {
	var resp *http.Response
	var err error
	if form == nil {
		resp, err = http.Get(q.base + path)
	} else {
		resp, err = http.PostForm(q.base+path, form)
	}
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("%s: %s: %s", path, resp.Status, b)
	}
	return b, err
}

func (q *qbit) must(t *testing.T, path string, form url.Values) []byte {
	t.Helper()
	b, err := q.do(path, form)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (q *qbit) add(t *testing.T, raw []byte, ih [20]byte, dir string, seed bool) {
	t.Helper()
	q.hash = hex.EncodeToString(ih[:])
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	fw, _ := w.CreateFormFile("torrents", "interop.torrent")
	fw.Write(raw)
	w.WriteField("savepath", dir)
	w.WriteField("skip_checking", strconv.FormatBool(seed))
	w.WriteField("stopped", "false")
	w.WriteField("paused", "false")
	w.Close()
	resp, err := http.Post(q.base+"torrents/add", w.FormDataContentType(), &body)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if b, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK {
		t.Fatalf("torrents/add: %s: %s", resp.Status, b)
	}
}

func (q *qbit) progress(t *testing.T) float64 {
	t.Helper()
	var info []struct{ Progress float64 }
	if err := json.Unmarshal(q.must(t, "torrents/info?hashes="+q.hash, nil), &info); err != nil {
		t.Fatal(err)
	}
	if len(info) == 0 {
		return 0
	}
	return info[0].Progress
}

func (q *qbit) transports(t *testing.T) []string {
	t.Helper()
	var reply struct {
		Peers map[string]struct{ Connection string }
	}
	if err := json.Unmarshal(q.must(t, "sync/torrentPeers?hash="+q.hash, nil), &reply); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, p := range reply.Peers {
		switch p.Connection {
		case "μTP":
			out = append(out, "utp")
		case "BT":
			out = append(out, "tcp")
		default:
			out = append(out, p.Connection)
		}
	}
	return out
}

func (q *qbit) reannounce(t *testing.T) {
	t.Helper()
	q.must(t, "torrents/reannounce", url.Values{"hashes": {q.hash}})
}

func (q *qbit) port() int { return q.peerPort }

// transmission is transmission-daemon through its RPC.
type transmission struct {
	rpc, sid string
	peerPort int
	id       int
}

// startTransmission runs Transmission with uTP only.
func startTransmission(t *testing.T) *transmission {
	t.Helper()
	dir := t.TempDir()
	tr := &transmission{peerPort: freeLoopbackPort(t)}
	rpcPort := freeLoopbackPort(t)
	// glibc's AI_ADDRCONFIG drops 127.0.0.1 on a host with no other IPv4
	// address, and Transmission then never serves RPC there: use ::1.
	bind := "127.0.0.1"
	if hostIP().To4() == nil {
		bind = "::1"
	}
	tr.rpc = fmt.Sprintf("http://%s/transmission/rpc", net.JoinHostPort(bind, strconv.Itoa(rpcPort)))
	settings, _ := json.Marshal(map[string]any{
		"rpc-port": rpcPort, "rpc-bind-address": bind, "rpc-authentication-required": false,
		"rpc-whitelist-enabled": false, "rpc-host-whitelist-enabled": false,
		"peer-port": tr.peerPort, "peer-port-random-on-start": false, "port-forwarding-enabled": false,
		"tcp-enabled": false, "utp-enabled": true, "encryption": 1, // encryption preferred, not required
		"dht-enabled": false, "lpd-enabled": false, "pex-enabled": false,
		"download-dir": filepath.Join(dir, "dl"), "incomplete-dir-enabled": false,
	})
	if err := os.WriteFile(filepath.Join(dir, "settings.json"), settings, 0o600); err != nil {
		t.Fatal(err)
	}
	run(t, dir, "transmission-daemon", "-f", "-g", dir)
	var session struct {
		Version string `json:"version"`
	}
	eventually(t, "Transmission's RPC", 30*time.Second, func() bool { return tr.call("session-get", map[string]any{}, &session) == nil })
	t.Logf("Transmission %s", session.Version)
	return tr
}

func (tr *transmission) call(method string, args, out any) error {
	body, _ := json.Marshal(map[string]any{"method": method, "arguments": args})
	for range 2 {
		req, _ := http.NewRequest(http.MethodPost, tr.rpc, bytes.NewReader(body))
		req.Header.Set("X-Transmission-Session-Id", tr.sid)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		if resp.StatusCode == http.StatusConflict {
			tr.sid = resp.Header.Get("X-Transmission-Session-Id")
			resp.Body.Close()
			continue
		}
		var reply struct {
			Result    string
			Arguments json.RawMessage
		}
		err = json.NewDecoder(resp.Body).Decode(&reply)
		resp.Body.Close()
		if err != nil {
			return err
		}
		if reply.Result != "success" {
			return fmt.Errorf("%s: %s", method, reply.Result)
		}
		if out != nil {
			return json.Unmarshal(reply.Arguments, out)
		}
		return nil
	}
	return errors.New("transmission: no session id")
}

func (tr *transmission) must(t *testing.T, method string, args, out any) {
	t.Helper()
	if err := tr.call(method, args, out); err != nil {
		t.Fatal(err)
	}
}

func (tr *transmission) add(t *testing.T, raw []byte, _ [20]byte, dir string, seed bool) {
	t.Helper()
	var added struct {
		Torrent struct{ ID int } `json:"torrent-added"`
	}
	tr.must(t, "torrent-add", map[string]any{"metainfo": base64.StdEncoding.EncodeToString(raw),
		"download-dir": dir, "paused": seed}, &added)
	tr.id = added.Torrent.ID
	if seed { // check the payload is there, then seed it
		tr.must(t, "torrent-verify", map[string]any{"ids": []int{tr.id}}, nil)
		tr.must(t, "torrent-start", map[string]any{"ids": []int{tr.id}}, nil)
	}
}

type transmissionTorrent struct {
	PercentDone float64
	ErrorString string
	Peers       []struct{ IsUTP bool }
}

func (tr *transmission) get(t *testing.T) transmissionTorrent {
	t.Helper()
	var reply struct{ Torrents []transmissionTorrent }
	tr.must(t, "torrent-get", map[string]any{"ids": []int{tr.id},
		"fields": []string{"percentDone", "errorString", "peers"}}, &reply)
	if len(reply.Torrents) == 0 {
		return transmissionTorrent{}
	}
	if e := reply.Torrents[0].ErrorString; e != "" {
		t.Logf("Transmission: %s", e)
	}
	return reply.Torrents[0]
}

func (tr *transmission) progress(t *testing.T) float64 { return tr.get(t).PercentDone }

func (tr *transmission) transports(t *testing.T) []string {
	var out []string
	for _, p := range tr.get(t).Peers {
		out = append(out, map[bool]string{true: "utp", false: "tcp"}[p.IsUTP])
	}
	return out
}

func (tr *transmission) reannounce(t *testing.T) {
	t.Helper()
	tr.call("torrent-reannounce", map[string]any{"ids": []int{tr.id}}, nil) // refused while too soon
}

func (tr *transmission) port() int { return tr.peerPort }

// TestInteropIdle: SwarmRail and qBittorrent both lack every piece, so
// their uTP connection carries nothing; it must outlive uTP's 60 s idle
// timeout on both sides.
func TestInteropIdle(t *testing.T) {
	r := startQBit(t, false)
	ft, url := lanTracker(t)
	raw, tf, _ := interopTorrent(t, url)
	r.add(t, raw, tf.InfoHash, t.TempDir(), false)
	eventually(t, "remote announce", time.Minute, func() bool { return len(ft.events(r.port())) > 0 })
	leecher := start(t, tf, utpConfig(t, Config{OutputDir: t.TempDir()}))
	eventually(t, "the uTP connection", time.Minute, func() bool { return len(leecher.Stats().Sources) > 0 })
	ep := leecher.Stats().Sources[0].Endpoint
	for end := time.Now().Add(210 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Second) {
		src := leecher.Stats().Sources
		if len(src) != 1 || src[0].Endpoint != ep || src[0].Transport != "utp" {
			t.Fatalf("after %v idle: sources %+v, want the one uTP connection to %s", 210*time.Second-time.Until(end), src, ep)
		}
	}
	utpOnly(t, "remote", r.transports(t))
}
