package piece

import (
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
	"github.com/itxkarthik/swarmrail/internal/webseed"
)

func TestStateFilePathIncludesShortInfoHash(t *testing.T) {
	var infoHash [20]byte
	copy(infoHash[:], []byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab})

	got := StateFilePath("downloads", "example", infoHash)
	want := filepath.Join("downloads", "example.0123456789ab.gtstate")
	if got != want {
		t.Fatalf("StateFilePath() = %q, want %q", got, want)
	}
}

func TestLoadVerifiedResumeResetsMissingSingleFilePieces(t *testing.T) {
	piece0 := []byte("abcd")
	piece1 := []byte("efgh")
	tf := resumeTestTorrent("payload.bin", piece0, piece1)
	dir := t.TempDir()
	statePath := StateFilePath(dir, tf.Name, tf.InfoHash)
	if err := SaveResume(statePath, tf.InfoHash, []bool{true, true}, nil); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, tf.Name), piece0, 0o644); err != nil {
		t.Fatal(err)
	}

	state, report, err := verifyResume(t, dir, tf)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Completed[0] || state.Completed[1] {
		t.Fatalf("completed = %v, want [true false]", state.Completed)
	}
	if report.ResetPieces != 1 {
		t.Fatalf("ResetPieces = %d, want 1", report.ResetPieces)
	}
}

func TestLoadVerifiedResumeReadsPiecesAcrossMultipleFiles(t *testing.T) {
	piece0 := []byte("abcd")
	piece1 := []byte("efgh")
	tf := resumeTestTorrent("bundle", piece0, piece1)
	tf.Files = []torrent.FileEntry{
		{Length: 3, Path: []string{"one.bin"}},
		{Length: 5, Path: []string{"two.bin"}},
	}
	dir := t.TempDir()
	base := filepath.Join(dir, tf.Name)
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "one.bin"), []byte("abc"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "two.bin"), []byte("defgh"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := SaveResume(StateFilePath(dir, tf.Name, tf.InfoHash), tf.InfoHash, []bool{true, true}, nil); err != nil {
		t.Fatal(err)
	}

	state, report, err := verifyResume(t, dir, tf)
	if err != nil {
		t.Fatal(err)
	}
	if got := CountCompleted(state.Completed); got != 2 || report.ResetPieces != 0 {
		t.Fatalf("completed=%v reset=%d, want both verified", state.Completed, report.ResetPieces)
	}
}

func TestLoadVerifiedResumeMigratesLegacyState(t *testing.T) {
	piece0 := []byte("abcd")
	tf := resumeTestTorrent("legacy.bin", piece0)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, tf.Name), piece0, 0o644); err != nil {
		t.Fatal(err)
	}
	legacy := LegacyStateFilePath(dir, tf.Name)
	if err := SaveResume(legacy, tf.InfoHash, []bool{true}, nil); err != nil {
		t.Fatal(err)
	}

	state, report, err := verifyResume(t, dir, tf)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Completed[0] {
		t.Fatalf("state=%v report=%+v, want migrated verified state", state.Completed, report)
	}
	if _, err := os.Stat(legacy); !os.IsNotExist(err) {
		t.Fatalf("legacy state still exists: %v", err)
	}
	if _, err := os.Stat(StateFilePath(dir, tf.Name, tf.InfoHash)); err != nil {
		t.Fatalf("migrated state missing: %v", err)
	}
}

func TestSaveResumeLeavesNoTemporaryFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.gtstate")
	if err := SaveResume(path, [20]byte{1}, []bool{true}, nil); err != nil {
		t.Fatal(err)
	}
	if err := SaveResume(path, [20]byte{1}, []bool{false}, nil); err != nil {
		t.Fatalf("replacing existing state: %v", err)
	}
	state, err := LoadResume(path, [20]byte{1}, 1)
	if err != nil || len(state.Completed) != 1 || state.Completed[0] {
		t.Fatalf("replacement state = %+v, err=%v", state, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.Contains(entry.Name(), ".tmp-") {
			t.Fatalf("temporary state file left behind: %s", entry.Name())
		}
	}
}

func resumeTestTorrent(name string, pieces ...[]byte) *torrent.TorrentFile {
	hashes := make([][20]byte, len(pieces))
	var total int64
	for i, data := range pieces {
		hashes[i] = sha1.Sum(data)
		total += int64(len(data))
	}
	var infoHash [20]byte
	copy(infoHash[:], []byte(name))
	return &torrent.TorrentFile{
		Name: name, InfoHash: infoHash, PieceLength: int64(len(pieces[0])),
		Length: total, PieceHashes: hashes,
	}
}

func TestResumeVerifiesAcrossPadFile(t *testing.T) {
	payload := []byte("abc\x00defg")
	tf := resumeTestTorrent("bundle", payload)
	tf.Files = []torrent.FileEntry{
		{Length: 3, Path: []string{"a"}},
		{Length: 1, Path: []string{".pad", "1"}, Pad: true},
		{Length: 4, Path: []string{"b"}},
	}
	dir := t.TempDir()
	base := filepath.Join(dir, tf.Name)
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{"a": "abc", "b": "defg"} {
		if err := os.WriteFile(filepath.Join(base, name), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := SaveResume(StateFilePath(dir, tf.Name, tf.InfoHash), tf.InfoHash, []bool{true}, nil); err != nil {
		t.Fatal(err)
	}
	state, report, err := verifyResume(t, dir, tf)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Completed[0] || report.ResetPieces != 0 {
		t.Fatalf("completed=%v reset=%d, want the piece kept", state.Completed, report.ResetPieces)
	}
}

// BEP 3: "downloaded" counts bytes fetched since the started event, so
// pieces resumed from disk must not be reported again.
func TestSessionDownloadedExcludesResumedPieces(t *testing.T) {
	piece0, piece1 := []byte("abcd"), []byte("ef")
	tf := &torrent.TorrentFile{
		Name: "out.bin", Length: 6, PieceLength: 4,
		PieceHashes: [][20]byte{sha1.Sum(piece0), sha1.Sum(piece1)},
	}
	m := NewManager(tf, nil)
	m.SetCompleted([]bool{true, false}) // piece 0 resumed from disk
	m.webseeds = []webseed.Source{&fakeWebSeed{pieces: map[uint32][]byte{1: piece1}}}

	if err := m.Run(context.Background(), NewMemStorage(tf.Length), nil); err != nil {
		t.Fatal(err)
	}
	if got := m.SessionDownloadedBytes(); got != uint64(len(piece1)) {
		t.Fatalf("SessionDownloadedBytes() = %d, want %d", got, len(piece1))
	}
	if got := m.CompletedBytes(); got != 6 {
		t.Fatalf("CompletedBytes() = %d, want 6", got)
	}
}

// #25: a 10,000-piece state is a packed bitfield, not a JSON bool per piece.
func TestSaveResumeWritesPackedBitfield(t *testing.T) {
	completed := make([]bool, 10000)
	for i := range completed {
		completed[i] = i%2 == 0
	}
	path := filepath.Join(t.TempDir(), "s.gtstate")
	if err := SaveResume(path, [20]byte{1}, completed, nil); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) >= 2048 || strings.Contains(string(data), `"completed"`) {
		t.Fatalf("state is %d bytes (want < 2048, no \"completed\" key)", len(data))
	}
	state, err := LoadResume(path, [20]byte{1}, len(completed))
	if err != nil || !slices.Equal(state.Completed, completed) {
		t.Fatalf("round trip lost pieces (err=%v)", err)
	}
}

// Files written before #25 hold "completed": [bools]; they must still load.
func TestLoadResumeReadsLegacyBoolArray(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.gtstate")
	legacy := fmt.Sprintf(`{"info_hash":"%040x","completed":[true,false,true]}`, [20]byte{1})
	if err := os.WriteFile(path, []byte(legacy), 0o644); err != nil {
		t.Fatal(err)
	}
	state, err := LoadResume(path, [20]byte{1}, 3)
	if err != nil || !slices.Equal(state.Completed, []bool{true, false, true}) {
		t.Fatalf("state = %+v, err = %v", state, err)
	}
}

func TestLoadResumeRejectsShortBitfield(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.gtstate")
	if err := SaveResume(path, [20]byte{1}, make([]bool, 8), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadResume(path, [20]byte{1}, 9); err == nil {
		t.Fatal("a 1-byte bitfield loaded for 9 pieces")
	}
}

// verifyResume runs LoadVerifiedResume over the files in dir, as main does.
func verifyResume(t *testing.T, dir string, tf *torrent.TorrentFile) (*ResumeState, ResumeReport, error) {
	t.Helper()
	store, err := OpenFileStorage(dir, tf, true, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return LoadVerifiedResume(context.Background(), dir, tf, store)
}

// servePieces starts m on a scripted peer that has every piece and answers
// the first n requests.
func servePieces(t *testing.T, m *Manager, tf *torrent.TorrentFile, payload []byte, n int) <-chan error {
	t.Helper()
	pc, sp := newScriptedPeer(t, tf)
	sp.send(&peer.Message{ID: peer.MsgBitfield, Payload: peer.BuildBitfieldBytes(slices.Repeat([]bool{true}, len(tf.PieceHashes)))})
	sp.send(&peer.Message{ID: peer.MsgUnchoke})
	m.AddPeers([]*peer.PeerConnection{pc})
	_, done := startDownload(t, m)
	go func() {
		for range n {
			w, ok := sp.nextRequest(2 * time.Second)
			if !ok {
				return
			}
			off := w.Index * blockSize
			sp.send(peer.BuildPiece(uint32(w.Index), uint32(w.Begin), payload[off:off+w.Length]))
		}
	}()
	return done
}

// #25: progress is saved on a timer, not after every piece.
func TestResumeNotSavedPerPiece(t *testing.T) {
	tf, payload := oneBlockPieces(8)
	m := NewManager(tf, nil)
	path := filepath.Join(t.TempDir(), "s.gtstate")
	m.SetResumePath(path)
	m.saveEvery = time.Hour
	servePieces(t, m, tf, payload, 7)
	waitFor(t, 2*time.Second, func() bool { return CountCompleted(m.Completed()) == 7 })
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("state saved before the save timer fired (err=%v)", err)
	}
}

func TestResumeSavedOnTimer(t *testing.T) {
	tf, payload := oneBlockPieces(8)
	m := NewManager(tf, nil)
	path := filepath.Join(t.TempDir(), "s.gtstate")
	m.SetResumePath(path)
	m.saveEvery = 20 * time.Millisecond
	servePieces(t, m, tf, payload, 1)
	waitFor(t, 2*time.Second, func() bool {
		state, err := LoadResume(path, tf.InfoHash, 8)
		return err == nil && CountCompleted(state.Completed) == 1
	})
}

func TestResumeSavedOnCompletion(t *testing.T) {
	tf, payload := oneBlockPieces(8)
	m := NewManager(tf, nil)
	path := filepath.Join(t.TempDir(), "s.gtstate")
	m.SetResumePath(path)
	m.saveEvery = time.Hour
	if err := <-servePieces(t, m, tf, payload, 8); err != nil {
		t.Fatal(err)
	}
	state, err := LoadResume(path, tf.InfoHash, 8)
	if err != nil || CountCompleted(state.Completed) != 8 {
		t.Fatalf("state after completion = %+v, err = %v", state, err)
	}
}

// Hashing a large payload takes minutes; a cancelled ctx stops it.
func TestRecheckStopsWhenCancelled(t *testing.T) {
	tf := &torrent.TorrentFile{Name: "x", Length: 8, PieceLength: 4, PieceHashes: make([][20]byte, 2)}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Recheck(ctx, tf, NewMemStorage(tf.Length)); !errors.Is(err, context.Canceled) {
		t.Fatalf("Recheck with a cancelled ctx = %v, want context.Canceled", err)
	}
}

// The all-zero scan reads the whole payload: Ctrl-C stops it.
func TestFilesAllZeroStopsWhenCancelled(t *testing.T) {
	dir := t.TempDir()
	tf := &torrent.TorrentFile{Name: "z", Length: 8, PieceLength: 8, PieceHashes: make([][20]byte, 1)}
	if err := os.WriteFile(filepath.Join(dir, "z"), make([]byte, 8), 0o644); err != nil {
		t.Fatal(err)
	}
	if zero, err := FilesAllZero(t.Context(), dir, tf); !zero || err != nil {
		t.Fatalf("zero file: %v, %v; want true, nil", zero, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := FilesAllZero(ctx, dir, tf); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: err %v, want context.Canceled", err)
	}
}

// syncStorage records, at each Sync, what the resume file at path says.
type syncStorage struct {
	*MemStorage
	path, ih string
	err      error
	seen     [][]bool
	during   func() // runs inside Sync, as a write landing mid-flush
}

func (s *syncStorage) Sync() error {
	var ih torrent.InfoHash
	copy(ih[:], s.ih)
	st, err := LoadResume(s.path, ih, 2)
	if err == nil {
		s.seen = append(s.seen, st.Completed)
	}
	if s.during != nil {
		s.during()
	}
	return s.err
}

// newSyncManager is a manager of a 2-piece torrent with piece 0 just
// completed and a resume file in dir still listing none.
func newSyncManager(t *testing.T, dir string, syncErr error) (*Manager, *syncStorage, string) {
	t.Helper()
	tf := resumeTestTorrent("payload.bin", []byte("abcd"), []byte("efgh"))
	path := StateFilePath(dir, tf.Name, tf.InfoHash)
	if err := SaveResume(path, tf.InfoHash, []bool{false, false}, nil); err != nil {
		t.Fatal(err)
	}
	m := NewManager(tf, nil)
	m.SetResumePath(path)
	m.SetCompleted([]bool{true, false})
	return m, &syncStorage{MemStorage: NewMemStorage(tf.Length), path: path, ih: string(tf.InfoHash[:]), err: syncErr}, path
}

func TestSyncBeforeResume(t *testing.T) {
	m, store, path := newSyncManager(t, t.TempDir(), nil)
	m.saveResume(store)
	if len(store.seen) != 1 || store.seen[0][0] {
		t.Fatalf("at Sync the resume file said %v; want it not yet listing piece 0", store.seen)
	}
	var ih torrent.InfoHash
	copy(ih[:], store.ih)
	if st, err := LoadResume(path, ih, 2); err != nil || !st.Completed[0] {
		t.Fatalf("after the save: %v, %v; want piece 0 listed", st, err)
	}
}

func TestSyncFailureKeepsSnapshot(t *testing.T) {
	dir := t.TempDir()
	m, store, path := newSyncManager(t, dir, errors.New("disk gone"))
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m.saveResume(store)
	if after, _ := os.ReadFile(path); string(after) != string(before) {
		t.Fatalf("resume file changed after a failed Sync: %s → %s", before, after)
	}
}

// Fast resume trusts the saved pieces only while every payload file has
// the size and modification time it had when they were saved.
func TestLoadFastResume(t *testing.T) {
	tf := resumeTestTorrent("payload.bin", []byte("abcd"), []byte("efgh"))
	dir := t.TempDir()
	file, path := filepath.Join(dir, tf.Name), StateFilePath(dir, tf.Name, tf.InfoHash)
	if err := os.WriteFile(file, []byte("abcdefgh"), 0o644); err != nil {
		t.Fatal(err)
	}
	save := func(files []FileStamp) {
		t.Helper()
		if err := SaveResume(path, tf.InfoHash, []bool{true, false}, files); err != nil {
			t.Fatal(err)
		}
	}
	save(Stamps(dir, tf))
	if got, ok := LoadFastResume(dir, tf); !ok || !slices.Equal(got, []bool{true, false}) {
		t.Fatalf("stamped: %v %v", got, ok)
	}
	save(nil)
	if _, ok := LoadFastResume(dir, tf); ok {
		t.Fatal("trusted a state without file stamps")
	}
	save(Stamps(dir, tf))
	if err := os.Chtimes(file, time.Now(), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, ok := LoadFastResume(dir, tf); ok {
		t.Fatal("trusted a file whose mtime changed")
	}
	save(Stamps(dir, tf))
	if err := os.Truncate(file, 4); err != nil {
		t.Fatal(err)
	}
	if _, ok := LoadFastResume(dir, tf); ok {
		t.Fatal("trusted a file whose size changed")
	}
	save(nil)
	os.Remove(file)
	if Stamps(dir, tf) != nil {
		t.Fatal("stamped a missing file")
	}
	if _, ok := LoadFastResume(dir, tf); ok {
		t.Fatal("trusted no stamps against no files")
	}
}

// A piece completed while the payload flushes may not be on disk yet: the
// save that follows must not list it.
func TestPieceDuringSyncNotSaved(t *testing.T) {
	m, store, path := newSyncManager(t, t.TempDir(), nil)
	store.during = func() { m.SetCompleted([]bool{true, true}) }
	m.saveResume(store)
	var ih torrent.InfoHash
	copy(ih[:], store.ih)
	if st, err := LoadResume(path, ih, 2); err != nil || !st.Completed[0] || st.Completed[1] {
		t.Fatalf("saved %v, %v; want [true false]", st, err)
	}
}

// Pad files are never on disk: they do not stop a fast resume.
func TestStampsSkipPadFiles(t *testing.T) {
	dir := t.TempDir()
	tf := &torrent.TorrentFile{Name: "d", Length: 8, PieceLength: 4, PieceHashes: make([][20]byte, 2), Files: []torrent.FileEntry{
		{Path: []string{"a"}, Length: 3}, {Path: []string{".pad", "1"}, Length: 1, Pad: true}, {Path: []string{"b"}, Length: 4}}}
	store, err := OpenFileStorage(dir, tf, true, false)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if got := Stamps(dir, tf); len(got) != 2 || got[0].Size != 3 || got[1].Size != 4 {
		t.Fatalf("stamps %+v, want a's and b's", got)
	}
}

// A save stamps anew only the files its new pieces were written to: a file
// changed by another program keeps its old stamp, and so is checked.
func TestSaveStampsOnlyWrittenFiles(t *testing.T) {
	dir := t.TempDir()
	tf := &torrent.TorrentFile{Name: "d", Length: 8, PieceLength: 4, PieceHashes: make([][20]byte, 2), Files: []torrent.FileEntry{
		{Path: []string{"a"}, Length: 4}, {Path: []string{"b"}, Length: 4}}}
	store, err := OpenFileStorage(dir, tf, true, false)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	m := NewManager(tf, nil)
	m.SetCompleted([]bool{true, false})
	m.SetResumePath(StateFilePath(dir, tf.Name, tf.InfoHash))
	m.SetStamps(Stamps(dir, tf))
	touch := func(name string) {
		t.Helper()
		if err := os.Chtimes(filepath.Join(dir, "d", name), time.Now(), time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	touch("b") // our write of piece 1
	m.SetCompleted([]bool{true, true})
	m.saveResume(store)
	if got, ok := LoadFastResume(dir, tf); !ok || !got[1] {
		t.Fatalf("after our own write: %v %v", got, ok)
	}
	touch("a") // another program
	m.saveResume(store)
	if _, ok := LoadFastResume(dir, tf); ok {
		t.Fatal("trusted a file another program changed")
	}
}

// slowSync is a storage whose flush lasts until release closes.
type slowSync struct {
	*MemStorage
	syncing chan struct{}
	release chan struct{}
}

func (s *slowSync) Sync() error {
	select {
	case s.syncing <- struct{}{}:
	default:
	}
	<-s.release
	return nil
}

// A slow disk's flush does not hold up the download.
func TestDownloadGoesOnDuringSave(t *testing.T) {
	tf, payload := oneBlockPieces(8)
	m := NewManager(tf, nil)
	m.SetResumePath(filepath.Join(t.TempDir(), "s.gtstate"))
	m.saveEvery = 10 * time.Millisecond
	store := &slowSync{NewMemStorage(tf.Length), make(chan struct{}, 1), make(chan struct{})}
	pc, sp := newScriptedPeer(t, tf)
	sp.send(&peer.Message{ID: peer.MsgBitfield, Payload: peer.BuildBitfieldBytes(slices.Repeat([]bool{true}, 8))})
	sp.send(&peer.Message{ID: peer.MsgUnchoke})
	m.AddPeers([]*peer.PeerConnection{pc})
	done := make(chan error, 1)
	go func() { done <- m.Run(t.Context(), store, nil) }()
	answer := func(n int) {
		for range n {
			w, ok := sp.nextRequest(2 * time.Second)
			if !ok {
				return
			}
			off := w.Index * blockSize
			sp.send(peer.BuildPiece(uint32(w.Index), uint32(w.Begin), payload[off:off+w.Length]))
		}
	}
	answer(1)
	<-store.syncing // the timer's save is flushing
	answer(6)
	ok := false
	for deadline := time.Now().Add(2 * time.Second); !ok && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		ok = CountCompleted(m.Completed()) == 7
	}
	close(store.release)
	answer(1)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("no piece completed while the disk was flushing")
	}
}

// A name that is not UTF-8 resumes as fast as any other.
func TestFastResumeRawName(t *testing.T) {
	dir := t.TempDir()
	tf := resumeTestTorrent("caf\xe9", []byte("abcd"))
	if err := os.WriteFile(filepath.Join(dir, tf.Name), []byte("abcd"), 0o644); err != nil {
		t.Skip(err) // a disk with UTF-8 names only
	}
	if err := SaveResume(StateFilePath(dir, tf.Name, tf.InfoHash), tf.InfoHash, []bool{true}, Stamps(dir, tf)); err != nil {
		t.Fatal(err)
	}
	if _, ok := LoadFastResume(dir, tf); !ok {
		t.Fatal("the file would be hashed again at every start")
	}
}

// stopOnWrite ends the loop right after a piece reaches the disk.
type stopOnWrite struct {
	*MemStorage
	stop chan struct{}
}

func (s stopOnWrite) WriteAt(p []byte, off int64) (int, error) {
	defer close(s.stop)
	return s.MemStorage.WriteAt(p, off)
}

// A piece written as the loop stops still counts: unrecorded, its file
// would no longer match its stamp and cost a full check at the next start.
func TestPieceWrittenAtStopCounts(t *testing.T) {
	tf := resumeTestTorrent("payload.bin", []byte("abcd"), []byte("efgh"))
	m := NewManager(tf, nil)
	store := stopOnWrite{MemStorage: NewMemStorage(tf.Length)}
	l := newLoop(m, nil)
	store.stop = l.stop
	l.disk = store
	l.store(1, []byte("efgh"))
	l.storing.Wait()
	if got := m.Completed(); got[0] || !got[1] {
		t.Fatalf("completed %v, want only piece 1", got)
	}
}
