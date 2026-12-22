package torrent

import (
	"bytes"
	"crypto/sha1"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

func TestParseRealTorrent(t *testing.T) {
	data, err := os.ReadFile("testdata/big-buck-bunny.torrent")
	if err != nil {
		t.Fatal(err)
	}

	tf, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}

	if tf.Name == "" || tf.PieceLength == 0 || len(tf.PieceHashes) == 0 {
		t.Fatalf("bad parse: %+v", tf)
	}
}

func TestParseWebSeedFields(t *testing.T) {
	hash := sha1.Sum([]byte("test"))
	raw := fmt.Sprintf("d8:announce14:http://tracker8:url-listl14:http://seed/a/14:http://seed/b/e9:httpseedsl19:http://seed/script/e4:infod6:lengthi4e4:name4:test12:piece lengthi4e6:pieces20:%see", string(hash[:]))

	tf, err := Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}

	if got, want := strings.Join(tf.URLList, ","), "http://seed/a/,http://seed/b/"; got != want {
		t.Fatalf("URLList = %q, want %q", got, want)
	}
	if got, want := strings.Join(tf.HTTPSeeds, ","), "http://seed/script/"; got != want {
		t.Fatalf("HTTPSeeds = %q, want %q", got, want)
	}
}

func TestParseURLListString(t *testing.T) {
	hash := sha1.Sum([]byte("test"))
	raw := fmt.Sprintf("d8:url-list16:http://seed/file4:infod6:lengthi4e4:name4:test12:piece lengthi4e6:pieces20:%see", string(hash[:]))

	tf, err := Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if len(tf.URLList) != 1 || tf.URLList[0] != "http://seed/file" {
		t.Fatalf("URLList = %#v", tf.URLList)
	}
}

func TestParseRejectsInvalidFileModeMix(t *testing.T) {
	hash := sha1.Sum([]byte("test"))
	raw := fmt.Sprintf("d4:infod5:filesld6:lengthi4e4:pathl8:file.txteee6:lengthi4e4:name4:test12:piece lengthi4e6:pieces20:%see", string(hash[:]))

	_, err := Parse([]byte(raw))
	if err == nil {
		t.Fatal("expected error for torrent with both length and files")
	}
}

func TestParseRejectsUnsafeNames(t *testing.T) {
	hash := sha1.Sum([]byte("test"))
	for _, name := range []string{".", "..", "/tmp/file", `dir/file`, `dir\file`} {
		t.Run(name, func(t *testing.T) {
			raw := fmt.Sprintf("d4:infod6:lengthi4e4:name%d:%s12:piece lengthi4e6:pieces20:%see", len(name), name, string(hash[:]))
			_, err := Parse([]byte(raw))
			if err == nil {
				t.Fatalf("expected unsafe name %q to be rejected", name)
			}
		})
	}
}

func TestParseRejectsUnsafeFilePathComponents(t *testing.T) {
	hash := sha1.Sum([]byte("test"))
	for _, component := range []string{".", "..", "/tmp", `dir/file`, `dir\file`} {
		t.Run(component, func(t *testing.T) {
			raw := fmt.Sprintf("d4:infod5:filesld6:lengthi4e4:pathl%d:%seee4:name4:test12:piece lengthi4e6:pieces20:%see", len(component), component, string(hash[:]))
			_, err := Parse([]byte(raw))
			if err == nil {
				t.Fatalf("expected unsafe path component %q to be rejected", component)
			}
		})
	}
}

func TestParseRejectsNegativeAndOverflowingFileLengths(t *testing.T) {
	tests := []struct {
		name  string
		files string
	}{
		{name: "negative", files: "d6:lengthi-1e4:pathl1:aee"},
		{name: "overflow", files: fmt.Sprintf("d6:lengthi%de4:pathl1:aee6:lengthi1e4:pathl1:bee", int64(math.MaxInt64))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := fmt.Sprintf("d4:infod5:filesl%se4:name4:test12:piece lengthi4e6:pieces0:ee", tt.files)
			_, err := Parse([]byte(raw))
			if err == nil {
				t.Fatal("expected invalid file lengths to be rejected")
			}
		})
	}
}

func singleFileTorrent(t *testing.T, pieceLength, length int64) []byte {
	t.Helper()
	data, err := bencode.Marshal(map[string]any{
		"announce": "http://tracker.example/announce",
		"info": map[string]any{
			"name":         "file",
			"length":       length,
			"piece length": pieceLength,
			"pieces":       strings.Repeat("x", 20),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// A crafted piece length would make every worker allocate that many bytes.
func TestParseRejectsHugePieceLength(t *testing.T) {
	_, err := Parse(singleFileTorrent(t, 1<<40, 1))
	if err == nil || !strings.Contains(err.Error(), "piece length") {
		t.Fatalf("Parse() error = %v, want a piece length error", err)
	}
}

// BEP 3 only says piece lengths are "almost always" powers of two.
func TestParseAcceptsNonPowerOfTwoPieceLength(t *testing.T) {
	_, err := Parse(singleFileTorrent(t, 3<<18, 3<<18))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
}

func TestParsePrivateAndPadAttr(t *testing.T) {
	data, err := bencode.Marshal(map[string]any{
		"announce": "http://tracker.example/announce",
		"info": map[string]any{
			"name":         "bundle",
			"piece length": int64(8),
			"pieces":       strings.Repeat("x", 20),
			"private":      int64(1),
			"files": []any{
				map[string]any{"length": int64(3), "path": []any{"a"}},
				map[string]any{"length": int64(1), "path": []any{".pad", "1"}, "attr": "p"},
				map[string]any{"length": int64(4), "path": []any{"b"}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tf, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if !tf.Private {
		t.Error("Private = false, want true")
	}
	for i, want := range []bool{false, true, false} {
		if tf.Files[i].Pad != want {
			t.Errorf("Files[%d].Pad = %v, want %v", i, tf.Files[i].Pad, want)
		}
	}
}

func tierTorrent(t *testing.T, top map[string]any) []byte {
	t.Helper()
	top["info"] = map[string]any{"name": "f", "length": int64(4), "piece length": int64(4), "pieces": strings.Repeat("x", 20)}
	data, err := bencode.Marshal(top)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// BEP 12: tiers survive parsing, repeats and empty tiers are dropped.
func TestParseKeepsTiers(t *testing.T) {
	tf, err := Parse(tierTorrent(t, map[string]any{
		"announce":      "http://a",
		"announce-list": []any{[]any{"http://a", "http://b"}, []any{"http://c", "http://a"}, []any{}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(tf.AnnounceTiers); got != "[[http://a http://b] [http://c]]" {
		t.Fatalf("AnnounceTiers = %s", got)
	}
}

func TestParseTiersFallBackToAnnounce(t *testing.T) {
	tf, err := Parse(tierTorrent(t, map[string]any{"announce": "http://a"}))
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(tf.AnnounceTiers); got != "[[http://a]]" {
		t.Fatalf("AnnounceTiers = %s", got)
	}
}

// ParseInfo reads a bare info dictionary, as BEP 9 metadata arrives.
func TestParseInfoMatchesParse(t *testing.T) {
	data, err := os.ReadFile("testdata/big-buck-bunny.torrent")
	if err != nil {
		t.Fatal(err)
	}
	full, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := extractInfo(data)
	if err != nil {
		t.Fatal(err)
	}
	info, err := ParseInfo(raw)
	if err != nil {
		t.Fatal(err)
	}
	if info.InfoHash != full.InfoHash || len(info.PieceHashes) != len(full.PieceHashes) ||
		fmt.Sprint(info.Files) != fmt.Sprint(full.Files) || info.Name != full.Name {
		t.Fatal("ParseInfo disagrees with Parse")
	}
	if info.Announce != "" || info.AnnounceTiers != nil {
		t.Fatal("ParseInfo set tracker fields from an info dict")
	}
}

func TestInfoHashString(t *testing.T) {
	var h InfoHash
	h[0], h[19] = 0xAB, 0x01
	if got, want := h.String(), "ab"+strings.Repeat("0", 36)+"01"; got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
}

func TestParseKeepsRawInfo(t *testing.T) {
	data, err := os.ReadFile("testdata/big-buck-bunny.torrent")
	if err != nil {
		t.Fatal(err)
	}
	tf, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if sha1.Sum(tf.Info) != tf.InfoHash {
		t.Fatal("sha1(Info) != InfoHash after Parse")
	}
	again, err := ParseInfo(tf.Info)
	if err != nil {
		t.Fatal(err)
	}
	if sha1.Sum(again.Info) != tf.InfoHash || !bytes.Equal(again.Info, tf.Info) {
		t.Fatal("ParseInfo did not keep the raw info bytes")
	}
}

func TestMarshalMetainfoRoundTrip(t *testing.T) {
	// Keys out of order: re-encoding the info dict would change its hash.
	info := "d6:pieces20:" + strings.Repeat("x", 20) + "4:name1:a12:piece lengthi4e6:lengthi3ee"
	tf, err := ParseInfo([]byte(info))
	if err != nil {
		t.Fatal(err)
	}
	tf.AnnounceTiers = [][]string{{"udp://a:1"}, {"http://b/ann?k=1"}}
	tf.Announce = "udp://a:1"
	tf.URLList = []string{"https://ws/f"}
	tf.HTTPSeeds = []string{"http://hs/seed.php"}
	raw, err := MarshalMetainfo(tf)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse(MarshalMetainfo) = %v\n%s", err, raw)
	}
	if got.InfoHash != tf.InfoHash || !bytes.Equal(got.Info, []byte(info)) {
		t.Fatal("info bytes changed in the round trip")
	}
	if !reflect.DeepEqual(got.AnnounceTiers, tf.AnnounceTiers) || !reflect.DeepEqual(got.URLList, tf.URLList) || !reflect.DeepEqual(got.HTTPSeeds, tf.HTTPSeeds) || got.Name != "a" {
		t.Fatalf("round trip = tiers %v urls %v http seeds %v name %q", got.AnnounceTiers, got.URLList, got.HTTPSeeds, got.Name)
	}

	bare, _ := ParseInfo([]byte(info))
	raw, err = MarshalMetainfo(bare)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Parse(raw); err != nil || got.InfoHash != tf.InfoHash || len(got.AnnounceTiers) != 0 {
		t.Fatalf("trackerless round trip = %+v, %v", got, err)
	}
	if _, err := MarshalMetainfo(&TorrentFile{}); err == nil {
		t.Fatal("MarshalMetainfo without Info succeeded")
	}
}

// Names come from untrusted metadata and links: shown raw, escape codes in
// them would rewrite the user's terminal.
func TestPrintable(t *testing.T) {
	if got := Printable("a\x1b]0;pwned\x07\x1b[2Jb\u202e.mp4\tz"); got != "a?]0;pwned??[2Jb?.mp4?z" {
		t.Fatalf("Printable = %q", got)
	}
	if got := Printable("Übung 1 – ok"); got != "Übung 1 – ok" {
		t.Fatalf("Printable changed a normal name: %q", got)
	}
}

// A single tracker in announce-list overrides announce (BEP 12): saved
// metainfo must not fall back to the other one.
func TestMarshalMetainfoKeepsTierOverAnnounce(t *testing.T) {
	tf, err := ParseInfo([]byte("d6:lengthi3e4:name1:a12:piece lengthi4e6:pieces20:" + strings.Repeat("x", 20) + "e"))
	if err != nil {
		t.Fatal(err)
	}
	tf.Announce, tf.AnnounceTiers = "http://a", [][]string{{"http://b"}}
	raw, err := MarshalMetainfo(tf)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Parse(raw); err != nil || !reflect.DeepEqual(got.AnnounceTiers, tf.AnnounceTiers) {
		t.Fatalf("tiers %v, %v; want %v", got.AnnounceTiers, err, tf.AnnounceTiers)
	}
}
