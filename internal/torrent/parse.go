package torrent

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"unicode"

	"github.com/itxkarthik/swarmrail/internal/bencode"
)

// MaxPieceLength bounds the per-piece buffer a torrent can make us allocate.
const MaxPieceLength = 64 << 20

// FileEntry represents a single file in a multi-file torrent.
type FileEntry struct {
	Length int64
	Path   []string // path components relative to the torrent name
	Pad    bool     // BEP 47 padding file: its bytes are zero and it is never written
}

// InfoHash is the SHA-1 of a torrent's bencoded info dictionary.
type InfoHash [20]byte

// String returns the hash as 40 lowercase hex digits.
func (h InfoHash) String() string { return hex.EncodeToString(h[:]) }

type TorrentFile struct {
	Announce      string
	AnnounceTiers [][]string // BEP 12 tiers in file order; [[Announce]] without announce-list
	URLList       []string   // BEP 19 webseed URLs
	HTTPSeeds     []string   // BEP 17 HTTP seed script URLs
	InfoHash      InfoHash
	PieceHashes   [][20]byte
	PieceLength   int64
	Length        int64
	Name          string
	Files         []FileEntry
	Private       bool // BEP 27: use only the torrent's trackers (no DHT, PEX or LSD)
	// Info is the exact bencoded info dictionary: what InfoHash hashes and
	// what BEP 9 serves. Never re-encode it.
	Info []byte
}

// Parse decodes and validates a .torrent file.
func Parse(rawTorrent []byte) (*TorrentFile, error) {
	decoded, _, err := bencode.Decode(rawTorrent)
	if err != nil {
		return nil, err
	}
	top, ok := decoded.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("invalid torrent: expected top-level dict")
	}
	infoRaw, infoMap, err := extractInfo(rawTorrent)
	if err != nil {
		return nil, err
	}
	tf, err := parseInfo(infoRaw, infoMap)
	if err != nil {
		return nil, err
	}
	tf.Announce, tf.AnnounceTiers = extractAnnounce(top)
	tf.URLList = extractStringOrList(top, "url-list")
	tf.HTTPSeeds = extractStringList(top, "httpseeds")
	return tf, nil
}

// ParseInfo decodes and validates a bare info dictionary, such as BEP 9
// metadata. The result has no trackers or webseeds.
func ParseInfo(info []byte) (*TorrentFile, error) {
	decoded, rest, err := bencode.Decode(info)
	if err != nil {
		return nil, err
	}
	infoMap, ok := decoded.(map[string]any)
	if !ok || len(rest) != 0 {
		return nil, fmt.Errorf("invalid torrent: info is not a single dict")
	}
	return parseInfo(info, infoMap)
}

// parseInfo validates infoMap, decoded from the raw bytes infoRaw.
func parseInfo(infoRaw []byte, infoMap map[string]any) (*TorrentFile, error) {
	tf := &TorrentFile{Info: bytes.Clone(infoRaw)}
	tf.computeInfoHash(infoRaw)

	pieceLength, ok := infoMap["piece length"].(int64)
	if !ok {
		return nil, fmt.Errorf("invalid torrent: missing piece length")
	}
	if pieceLength <= 0 {
		return nil, fmt.Errorf("invalid torrent: piece length must be positive")
	}
	// Only the upper bound matters for safety; real torrents with
	// non-power-of-two lengths exist, so no other shape is enforced.
	if pieceLength > MaxPieceLength {
		return nil, fmt.Errorf("invalid torrent: piece length %d exceeds %d", pieceLength, MaxPieceLength)
	}

	length, hasLength := infoMap["length"].(int64)
	filesVal, hasFiles := infoMap["files"].([]any)
	if hasLength && hasFiles {
		return nil, fmt.Errorf("invalid torrent: both length and files present")
	}
	if hasLength {
		if length < 0 {
			return nil, fmt.Errorf("invalid torrent: negative length")
		}
	} else {
		if !hasFiles {
			return nil, fmt.Errorf("invalid torrent: missing length")
		}
		filesLength, err := sumFilesLength(filesVal)
		if err != nil {
			return nil, err
		}
		length = filesLength

		entries, err := parseFileEntries(filesVal)
		if err != nil {
			return nil, err
		}
		tf.Files = entries
	}
	name, ok := infoMap["name"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid torrent: missing name")
	}
	if name == "" {
		return nil, fmt.Errorf("invalid torrent: empty name")
	}
	if !safePathComponent(name) {
		return nil, fmt.Errorf("invalid torrent: unsafe name %q", name)
	}
	piecesStr, ok := infoMap["pieces"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid torrent: missing pieces")
	}

	pieceHashes, err := splitPieceHashes([]byte(piecesStr))
	if err != nil {
		return nil, err
	}
	expectedPieces := int((length + pieceLength - 1) / pieceLength)
	if expectedPieces == 0 && length == 0 {
		expectedPieces = 0
	}
	if len(pieceHashes) != expectedPieces {
		return nil, fmt.Errorf("invalid torrent: pieces count %d does not match length %d and piece length %d", len(pieceHashes), length, pieceLength)
	}

	tf.PieceLength = pieceLength
	tf.Length = length
	tf.Name = name
	tf.PieceHashes = pieceHashes
	private, _ := infoMap["private"].(int64)
	tf.Private = private == 1

	return tf, nil
}

// MarshalMetainfo encodes tf as a .torrent file: its trackers, webseeds and
// its Info bytes copied verbatim, so the info hash cannot change.
func MarshalMetainfo(tf *TorrentFile) ([]byte, error) {
	if len(tf.Info) == 0 {
		return nil, fmt.Errorf("torrent %s has no info dictionary", tf.InfoHash)
	}
	// Keys in sorted order (BEP 3): announce, announce-list,
	// httpseeds, info, url-list.
	out := []byte{'d'}
	add := func(key string, v any) error {
		enc, err := bencode.Marshal(v)
		if err != nil {
			return err
		}
		out = fmt.Appendf(out, "%d:%s", len(key), key)
		out = append(out, enc...)
		return nil
	}
	announce := tf.Announce
	if announce == "" && len(tf.AnnounceTiers) > 0 && len(tf.AnnounceTiers[0]) > 0 {
		announce = tf.AnnounceTiers[0][0]
	}
	if announce != "" {
		if err := add("announce", announce); err != nil {
			return nil, err
		}
	}
	// Left out only when announce says the same: announce-list overrides it.
	if t := tf.AnnounceTiers; len(t) > 1 || len(t) == 1 && !slices.Equal(t[0], []string{announce}) {
		tiers := make([]any, 0, len(tf.AnnounceTiers))
		for _, tier := range tf.AnnounceTiers {
			urls := make([]any, 0, len(tier))
			for _, u := range tier {
				urls = append(urls, u)
			}
			tiers = append(tiers, urls)
		}
		if err := add("announce-list", tiers); err != nil {
			return nil, err
		}
	}
	addURLs := func(key string, list []string) error {
		if len(list) == 0 {
			return nil
		}
		urls := make([]any, 0, len(list))
		for _, u := range list {
			urls = append(urls, u)
		}
		return add(key, urls)
	}
	if err := addURLs("httpseeds", tf.HTTPSeeds); err != nil {
		return nil, err
	}
	out = append(out, "4:info"...)
	out = append(out, tf.Info...)
	if err := addURLs("url-list", tf.URLList); err != nil {
		return nil, err
	}
	return append(out, 'e'), nil
}

// extractAnnounce returns the primary announce URL and the BEP 12 tiers
// (repeats and empty tiers dropped). url-list (BEP 19 webseeds) is not a tracker list.
func extractAnnounce(top map[string]any) (string, [][]string) {
	announce, _ := top["announce"].(string)
	seen := make(map[string]bool)
	var tiers [][]string
	if list, ok := top["announce-list"].([]any); ok {
		for _, tier := range list {
			group, _ := tier.([]any)
			var urls []string
			for _, entry := range group {
				s, ok := entry.(string)
				if !ok || s == "" || seen[s] {
					continue
				}
				seen[s] = true
				urls = append(urls, s)
			}
			if len(urls) > 0 {
				tiers = append(tiers, urls)
			}
		}
	}
	if tiers == nil && announce != "" {
		tiers = [][]string{{announce}}
	}
	return announce, tiers
}

func extractStringOrList(top map[string]any, key string) []string {
	if s, ok := top[key].(string); ok && s != "" {
		return []string{s}
	}
	return extractStringList(top, key)
}

func extractStringList(top map[string]any, key string) []string {
	list, ok := top[key].([]any)
	if !ok {
		return nil
	}
	seen := make(map[string]bool)
	out := make([]string, 0, len(list))
	for _, entry := range list {
		s, ok := entry.(string)
		if !ok || s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

func extractInfo(rawTorrent []byte) ([]byte, map[string]any, error) {
	if len(rawTorrent) == 0 || rawTorrent[0] != 'd' {
		return nil, nil, fmt.Errorf("invalid torrent: expected dict")
	}
	idx := 1
	for {
		if idx >= len(rawTorrent) {
			return nil, nil, fmt.Errorf("invalid torrent: missing end 'e'")
		}
		if rawTorrent[idx] == 'e' {
			break
		}

		keyVal, rest, err := bencode.Decode(rawTorrent[idx:])
		if err != nil {
			return nil, nil, err
		}
		key, ok := keyVal.(string)
		if !ok {
			return nil, nil, fmt.Errorf("invalid torrent: non-string key")
		}
		consumedKey := len(rawTorrent[idx:]) - len(rest)
		idx += consumedKey

		valueStart := idx
		valueVal, rest, err := bencode.Decode(rawTorrent[idx:])
		if err != nil {
			return nil, nil, err
		}
		consumedVal := len(rawTorrent[idx:]) - len(rest)
		idx += consumedVal

		if key == "info" {
			infoMap, ok := valueVal.(map[string]any)
			if !ok {
				return nil, nil, fmt.Errorf("invalid torrent: info is not a dict")
			}
			return rawTorrent[valueStart : valueStart+consumedVal], infoMap, nil
		}
	}

	return nil, nil, fmt.Errorf("invalid torrent: missing info dict")
}

func sumFilesLength(files []any) (int64, error) {
	var total int64
	for _, entry := range files {
		fileMap, ok := entry.(map[string]any)
		if !ok {
			return 0, fmt.Errorf("invalid torrent: files entry is not a dict")
		}
		lengthVal, ok := fileMap["length"].(int64)
		if !ok {
			return 0, fmt.Errorf("invalid torrent: file entry missing length")
		}
		if lengthVal < 0 {
			return 0, fmt.Errorf("invalid torrent: negative file length")
		}
		if total > math.MaxInt64-lengthVal {
			return 0, fmt.Errorf("invalid torrent: total file length overflows int64")
		}
		total += lengthVal
	}
	return total, nil
}

func parseFileEntries(files []any) ([]FileEntry, error) {
	entries := make([]FileEntry, 0, len(files))
	for _, entry := range files {
		fileMap, ok := entry.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("invalid torrent: file entry not a dict")
		}
		lengthVal, ok := fileMap["length"].(int64)
		if !ok {
			return nil, fmt.Errorf("invalid torrent: file entry missing length")
		}
		if lengthVal < 0 {
			return nil, fmt.Errorf("invalid torrent: negative file length")
		}
		pathVal, ok := fileMap["path"].([]any)
		if !ok {
			return nil, fmt.Errorf("invalid torrent: file entry missing path")
		}
		if len(pathVal) == 0 {
			return nil, fmt.Errorf("invalid torrent: empty file path")
		}
		path := make([]string, len(pathVal))
		for i, p := range pathVal {
			s, ok := p.(string)
			if !ok {
				return nil, fmt.Errorf("invalid torrent: file path component not a string")
			}
			if !safePathComponent(s) {
				return nil, fmt.Errorf("invalid torrent: unsafe file path component %q", s)
			}
			path[i] = s
		}
		attr, _ := fileMap["attr"].(string)
		entries = append(entries, FileEntry{Length: lengthVal, Path: path, Pad: strings.Contains(attr, "p")})
	}
	return entries, nil
}

// safePathComponent accepts exactly one portable relative path component.
// Torrent metadata is untrusted and must never choose a parent directory.
func safePathComponent(component string) bool {
	return component != "" &&
		component != "." &&
		component != ".." &&
		!filepath.IsAbs(component) &&
		!strings.ContainsAny(component, `/\`)
}

func splitPieceHashes(pieces []byte) ([][20]byte, error) {
	if len(pieces)%20 != 0 {
		return nil, fmt.Errorf("invalid pieces length: %d", len(pieces))
	}
	count := len(pieces) / 20
	hashes := make([][20]byte, 0, count)
	for i := range count {
		var hash [20]byte
		copy(hash[:], pieces[i*20:(i+1)*20])
		hashes = append(hashes, hash)
	}
	return hashes, nil
}

// Printable returns s for display on a terminal, with control characters
// (escape sequences) and bidi overrides replaced by '?'. Names come from
// untrusted metadata and magnet links; use this only for display, never
// for paths.
func Printable(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) {
			return '?'
		}
		return r
	}, s)
}
