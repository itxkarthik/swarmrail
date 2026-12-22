package piece

import (
	"context"
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/itxkarthik/swarmrail/internal/atomicfile"
	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

const resumeSuffix = ".gtstate"
const stateHashPrefixLength = 12

// defaultSaveEvery is how often resume state is saved while pieces arrive.
const defaultSaveEvery = 30 * time.Second

// ResumeState holds the persistence data for download resumption.
type ResumeState struct {
	InfoHash  string
	Completed []bool
}

// resumeVersion 2 adds the payload files' stamps, for fast resume.
const resumeVersion = 2

// resumeFile is the on-disk form: the completed pieces as a BEP 3 style
// packed bitfield. Files written before #25 hold a bool per piece in
// "completed" instead; they still load.
type resumeFile struct {
	Version  int         `json:"version,omitempty"`
	InfoHash string      `json:"info_hash"`
	Bitfield []byte      `json:"bitfield,omitempty"`
	Legacy   []bool      `json:"completed,omitempty"`
	Files    []FileStamp `json:"files,omitempty"`
}

// FileStamp is a payload file's size and modification time when its
// pieces were saved.
type FileStamp struct {
	Size    int64 `json:"size"`
	MtimeNS int64 `json:"mtime_ns"`
}

// Stamps are tf's payload files under dir as they are now, in metainfo
// order without pad files, which are never on disk; nil if one cannot be
// read.
func Stamps(dir string, tf *torrent.TorrentFile) []FileStamp {
	var out []FileStamp
	for _, f := range payloadFiles(dir, tf) {
		if f.pad {
			continue
		}
		fi, err := os.Stat(f.path)
		if err != nil {
			return nil
		}
		out = append(out, FileStamp{Size: fi.Size(), MtimeNS: fi.ModTime().UnixNano()})
	}
	return out
}

// restamp is old with the files that hold a fresh piece stamped as now, or
// nil if either is.
func restamp(tf *torrent.TorrentFile, old, now []FileStamp, fresh []bool) []FileStamp {
	if old == nil || now == nil {
		return nil
	}
	out := slices.Clone(old)
	i, off := 0, int64(0)
	for _, f := range payloadFiles("", tf) {
		if !f.pad {
			if f.length > 0 && slices.Contains(fresh[off/tf.PieceLength:(off+f.length-1)/tf.PieceLength+1], true) {
				out[i] = now[i]
			}
			i++
		}
		off += f.length
	}
	return out
}

// LoadFastResume returns the completed pieces saved in dir without
// reading the payload: only from a version 2 state whose file stamps all
// still match. Size and mtime are a heuristic: data changed in place with
// both kept is trusted until a recheck.
func LoadFastResume(dir string, tf *torrent.TorrentFile) (completed []bool, ok bool) {
	path := StateFilePath(dir, tf.Name, tf.InfoHash)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, false
	}
	var f resumeFile
	if json.Unmarshal(data, &f) != nil || f.Version != resumeVersion || len(f.Files) == 0 || !slices.Equal(f.Files, Stamps(dir, tf)) {
		return nil, false
	}
	state, err := LoadResume(path, tf.InfoHash, len(tf.PieceHashes))
	if err != nil {
		return nil, false
	}
	return state.Completed, true
}

// ResumeReport describes corrections made while validating persisted state.
type ResumeReport struct {
	ResetPieces int
}

// StateFilePath returns the path to the resume state file for a torrent
// identified by its name, placed alongside the output.
func StateFilePath(outputPath, torrentName string, infoHash torrent.InfoHash) string {
	fullHash := infoHash.String()
	return filepath.Join(outputPath, fmt.Sprintf("%s.%s%s", torrentName, fullHash[:stateHashPrefixLength], resumeSuffix))
}

// LegacyStateFilePath returns the state path used before info-hash suffixes.
func LegacyStateFilePath(outputPath, torrentName string) string {
	return filepath.Join(outputPath, torrentName+resumeSuffix)
}

// SaveResume writes the current download state to disk atomically, with
// files: the payload's stamps once completed is flushed, or nil.
func SaveResume(path string, infoHash torrent.InfoHash, completed []bool, files []FileStamp) error {
	data, err := json.Marshal(resumeFile{
		Version:  resumeVersion,
		InfoHash: infoHash.String(),
		Bitfield: peer.BuildBitfieldBytes(completed),
		Files:    files,
	})
	if err != nil {
		return fmt.Errorf("marshalling resume state: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("creating resume directory: %w", err)
	}
	if err := atomicfile.Write(path, data, 0o644); err != nil {
		return fmt.Errorf("replacing resume state: %w", err)
	}
	return nil
}

// LoadResume reads a saved state for a torrent of numPieces pieces. It fails
// if the file is missing, belongs to another info hash, or has the wrong
// number of pieces (caller should start fresh).
func LoadResume(path string, infoHash torrent.InfoHash, numPieces int) (*ResumeState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var f resumeFile
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("parsing resume state: %w", err)
	}
	expected := infoHash.String()
	if f.InfoHash != expected {
		return nil, fmt.Errorf("info_hash mismatch: state=%s, torrent=%s", f.InfoHash, expected)
	}
	state := &ResumeState{InfoHash: f.InfoHash, Completed: f.Legacy}
	if f.Legacy == nil {
		if len(f.Bitfield) != (numPieces+7)/8 {
			return nil, fmt.Errorf("resume bitfield is %d bytes, want %d for %d pieces", len(f.Bitfield), (numPieces+7)/8, numPieces)
		}
		state.Completed = peer.ParseBitfield(f.Bitfield, numPieces)
	}
	if len(state.Completed) != numPieces {
		return nil, fmt.Errorf("resume piece count %d does not match torrent piece count %d", len(state.Completed), numPieces)
	}
	return state, nil
}

// LoadVerifiedResume loads the current or legacy state kept in outputPath and
// verifies every completed piece against the payload in store before it can
// be trusted.
func LoadVerifiedResume(ctx context.Context, outputPath string, tf *torrent.TorrentFile, store Storage) (*ResumeState, ResumeReport, error) {
	path := StateFilePath(outputPath, tf.Name, tf.InfoHash)
	n := len(tf.PieceHashes)
	state, err := LoadResume(path, tf.InfoHash, n)
	legacy := false
	if os.IsNotExist(err) {
		legacyPath := LegacyStateFilePath(outputPath, tf.Name)
		state, err = LoadResume(legacyPath, tf.InfoHash, n)
		legacy = err == nil
	}
	if err != nil {
		return nil, ResumeReport{}, err
	}

	reset, err := verifyPieces(ctx, tf, store, state.Completed)
	report := ResumeReport{ResetPieces: reset}
	if err != nil {
		return nil, report, err
	}

	if legacy {
		if err := SaveResume(path, tf.InfoHash, state.Completed, nil); err != nil {
			return nil, report, fmt.Errorf("migrating legacy resume state: %w", err)
		}
		if err := os.Remove(LegacyStateFilePath(outputPath, tf.Name)); err != nil && !os.IsNotExist(err) {
			return nil, report, fmt.Errorf("removing legacy resume state: %w", err)
		}
	}
	return state, report, nil
}

// Recheck hashes every piece in store and returns which ones match: for a
// payload on disk with no state file. It stops when ctx ends.
func Recheck(ctx context.Context, tf *torrent.TorrentFile, store Storage) ([]bool, error) {
	completed := make([]bool, len(tf.PieceHashes))
	for i := range completed {
		completed[i] = true
	}
	if _, err := verifyPieces(ctx, tf, store, completed); err != nil {
		return nil, err
	}
	return completed, nil
}

// UnmatchedAllZero reports whether every piece not marked complete holds
// only zero bytes in store: writing over them loses nothing. It returns
// ctx's error when ctx ends.
func UnmatchedAllZero(ctx context.Context, tf *torrent.TorrentFile, store Storage, completed []bool) (bool, error) {
	buf := make([]byte, tf.PieceLength)
	for index, complete := range completed {
		if complete {
			continue
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		start := int64(index) * tf.PieceLength
		data := buf[:min(tf.PieceLength, tf.Length-start)]
		if _, err := store.ReadAt(data, start); err != nil {
			return false, err
		}
		for _, b := range data {
			if b != 0 {
				return false, nil
			}
		}
	}
	return true, nil
}

// verifyPieces clears each piece marked complete whose data in store does
// not match its hash, and returns how many it cleared. It stops with
// ctx's error when ctx ends: hashing a large payload takes minutes.
func verifyPieces(ctx context.Context, tf *torrent.TorrentFile, store Storage, completed []bool) (reset int, err error) {
	buf := make([]byte, tf.PieceLength)
	for index, complete := range completed {
		if !complete {
			continue
		}
		if err := ctx.Err(); err != nil {
			return reset, err
		}
		start := int64(index) * tf.PieceLength
		data := buf[:min(tf.PieceLength, tf.Length-start)]
		if _, readErr := store.ReadAt(data, start); readErr != nil || sha1.Sum(data) != tf.PieceHashes[index] {
			completed[index] = false
			reset++
		}
	}
	return reset, nil
}

// CountCompleted returns the number of true values in the bitfield.
func CountCompleted(completed []bool) int {
	n := 0
	for _, c := range completed {
		if c {
			n++
		}
	}
	return n
}
