package piece

import (
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/itxkarthik/swarmrail/internal/peer"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

const resumeSuffix = ".gtstate"
const stateHashPrefixLength = 12
const saveInterval = 1

// ResumeState holds the persistence data for download resumption.
type ResumeState struct {
	InfoHash  string
	Completed []bool
}

// resumeFile is the on-disk form: the completed pieces as a BEP 3 style
// packed bitfield. Files written before #25 hold a bool per piece in
// "completed" instead; they still load.
type resumeFile struct {
	InfoHash string `json:"info_hash"`
	Bitfield []byte `json:"bitfield,omitempty"`
	Legacy   []bool `json:"completed,omitempty"`
}

// ResumeReport describes corrections made while validating persisted state.
type ResumeReport struct {
	ResetPieces int
	Migrated    bool
}

// StateFilePath returns the path to the resume state file for a torrent
// identified by its name, placed alongside the output.
func StateFilePath(outputPath, torrentName string, infoHash [20]byte) string {
	fullHash := fmt.Sprintf("%040x", infoHash)
	return filepath.Join(outputPath, fmt.Sprintf("%s.%s%s", torrentName, fullHash[:stateHashPrefixLength], resumeSuffix))
}

// LegacyStateFilePath returns the state path used before info-hash suffixes.
func LegacyStateFilePath(outputPath, torrentName string) string {
	return filepath.Join(outputPath, torrentName+resumeSuffix)
}

// SaveResume writes the current download state to disk atomically.
func SaveResume(path string, infoHash [20]byte, completed []bool) error {
	data, err := json.Marshal(resumeFile{
		InfoHash: fmt.Sprintf("%040x", infoHash),
		Bitfield: peer.BuildBitfieldBytes(completed),
	})
	if err != nil {
		return fmt.Errorf("marshalling resume state: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("creating resume directory: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-")
	if err != nil {
		return fmt.Errorf("creating temporary resume state: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(0o644); err != nil {
		tmp.Close()
		return fmt.Errorf("setting resume permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("writing temporary resume state: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("flushing temporary resume state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("closing temporary resume state: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replacing resume state: %w", err)
	}
	return nil
}

// LoadResume reads a saved state for a torrent of numPieces pieces. It fails
// if the file is missing, belongs to another info hash, or has the wrong
// number of pieces (caller should start fresh).
func LoadResume(path string, infoHash [20]byte, numPieces int) (*ResumeState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var f resumeFile
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("parsing resume state: %w", err)
	}
	expected := fmt.Sprintf("%040x", infoHash)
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
func LoadVerifiedResume(outputPath string, tf *torrent.TorrentFile, store Storage) (*ResumeState, ResumeReport, error) {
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

	report := ResumeReport{}
	buf := make([]byte, tf.PieceLength)
	for index, complete := range state.Completed {
		if !complete {
			continue
		}
		start := int64(index) * tf.PieceLength
		data := buf[:min(tf.PieceLength, tf.Length-start)]
		if _, readErr := store.ReadAt(data, start); readErr != nil || sha1.Sum(data) != tf.PieceHashes[index] {
			state.Completed[index] = false
			report.ResetPieces++
		}
	}

	if legacy {
		if err := SaveResume(path, tf.InfoHash, state.Completed); err != nil {
			return nil, report, fmt.Errorf("migrating legacy resume state: %w", err)
		}
		if err := os.Remove(LegacyStateFilePath(outputPath, tf.Name)); err != nil && !os.IsNotExist(err) {
			return nil, report, fmt.Errorf("removing legacy resume state: %w", err)
		}
		report.Migrated = true
	}
	return state, report, nil
}

// RemoveResume deletes the state file after a successful download.
func RemoveResume(path string) {
	os.Remove(path)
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
