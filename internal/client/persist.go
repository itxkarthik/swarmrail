package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/itxkarthik/swarmrail/internal/atomicfile"
	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// sessionVersion is the session file format this build writes; it refuses
// newer ones rather than lose what it does not understand.
const sessionVersion = 1

// sessionFile is a session's state directory's session.json.
type sessionFile struct {
	Version  int      `json:"version"`
	Settings Settings `json:"settings"`
	Torrents []entry  `json:"torrents"` // queue order
}

// Settings are a session's settings that session.json keeps.
type Settings struct {
	MaxDown      int64  `json:"max_down,omitempty"`
	MaxUp        int64  `json:"max_up,omitempty"`
	MaxDownloads int    `json:"max_downloads,omitempty"`
	MaxSeeds     int    `json:"max_seeds,omitempty"`
	SaveDir      string `json:"save_dir,omitempty"`
	Port         int    `json:"port,omitempty"`
	Encryption   string `json:"encryption,omitempty"`
	DHT          bool   `json:"dht"`
	LSD          bool   `json:"lsd"`
	UTP          bool   `json:"utp"`
	PortMap      bool   `json:"portmap"`
}

type entry struct {
	InfoHash    string        `json:"info_hash"`
	Source      string        `json:"source"` // magnet URI or original .torrent path, reference only
	SaveDir     string        `json:"save_dir"`
	SeedRatio   float64       `json:"seed_ratio,omitempty"`
	SeedTime    time.Duration `json:"seed_time,omitempty"`
	NoSeed      bool          `json:"no_seed,omitempty"`
	Preallocate bool          `json:"preallocate,omitempty"`
	Opened      bool          `json:"opened,omitempty"` // it had its files open once: they are its own
	Paused      bool          `json:"paused,omitempty"`
	Force       bool          `json:"force,omitempty"`
	Finished    bool          `json:"finished,omitempty"`
	MaxDown     int64         `json:"max_down,omitempty"`
	MaxUp       int64         `json:"max_up,omitempty"`
	Uploaded    uint64        `json:"uploaded"` // seed progress across runs
	Seeded      time.Duration `json:"seeded"`
}

// packPath makes a path safe for JSON, which would replace the bytes of a
// name that is not UTF-8: such a path is kept quoted. unpackPath undoes it.
func packPath(p string) string {
	if utf8.ValidString(p) && !strings.HasPrefix(p, `"`) {
		return p
	}
	return strconv.Quote(p)
}

func unpackPath(p string) string {
	if raw, err := strconv.Unquote(p); err == nil && strings.HasPrefix(p, `"`) {
		return raw
	}
	return p
}

func sessionPath(dir string) string { return filepath.Join(dir, "session.json") }

// loadSession reads dir's session file: the zero value if there is none.
func loadSession(dir string) (sessionFile, error) {
	path := sessionPath(dir)
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return sessionFile{}, nil
	}
	var f sessionFile
	if err == nil {
		err = json.Unmarshal(raw, &f)
	}
	if err == nil && f.Version < 1 {
		err = errors.New("no version: not a session file, or a damaged one")
	}
	if err == nil && f.Version > sessionVersion {
		err = fmt.Errorf("version %d is newer than this SwarmRail's %d", f.Version, sessionVersion)
	}
	if err != nil {
		return sessionFile{}, fmt.Errorf("session file %s: %w", path, err)
	}
	f.Settings.SaveDir = unpackPath(f.Settings.SaveDir)
	for i := range f.Torrents {
		f.Torrents[i].SaveDir = unpackPath(f.Torrents[i].SaveDir)
	}
	return f, nil
}

// saveSession writes dir's session file. Only this user may read what is
// in dir: magnet links and announce URLs can hold a tracker's passkey.
func saveSession(dir string, f sessionFile) error {
	f.Settings.SaveDir = packPath(f.Settings.SaveDir)
	f.Torrents = slices.Clone(f.Torrents)
	for i := range f.Torrents {
		f.Torrents[i].SaveDir = packPath(f.Torrents[i].SaveDir)
	}
	raw, err := json.MarshalIndent(f, "", "\t")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return atomicfile.Write(sessionPath(dir), raw, 0o600)
}

func metainfoPath(dir string, ih torrent.InfoHash) string {
	return filepath.Join(dir, "torrents", ih.String()+".torrent")
}

// saveMetainfo keeps tf's .torrent in dir, so the session can reopen it
// without its original file or a magnet fetch.
func saveMetainfo(dir string, tf *torrent.TorrentFile) error {
	raw, err := torrent.MarshalMetainfo(tf)
	if err != nil {
		return err
	}
	path := metainfoPath(dir, tf.InfoHash)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return atomicfile.Write(path, raw, 0o600)
}

func loadMetainfo(dir string, ih torrent.InfoHash) (*torrent.TorrentFile, error) {
	path := metainfoPath(dir, ih)
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	tf, err := torrent.Parse(raw)
	if err == nil && tf.InfoHash != ih {
		err = fmt.Errorf("holds torrent %s", tf.InfoHash)
	}
	if err != nil {
		return nil, fmt.Errorf("metainfo %s: %w", path, err)
	}
	return tf, nil
}
