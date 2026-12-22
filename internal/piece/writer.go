package piece

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/itxkarthik/swarmrail/internal/torrent"
)

// FileStorage is the Storage for a torrent's output file(s). Single-file
// torrents are treated as a file list with one entry, so both layouts share
// the same offset mapping.
type FileStorage struct {
	lengths []int64    // length of each file, in torrent order
	files   []*os.File // open handle for each entry in lengths
}

type payloadFile struct {
	path   string
	length int64
	pad    bool
}

// payloadFiles lists the files of tf's payload under outputPath.
func payloadFiles(outputPath string, tf *torrent.TorrentFile) []payloadFile {
	if len(tf.Files) == 0 {
		return []payloadFile{{filepath.Join(outputPath, tf.Name), tf.Length, false}}
	}
	baseDir := filepath.Join(outputPath, tf.Name)
	var files []payloadFile
	for _, entry := range tf.Files {
		files = append(files, payloadFile{filepath.Join(append([]string{baseDir}, entry.Path...)...), entry.Length, entry.Pad})
	}
	return files
}

// PayloadPaths are the paths of tf's payload files under outputPath,
// without pad files: those are never on disk, so a file there is not ours.
func PayloadPaths(outputPath string, tf *torrent.TorrentFile) []string {
	var out []string
	for _, f := range payloadFiles(outputPath, tf) {
		if !f.pad {
			out = append(out, f.path)
		}
	}
	return out
}

// RemovePayload deletes tf's payload files and state file under outputPath,
// then the folders of a multi-file payload that are left empty. Nothing
// else is touched: other files in those folders stay, and keep them.
func RemovePayload(outputPath string, tf *torrent.TorrentFile) error {
	var errs []error
	rm := func(p string) {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			errs = append(errs, err)
		}
	}
	base, dirs := filepath.Join(outputPath, tf.Name), map[string]bool{}
	for _, p := range PayloadPaths(outputPath, tf) {
		rm(p)
		for d := filepath.Dir(p); len(tf.Files) > 0 && strings.HasPrefix(d, base); d = filepath.Dir(d) {
			dirs[d] = true // the payload's own folders: base and below
		}
	}
	rm(StateFilePath(outputPath, tf.Name, tf.InfoHash))
	// Deepest first, so a parent is empty by its turn; a folder holding
	// anything else fails to go, and stays.
	for _, d := range slices.SortedFunc(maps.Keys(dirs), func(a, b string) int { return len(b) - len(a) }) {
		os.Remove(d)
	}
	return errors.Join(errs...)
}

// CheckExisting looks at tf's payload files under outputPath without
// changing anything, and returns the ones that do not exist. A file larger
// than the torrent says is never this torrent's data. With exact, every
// file that exists must also be its exact size: for a payload found on disk
// with no state file.
func CheckExisting(outputPath string, tf *torrent.TorrentFile, exact bool) (missing []string, err error) {
	for _, f := range payloadFiles(outputPath, tf) {
		if f.pad {
			continue
		}
		fi, err := os.Stat(f.path)
		switch {
		case os.IsNotExist(err):
			missing = append(missing, f.path)
		case err != nil:
			return nil, fmt.Errorf("%s: %w", f.path, err)
		case fi.IsDir():
			return nil, fmt.Errorf("%s is a folder, not this torrent's file", f.path)
		case fi.Size() > f.length || exact && fi.Size() != f.length:
			return nil, fmt.Errorf("%s is %d bytes; this torrent's file is %d", f.path, fi.Size(), f.length)
		}
	}
	return missing, nil
}

// FilesAllZero reports whether every existing file of tf's payload under
// outputPath holds only zero bytes: nothing in them can be lost. It only
// reads, stops at the first non-zero byte, and returns ctx's error when ctx
// ends.
func FilesAllZero(ctx context.Context, outputPath string, tf *torrent.TorrentFile) (bool, error) {
	buf := make([]byte, 1<<20)
	for _, pf := range payloadFiles(outputPath, tf) {
		if pf.pad {
			continue
		}
		f, err := os.Open(pf.path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return false, err
		}
		zero, err := readerAllZero(ctx, f, buf)
		f.Close()
		if err != nil || !zero {
			return false, err
		}
	}
	return true, nil
}

func readerAllZero(ctx context.Context, r io.Reader, buf []byte) (bool, error) {
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		n, err := r.Read(buf)
		for _, b := range buf[:n] {
			if b != 0 {
				return false, nil
			}
		}
		if err == io.EOF {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
}

// OpenFileStorage opens the output files for the given torrent.
// For single-file torrents, opens one output file at outputPath/<Name>.
// For multi-file torrents, creates the directory tree at outputPath/<Name>/
// and opens all files.
//
// When resume is true, files are opened without truncation (existing data
// is preserved for previously completed pieces) and pre-allocated to the
// torrent's full size so WriteAt works at any offset. When false, files
// are created fresh with O_TRUNC.
func OpenFileStorage(outputPath string, tf *torrent.TorrentFile, resume, preallocate bool) (*FileStorage, error) {
	// Always use O_RDWR so the writer can also serve uploaded pieces.
	openFlags := os.O_CREATE | os.O_RDWR | os.O_TRUNC
	if resume {
		openFlags = os.O_CREATE | os.O_RDWR
	}

	targets := payloadFiles(outputPath, tf)
	if resume {
		if _, err := CheckExisting(outputPath, tf, false); err != nil {
			return nil, err
		}
	}
	pw := &FileStorage{
		lengths: make([]int64, 0, len(targets)),
		files:   make([]*os.File, 0, len(targets)),
	}
	for _, t := range targets {
		if t.pad {
			// BEP 47: pad files are all zeros and are never created on disk.
			pw.files = append(pw.files, nil)
			pw.lengths = append(pw.lengths, t.length)
			continue
		}
		dir := filepath.Dir(t.path)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			pw.Close()
			return nil, fmt.Errorf("creating directory %s: %w", dir, err)
		}
		f, err := os.OpenFile(t.path, openFlags, 0o644)
		if err != nil {
			pw.Close()
			return nil, fmt.Errorf("opening file %s: %w", t.path, err)
		}
		var sizeErr error
		// A file already its full size is left alone: sizing it again would
		// change its mtime, which fast resume reads as the data changing.
		sized, reserve := false, preallocate
		if fi, err := f.Stat(); err == nil && resume {
			sized = fi.Size() == t.length
			reserve = preallocate && (!sized || sparse(fi))
		}
		if reserve {
			sizeErr = preallocateFile(f, t.length)
		}
		if sizeErr == nil && resume && !sized {
			// Exact size, so WriteAt works at any offset.
			sizeErr = f.Truncate(t.length)
		}
		if sizeErr != nil {
			f.Close()
			pw.Close()
			return nil, fmt.Errorf("sizing %s: %w", t.path, sizeErr)
		}
		pw.files = append(pw.files, f)
		pw.lengths = append(pw.lengths, t.length)
	}
	return pw, nil
}

// ReadAt fills p from the torrent-global offset off. It returns
// io.ErrUnexpectedEOF if the range runs past the end of the payload.
func (pw *FileStorage) ReadAt(p []byte, off int64) (int, error) {
	total := 0
	for _, s := range fileSpans(pw.lengths, off, int64(len(p))) {
		if pw.files[s.file] == nil { // pad file
			clear(p[s.bufOff : s.bufOff+s.length])
			total += int(s.length)
			continue
		}
		n, err := pw.files[s.file].ReadAt(p[s.bufOff:s.bufOff+s.length], s.fileOff)
		total += n
		if int64(n) == s.length {
			continue // a full read may still report io.EOF at the end of a file
		}
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return total, err
	}
	if total != len(p) {
		return total, io.ErrUnexpectedEOF
	}
	return total, nil
}

// WriteAt writes p at the torrent-global offset off. BEP 47 pad files are
// skipped.
func (pw *FileStorage) WriteAt(p []byte, off int64) (int, error) {
	written := int64(0)
	for _, s := range fileSpans(pw.lengths, off, int64(len(p))) {
		if pw.files[s.file] == nil { // pad file: nothing to store
			written += s.length
			continue
		}
		if _, err := pw.files[s.file].WriteAt(p[s.bufOff:s.bufOff+s.length], s.fileOff); err != nil {
			return int(written), fmt.Errorf("file %d: %w", s.file, err)
		}
		written += s.length
	}
	if written != int64(len(p)) {
		return int(written), fmt.Errorf("range %d+%d is outside the torrent payload", off, len(p))
	}
	return len(p), nil
}

// Sync flushes every payload file to disk.
func (pw *FileStorage) Sync() error {
	var errs []error
	for _, f := range pw.files {
		if f != nil { // nil: a pad file
			errs = append(errs, f.Sync())
		}
	}
	return errors.Join(errs...)
}

// Close closes all open files and returns the first error.
func (pw *FileStorage) Close() error {
	var firstErr error
	for _, f := range pw.files {
		if f == nil { // pad file
			continue
		}
		if err := f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
