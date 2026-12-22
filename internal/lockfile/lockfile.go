// Package lockfile keeps one process at a time on a state directory.
package lockfile

import (
	"errors"
	"os"
	"strconv"
)

// ErrLocked: another process holds the lock.
var ErrLocked = errors.New("locked by another process")

// Lock is held until Release, or until the process ends: the operating
// system drops it then, however the process went.
type Lock struct{ f *os.File }

// Acquire takes path's lock at once, creating the file, or returns
// ErrLocked. The file then holds our PID, for people only: a file left
// behind does not count, only a live holder.
func Acquire(path string) (*Lock, error) {
	f, err := lock(path)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(0); err == nil {
		f.WriteAt([]byte(strconv.Itoa(os.Getpid())+"\n"), 0)
	}
	return &Lock{f}, nil
}

// Release drops the lock. The file stays: removing it could let two
// processes each lock a file of that name.
func (l *Lock) Release() error { return l.f.Close() }
