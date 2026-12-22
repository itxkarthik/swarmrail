//go:build !(unix && !aix) && !windows

package lockfile

import (
	"errors"
	"os"
)

// shortcut: no flock here (AIX, Plan 9, wasm); add fcntl locking if one
// of them ever matters.
func lock(string) (*os.File, error) { return nil, errors.ErrUnsupported }
