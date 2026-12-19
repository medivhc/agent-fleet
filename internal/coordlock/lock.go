// Package coordlock implements the process-level coordinator lock from
// DESIGN §3.3. A coordinator must hold an exclusive lock on
// <data_dir>/coordinator.lock for its whole lifetime so a second coordinator
// pointed at the same data directory exits instead of racing SQLite writes.
package coordlock

import (
	"errors"
	"fmt"
	"os"
	"runtime"
)

// ErrLocked means another live process already holds the coordinator lock.
var ErrLocked = errors.New("coordinator lock is held by another process")

// errWouldBlock is the platform-neutral signal from tryLock that the lock is
// currently held. Implementations map their OS-specific errno onto it.
var errWouldBlock = errors.New("coordlock: lock would block")

// Lock is one acquired coordinator lock. Release (or process exit) unlocks it.
type Lock struct {
	file *os.File
	path string
}

// Acquire creates path if needed and takes a non-blocking exclusive OS file
// lock. It reports ErrLocked when another process holds the lock. The returned
// Lock must be released before exit; the lock is also released by the OS if
// the process dies.
func Acquire(path string) (*Lock, error) {
	if path == "" {
		return nil, errors.New("coordlock: lock path is required")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("coordlock: open %s: %w", path, err)
	}
	// OpenFile mode only applies on creation; enforce 0600 for existing files
	// on platforms with POSIX permission bits. Windows relies on the data
	// directory ACL (see docs/PLATFORMS.md).
	if runtime.GOOS != "windows" {
		if err := f.Chmod(0o600); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("coordlock: chmod %s: %w", path, err)
		}
	}
	if err := tryLock(f); err != nil {
		_ = f.Close()
		if errors.Is(err, errWouldBlock) {
			return nil, fmt.Errorf("%s: %w", path, ErrLocked)
		}
		return nil, fmt.Errorf("coordlock: lock %s: %w", path, err)
	}
	return &Lock{file: f, path: path}, nil
}

// Path returns the locked file path.
func (l *Lock) Path() string {
	if l == nil {
		return ""
	}
	return l.path
}

// Release unlocks and closes the lock file. Calling Release more than once or
// on a nil Lock is a no-op.
func (l *Lock) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	unlockErr := unlock(f)
	closeErr := f.Close()
	if unlockErr != nil {
		return fmt.Errorf("coordlock: unlock %s: %w", l.path, unlockErr)
	}
	if closeErr != nil {
		return fmt.Errorf("coordlock: close %s: %w", l.path, closeErr)
	}
	return nil
}
