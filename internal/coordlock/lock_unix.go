//go:build !windows

package coordlock

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// tryLock uses flock(2) on the open file description. LOCK_NB makes a second
// coordinator fail immediately instead of hanging.
func tryLock(f *os.File) error {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
		return errWouldBlock
	}
	return err
}

func unlock(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_UN)
}
