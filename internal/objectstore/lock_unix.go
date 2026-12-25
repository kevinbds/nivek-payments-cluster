//go:build unix

package objectstore

import (
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
)

// lockDir takes the directory for this process until Close. The system lets go
// of the lock when the process dies, whatever the reason. It is the directory
// that is locked, because a rename replaces the journal.
func lockDir(dir string) (io.Closer, error) {
	d, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	err = syscall.Flock(int(d.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	switch {
	case err == nil, errors.Is(err, errors.ErrUnsupported): // some network volumes have no locks
		return d, nil
	case errors.Is(err, syscall.EWOULDBLOCK):
		err = fmt.Errorf("%s is in use by another process", dir)
	default:
		err = fmt.Errorf("lock %s: %w", dir, err)
	}
	return nil, errors.Join(err, d.Close())
}
