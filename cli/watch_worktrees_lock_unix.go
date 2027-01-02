//go:build !windows

package cli

import (
	"errors"
	"log"
	"os"
	"path/filepath"
	"syscall"
)

// worktreeTaskLockHeld reports whether some process currently holds the
// Multica task lock (<task-dir>/.task_lock) via a non-blocking flock probe:
// acquiring the lock successfully means nobody holds it (it is released
// immediately), EWOULDBLOCK means an active task owns it.
func worktreeTaskLockHeld(taskDir string) (bool, error) {
	if taskDir == "" {
		return false, nil
	}
	path := filepath.Join(taskDir, ".task_lock")
	fh, err := os.OpenFile(path, os.O_RDONLY, 0600)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = fh.Close() }()

	if err := syscall.Flock(int(fh.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return true, nil
		}
		return false, err
	}
	if err := syscall.Flock(int(fh.Fd()), syscall.LOCK_UN); err != nil {
		log.Printf("watch-worktrees: failed to release probe lock on %s: %v", path, err)
	}
	return false, nil
}
