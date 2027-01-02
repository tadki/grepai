//go:build windows

package cli

// worktreeTaskLockHeld always reports false on Windows: the .task_lock
// advisory flock probe is a Unix-only mechanism, so activity detection there
// relies solely on the daemon status check.
func worktreeTaskLockHeld(taskDir string) (bool, error) {
	_ = taskDir
	return false, nil
}
