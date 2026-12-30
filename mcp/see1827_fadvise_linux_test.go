//go:build linux

package mcp

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"syscall"
)

// see1827DropOSPageCache issues POSIX_FADV_DONTNEED on every regular file under
// dirs while Postgres is stopped, evicting them from the OS page cache so cold
// runs measure real disk reads rather than warm page cache.
func see1827DropOSPageCache(dirs []string) (int, error) {
	files := 0
	for _, dir := range dirs {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.Type().IsRegular() {
				return nil
			}
			fd, err := syscall.Open(path, syscall.O_RDONLY, 0)
			if err != nil {
				return err
			}
			_, _, errno := syscall.Syscall6(syscall.SYS_FADVISE64, uintptr(fd), 0, 0, 4, 0, 0) // POSIX_FADV_DONTNEED = 4
			_ = syscall.Close(fd)
			if errno != 0 {
				return fmt.Errorf("fadvise DONTNEED %s: %w", path, errno)
			}
			files++
			return nil
		})
		if err != nil {
			return files, err
		}
	}
	return files, nil
}
