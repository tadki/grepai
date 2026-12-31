//go:build !linux

package mcp

import (
	"errors"
)

func see1827DropOSPageCache(dirs []string) (int, error) {
	return 0, errors.New("OS page cache drop (POSIX_FADV_DONTNEED) is only implemented on Linux; SEE-1827 cold-cache repro requires Linux")
}
