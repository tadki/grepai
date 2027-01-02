//go:build windows

package mcp

import (
	"math"
	"path/filepath"

	"golang.org/x/sys/windows"
)

// wtFTSFreeDiskBytes returns bytes available to the calling user on the volume
// holding path.
func wtFTSFreeDiskBytes(path string) (int64, error) {
	// GetDiskFreeSpaceEx documents a directory; give it the parent so the file
	// itself never has to be resolvable as a directory.
	dir, err := windows.UTF16PtrFromString(filepath.Dir(path))
	if err != nil {
		return 0, err
	}
	var avail, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(dir, &avail, &total, &totalFree); err != nil {
		return 0, err
	}
	if avail > math.MaxInt64 {
		return math.MaxInt64, nil
	}
	return int64(avail), nil //nolint:gosec // G115: bounded by the check above
}
