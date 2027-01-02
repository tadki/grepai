//go:build !windows

package mcp

import (
	"fmt"
	"math"
	"syscall"
)

// wtFTSAvailableBytes turns statfs block counts into bytes. A non-positive
// block size is an error (never a wrap-around to a huge free space); a count
// that does not fit int64 saturates at MaxInt64.
func wtFTSAvailableBytes(blocks uint64, blockSize int64) (int64, error) {
	if blockSize <= 0 {
		return 0, fmt.Errorf("invalid filesystem block size %d", blockSize)
	}
	size := uint64(blockSize) //nolint:gosec // G115: blockSize is checked positive above
	if blocks > uint64(math.MaxInt64)/size {
		return math.MaxInt64, nil
	}
	return int64(blocks * size), nil //nolint:gosec // G115: product is bounded by MaxInt64 above
}

// wtFTSFreeDiskBytes returns bytes available to unprivileged writers on the
// filesystem holding path.
func wtFTSFreeDiskBytes(path string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, err
	}
	return wtFTSAvailableBytes(st.Bavail, int64(st.Bsize)) //nolint:unconvert // Bsize is uint32 on darwin and int64 on linux
}
