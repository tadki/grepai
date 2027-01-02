//go:build !windows

package mcp

import (
	"math"
	"testing"
)

// TestWTFTSAvailableBytes pins the statfs arithmetic behind the disk-space
// guards: a guard that over-reports free space would let a VACUUM fill the disk.
func TestWTFTSAvailableBytes(t *testing.T) {
	cases := []struct {
		name      string
		blocks    uint64
		blockSize int64
		want      int64
		wantErr   bool
	}{
		{name: "regular volume", blocks: 1 << 20, blockSize: 4096, want: 1 << 32},
		{name: "zero blocks", blocks: 0, blockSize: 4096, want: 0},
		{name: "zero block size is an error", blocks: 10, blockSize: 0, wantErr: true},
		{name: "negative block size is an error", blocks: 10, blockSize: -4096, wantErr: true},
		{name: "product beyond int64 saturates", blocks: math.MaxUint64, blockSize: 4096, want: math.MaxInt64},
		{name: "largest exact product", blocks: uint64(math.MaxInt64 / 4096), blockSize: 4096, want: math.MaxInt64 - (math.MaxInt64 % 4096)},
	}
	for _, tc := range cases {
		got, err := wtFTSAvailableBytes(tc.blocks, tc.blockSize)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("%s: expected an error, got %d", tc.name, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: unexpected error %v", tc.name, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}
}
