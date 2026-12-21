//go:build !windows

package storage

import (
	"fmt"
	"syscall"
)

// FreeSpace returns the available bytes for the filesystem hosting path.
func FreeSpace(path string) (uint64, error) {
	dir := ExistingDirForFreeSpace(path)
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, fmt.Errorf("read free space for %s: %w", dir, err)
	}
	return st.Bavail * uint64(st.Bsize), nil
}
