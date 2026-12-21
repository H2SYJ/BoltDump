//go:build windows

package storage

import (
	"fmt"

	"golang.org/x/sys/windows"
)

// FreeSpace returns the available bytes for the volume hosting path.
func FreeSpace(path string) (uint64, error) {
	dir := ExistingDirForFreeSpace(path)
	p, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, err
	}
	var freeAvail, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(p, &freeAvail, &total, &totalFree); err != nil {
		return 0, fmt.Errorf("read free space for %s: %w", dir, err)
	}
	return freeAvail, nil
}
