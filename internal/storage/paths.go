package storage

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// IsNetworkPath reports whether path addresses a network share (UNC / SMB)
// rather than a local disk. On Windows both \\server\share and its extended
// spelling \\?\UNC\server\share are network paths; forward-slash spellings
// are accepted as well. Local drive letters and relative paths are local.
func IsNetworkPath(path string) bool {
	p := strings.TrimSpace(path)
	if p == "" {
		return false
	}
	p = strings.ReplaceAll(p, "/", `\`)
	upper := strings.ToUpper(p)
	if strings.HasPrefix(upper, `\\?\UNC\`) {
		return true
	}
	if strings.HasPrefix(p, `\\`) {
		if runtime.GOOS == "windows" {
			// \\?\C:\... is an extended-length local path, not a share.
			if strings.HasPrefix(upper, `\\?\`) {
				return false
			}
		}
		return true
	}
	return false
}

// CommitTempFile atomically replaces target with the fully written and synced
// temp file, using the same bounded retry policy as manifest replacement.
func CommitTempFile(tmp, target string) error {
	return renameWithRetry(tmp, target)
}

// removeIfExists removes path, ignoring a missing file.
func removeIfExists(path string) {
	if path == "" {
		return
	}
	err := os.Remove(path)
	if err != nil && !os.IsNotExist(err) {
		_ = err
	}
}

// ExistingDirForFreeSpace walks up from path until an existing directory is
// found, so free-space checks can report space for a staging directory that
// has not been created yet.
func ExistingDirForFreeSpace(path string) string {
	p := filepath.Clean(path)
	for {
		if info, err := os.Stat(p); err == nil && info.IsDir() {
			return p
		}
		parent := filepath.Dir(p)
		if parent == p {
			return p
		}
		p = parent
	}
}
