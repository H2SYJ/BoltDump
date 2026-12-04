//go:build !windows

package storage

import "io/fs"

// On POSIX systems an open reader never blocks a rename, so no replacement
// error is transient in the Windows sense.
func isTransientRenameError(err error) bool { return false }

// POSIX replaces do not consult DOS-style read-only attributes.
func isReadOnly(info fs.FileInfo) bool { return false }
