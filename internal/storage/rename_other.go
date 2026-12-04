//go:build !windows

package storage

// On POSIX systems an open reader never blocks a rename, so no replacement
// error is transient in the Windows sense.
func isTransientRenameError(err error) bool { return false }
