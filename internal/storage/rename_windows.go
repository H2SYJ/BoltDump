package storage

import (
	"errors"
	"io/fs"
	"syscall"

	"golang.org/x/sys/windows"
)

// isTransientRenameError reports whether a failed file replacement is worth
// retrying. On Windows, ERROR_ACCESS_DENIED (5) and ERROR_SHARING_VIOLATION
// (32) are what an open handle on the target produces; both clear as soon as
// the holder closes it. A conflicting directory, missing permissions at the
// share level and every other failure are definitive and must not be retried.
func isTransientRenameError(err error) bool {
	return errors.Is(err, windows.ERROR_ACCESS_DENIED) || errors.Is(err, windows.ERROR_SHARING_VIOLATION)
}

// isReadOnly reports whether the target carries the Windows read-only
// attribute. Replacing such a file fails with ERROR_ACCESS_DENIED just like
// a transient open handle does, but the attribute survives until somebody
// clears it, so retrying inside a backup is pointless.
func isReadOnly(info fs.FileInfo) bool {
	const fileAttributeReadonly = 0x1
	if sys, ok := info.Sys().(*syscall.Win32FileAttributeData); ok {
		return sys.FileAttributes&fileAttributeReadonly != 0
	}
	return false
}
