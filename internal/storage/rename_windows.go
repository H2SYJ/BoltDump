package storage

import (
	"errors"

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
