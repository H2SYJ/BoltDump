package clickhouse

import (
	"errors"
	"io"
	"net"
	"syscall"
)

// Mark transport failures only where we read the export stream. In particular,
// a server exception, metadata query or failed destination write is not one.
type StreamBreak struct{ Err error }

func (e *StreamBreak) Error() string { return e.Err.Error() }
func (e *StreamBreak) Unwrap() error { return e.Err }
func exportReadError(cause, diagnostic error) error {
	var op *net.OpError
	if errors.Is(cause, io.ErrUnexpectedEOF) || errors.Is(cause, io.EOF) || errors.Is(cause, syscall.ECONNRESET) || errors.Is(cause, syscall.ECONNABORTED) || errors.As(cause, &op) && op.Op == "read" || cause != nil && cause.Error() == "unexpected EOF" {
		return &StreamBreak{diagnostic}
	}
	return diagnostic
}
