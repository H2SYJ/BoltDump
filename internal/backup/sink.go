package backup

import (
	"context"
	"hash"
	"io"
	"time"
)

const (
	// DefaultBufferBytes is the initial export buffer candidate (8 MiB). The
	// benchmark suite compares 4 / 8 / 16 MiB on local disk and any available
	// network share; ResolveBufferSize clamps configured overrides.
	DefaultBufferBytes int64 = 8 << 20
	MinBufferBytes     int64 = 64 << 10
	MaxBufferBytes     int64 = 128 << 20
)

// ResolveBufferSize turns a configured buffer size into a safe byte count.
// Non-positive values select the 8 MiB default.
func ResolveBufferSize(size int64) int {
	if size <= 0 {
		return int(DefaultBufferBytes)
	}
	if size < MinBufferBytes {
		return int(MinBufferBytes)
	}
	if size > MaxBufferBytes {
		return int(MaxBufferBytes)
	}
	return int(size)
}

// ExportFile is the file handle contract used by the export/copy stages, so
// tests can inject short writes, flush failures and sync failures.
type ExportFile interface {
	io.Writer
	io.Closer
	Sync() error
}

// bufferSink separates row writing, SHA-256 hashing, buffered flush and Sync
// responsibilities. Write hashes exactly the accepted input bytes and batches
// them into one underlying write per buffer; Flush writes the remaining
// buffer and reports short writes as io.ErrShortWrite; the caller owns Sync
// and Close so sync failures cannot be confused with write failures. All write
// blocking time (fills spilled to the underlying file) is tracked so the
// query/read time can be separated from local file write time.
type bufferSink struct {
	ctx        context.Context
	dst        io.Writer
	hash       hash.Hash
	buf        []byte
	n          int
	written    int64
	blockTime  time.Duration
	firstWrite time.Time
}

func newBufferSink(ctx context.Context, dst io.Writer, h hash.Hash, size int) *bufferSink {
	if size <= 0 {
		size = int(DefaultBufferBytes)
	}
	return &bufferSink{ctx: ctx, dst: dst, hash: h, buf: make([]byte, size)}
}

func (s *bufferSink) Write(p []byte) (int, error) {
	if len(p) > 0 && s.firstWrite.IsZero() {
		s.firstWrite = time.Now()
	}
	if s.ctx != nil {
		if err := s.ctx.Err(); err != nil {
			return 0, err
		}
	}
	total := 0
	for len(p) > 0 {
		if s.n == len(s.buf) {
			if err := s.Flush(); err != nil {
				return total, err
			}
		}
		space := len(s.buf) - s.n
		chunk := p
		if len(chunk) > space {
			chunk = chunk[:space]
		}
		copy(s.buf[s.n:], chunk)
		s.n += len(chunk)
		if s.hash != nil {
			_, _ = s.hash.Write(chunk)
		}
		s.written += int64(len(chunk))
		total += len(chunk)
		p = p[len(chunk):]
		if s.n == len(s.buf) && len(p) > 0 {
			if err := s.Flush(); err != nil {
				return total, err
			}
		}
	}
	return total, nil
}

// Flush writes the buffered bytes to the destination. A writer returning
// n < len(buf) without an error is reported as io.ErrShortWrite (§io.Writer
// contract) so truncation is never silently accepted.
func (s *bufferSink) Flush() error {
	if s.n == 0 {
		return nil
	}
	if s.ctx != nil {
		if err := s.ctx.Err(); err != nil {
			return err
		}
	}
	data := s.buf[:s.n]
	start := time.Now()
	defer func() { s.blockTime += time.Since(start) }()
	for len(data) > 0 {
		offered := len(data)
		n, err := s.dst.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n < offered {
			// A conforming io.Writer must return an error when it writes fewer
			// bytes than offered; treat the violation as a short write.
			return io.ErrShortWrite
		}
	}
	s.n = 0
	return nil
}

func (s *bufferSink) Written() int64               { return s.written }
func (s *bufferSink) BlockDuration() time.Duration { return s.blockTime }
func (s *bufferSink) FirstWrite() time.Time        { return s.firstWrite }
