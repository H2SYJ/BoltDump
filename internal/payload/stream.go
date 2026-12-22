// Package payload reads a single manifest unit. Its digest always describes
// the original file, while consumers see the decompressed ClickHouse stream.
package payload

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/klauspost/compress/zstd"
)

type File struct {
	model.ExportConfig
	Rows, Bytes int64
	Digest      string
}

// diskReader bounds cancellation latency during a long verification and
// reports progress in on-disk bytes even when decoding a compressed frame.
type diskReader struct {
	ctx    context.Context
	r      io.Reader
	n      int64
	onRead func(int64)
}

func (d *diskReader) Read(p []byte) (int, error) {
	if err := d.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := d.r.Read(p)
	d.n += int64(n)
	if d.onRead != nil && n > 0 {
		d.onRead(int64(n))
	}
	return n, err
}

// Consume requires the consumer to finish the stream, including the final
// frame checksum. Callers own the underlying file and any database commit.
func (f File) Consume(ctx context.Context, src io.Reader, onRead func(int64), consume func(io.Reader) error) error {
	h := sha256.New()
	disk := &diskReader{ctx: ctx, r: io.TeeReader(src, h), onRead: onRead}
	var data io.Reader = disk
	if f.Compression == model.CompressionZstd {
		// The decoder accepts zero frames as EOF. BoltDump always emits a
		// real frame, including for an empty table. Reject an absent header.
		buffer := bufio.NewReader(disk)
		magic, err := buffer.Peek(4)
		if err != nil {
			return fmt.Errorf("zstd header: %w", err)
		}
		if string(magic) != "\x28\xb5\x2f\xfd" {
			return errors.New("invalid zstd frame header")
		}
		dec, err := zstd.NewReader(buffer, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(64<<20))
		if err != nil {
			return err
		}
		defer dec.Close()
		data = dec
	}
	if err := consume(data); err != nil {
		return err
	}
	var tail [1]byte
	if n, err := data.Read(tail[:]); n != 0 || err != io.EOF {
		if err != nil && err != io.EOF {
			return err
		}
		return errors.New("backup stream not fully consumed")
	}
	if f.Digest != "" && hex.EncodeToString(h.Sum(nil)) != f.Digest {
		return errors.New("backup checksum mismatch (SHA-256)")
	}
	if f.NeedsStreamCheck() && f.Digest == "" {
		return errors.New("missing backup SHA-256")
	}
	if (f.Bytes != 0 || f.NeedsStreamCheck()) && f.Bytes != disk.n {
		return fmt.Errorf("backup size mismatch: got %d, want %d", disk.n, f.Bytes)
	}
	return ctx.Err()
}

func (f File) Verify(ctx context.Context, src io.Reader, onRead func(int64)) error {
	return f.Consume(ctx, src, onRead, func(data io.Reader) error {
		var rows int64
		if f.ExportFormat == model.FormatNative {
			var err error
			rows, err = clickhouse.ValidateNative(data)
			if err != nil {
				return fmt.Errorf("Native: %w", err)
			}
		} else {
			lines := bufio.NewReaderSize(data, 64<<10)
			for {
				line, err := lines.ReadBytes('\n')
				if err == io.EOF && len(line) == 0 {
					break
				}
				if err != nil {
					return fmt.Errorf("JSONL row %d: %w", rows+1, err)
				}
				if line[0] != '{' || !json.Valid(line) {
					return fmt.Errorf("invalid JSONL row %d", rows+1)
				}
				rows++
			}
		}
		if rows != f.Rows {
			return fmt.Errorf("backup row count mismatch: got %d, want %d", rows, f.Rows)
		}
		return nil
	})
}
