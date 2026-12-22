package payload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/klauspost/compress/zstd"
)

func TestVerifyRejectsBrokenStreamsEvenWithMatchingDiskDigest(t *testing.T) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithZeroFrames(true))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	for _, format := range []string{"jsonl", "native"} {
		plain := []byte("{\"id\":1}\n")
		if format == "native" {
			plain = []byte("\x01\x01\x02id\x05UInt8\x0a")
		}
		frame := enc.EncodeAll(plain, nil)
		brokenCRC := bytes.Clone(frame)
		brokenCRC[len(brokenCRC)-1] ^= 1
		for _, tc := range []struct {
			name  string
			data  []byte
			rows  int64
			valid bool
		}{
			{"good", frame, 1, true}, {"empty-day", enc.EncodeAll(nil, nil), 0, true},
			{"missing-frame", nil, 0, false}, {"truncated", frame[:len(frame)-1], 1, false},
			{"CRC", brokenCRC, 1, false}, {"trailing-data", append(bytes.Clone(frame), 1, 2, 3), 1, false},
			{"row-count", frame, 2, false}, {"partial-record", enc.EncodeAll(plain[:len(plain)-1], nil), 1, false},
			{"server-error", enc.EncodeAll(append(bytes.Clone(plain), []byte("Code: 42. DB::Exception\n")...), nil), 1, false},
		} {
			t.Run(format+"/"+tc.name, func(t *testing.T) {
				file := File{ExportConfig: model.ExportConfig{ExportFormat: format, Compression: "zstd"}, Rows: tc.rows, Bytes: int64(len(tc.data)), Digest: fmt.Sprintf("%x", sha256.Sum256(tc.data))}
				err := file.Verify(context.Background(), bytes.NewReader(tc.data), nil)
				if (err == nil) != tc.valid {
					t.Fatalf("valid=%t: %v", tc.valid, err)
				}
			})
		}
	}
}

func TestConsumeDetectsEarlyReturnAndCancellation(t *testing.T) {
	file := File{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := file.Consume(ctx, bytes.NewReader([]byte("unread")), nil, func(io.Reader) error { return nil }); err == nil {
		t.Fatal("incomplete read")
	}
	cancel()
	if err := file.Verify(ctx, bytes.NewReader(nil), nil); err == nil {
		t.Fatal("lost cancellation")
	}
}
