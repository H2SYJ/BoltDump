package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

type shortWriter struct {
	writes int
}

func (w *shortWriter) Write(p []byte) (int, error) {
	w.writes++
	if len(p) <= 1 {
		return 0, nil
	}
	return len(p) / 2, nil
}

func TestResolveBufferSizeAndBufferSinkContracts(t *testing.T) {
	cases := []struct {
		in   int64
		want int
	}{
		{0, int(DefaultBufferBytes)},
		{-1, int(DefaultBufferBytes)},
		{1, int(MinBufferBytes)},
		{MinBufferBytes, int(MinBufferBytes)},
		{4 << 20, 4 << 20},
		{MaxBufferBytes, int(MaxBufferBytes)},
		{MaxBufferBytes + 1, int(MaxBufferBytes)},
	}
	for _, tc := range cases {
		if got := ResolveBufferSize(tc.in); got != tc.want {
			t.Fatalf("ResolveBufferSize(%d)=%d want %d", tc.in, got, tc.want)
		}
	}

	// Short writes must surface as io.ErrShortWrite instead of silently
	// accepting a truncated buffer flush.
	sink := newBufferSink(context.Background(), &shortWriter{}, sha256.New(), 8)
	if _, err := sink.Write([]byte("abcdefgh")); err != nil {
		t.Fatal(err)
	}
	if err := sink.Flush(); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("expected io.ErrShortWrite, got %v", err)
	}

	// Write hashes only accepted bytes and batches all writes into full-buffer
	// flushes; BlockDuration tracks the underlying write calls.
	var dst bytes.Buffer
	h := sha256.New()
	sink = newBufferSink(context.Background(), &dst, h, 4)
	if n, err := sink.Write([]byte("abcdEFGH")); err != nil || n != 8 {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	if dst.Len() != 4 {
		t.Fatalf("expected one full-buffer flush (4 bytes), got %d", dst.Len())
	}
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("abcdEFGH"))
	if hex.EncodeToString(h.Sum(nil)) != hex.EncodeToString(sum[:]) {
		t.Fatal("hash mismatch")
	}
	if sink.Written() != 8 || dst.String() != "abcdEFGH" || sink.BlockDuration() < 0 {
		t.Fatalf("sink state wrong: written=%d dst=%q block=%v", sink.Written(), dst.String(), sink.BlockDuration())
	}
}

// BenchmarkBufferSinkSizes compares representative 4 / 8 / 16 MiB buffers on
// the export writer path. Run with:
//
//	go test ./internal/backup -run '^$' -bench 'BufferSinkSizes|StagingCopySizes' -benchtime=3x
//
// Set BOLTDUMP_BENCH_DEST to a local directory or UNC share to measure the
// destination copy path on real storage; without it b.TempDir() is used.
func BenchmarkBufferSinkSizes(b *testing.B) {
	const total = 32 << 20
	chunk := bytes.Repeat([]byte("{\"id\":1,\"payload\":\"0123456789abcdef\"}\n"), 1024)
	root := os.Getenv("BOLTDUMP_BENCH_DEST")
	for _, mib := range []int{4, 8, 16} {
		b.Run(fmt.Sprintf("%dMiB", mib), func(b *testing.B) {
			dir := root
			if dir == "" {
				dir = b.TempDir()
			}
			b.SetBytes(total)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				path := filepath.Join(dir, fmt.Sprintf("buffer-%d-%d.tmp", mib, i))
				f, err := os.Create(path)
				if err != nil {
					b.Fatal(err)
				}
				sink := newBufferSink(context.Background(), f, sha256.New(), ResolveBufferSize(int64(mib)<<20))
				for written := 0; written < total; written += len(chunk) {
					if _, err := sink.Write(chunk); err != nil {
						b.Fatal(err)
					}
				}
				if err := sink.Flush(); err != nil {
					b.Fatal(err)
				}
				if err := f.Sync(); err != nil {
					b.Fatal(err)
				}
				if err := f.Close(); err != nil {
					b.Fatal(err)
				}
				_ = os.Remove(path)
			}
		})
	}
}

// BenchmarkStagingCopySizes measures the staging -> destination copy path at
// 4 / 8 / 16 MiB buffers, including SHA-256 verification and destination Sync.
func BenchmarkStagingCopySizes(b *testing.B) {
	const total = 32 << 20
	root := os.Getenv("BOLTDUMP_BENCH_DEST")
	srcDir := b.TempDir()
	srcPath := filepath.Join(srcDir, "staging.jsonl")
	payload := bytes.Repeat([]byte("{\"id\":1,\"payload\":\"0123456789abcdef\"}\n"), 1024)
	data := bytes.Repeat(payload, (total+len(payload)-1)/len(payload))[:total]
	if err := os.WriteFile(srcPath, data, 0o600); err != nil {
		b.Fatal(err)
	}
	sum := sha256.Sum256(data)
	wantDigest := hex.EncodeToString(sum[:])
	for _, mib := range []int{4, 8, 16} {
		b.Run(fmt.Sprintf("%dMiB", mib), func(b *testing.B) {
			dir := root
			if dir == "" {
				dir = b.TempDir()
			}
			svc := &Service{BufferSize: int64(mib) << 20}
			b.SetBytes(total)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst := filepath.Join(dir, fmt.Sprintf("copy-%d-%d.part", mib, i))
				if err := svc.copyBody(context.Background(), srcPath, dst, total, wantDigest); err != nil {
					b.Fatal(err)
				}
				_ = os.Remove(dst)
			}
		})
	}
}
