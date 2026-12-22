package restore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
	"github.com/klauspost/compress/zstd"
)

type restoreRecorder struct {
	daySource
	native [][]byte
}

func (r *restoreRecorder) InsertNative(_ context.Context, _, _ string, src io.Reader) error {
	data, err := io.ReadAll(src)
	r.native = append(r.native, data)
	return err
}

func TestRestoreChecksDiskBeforeInsert(t *testing.T) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	for _, format := range []string{"native", "jsonl"} {
		for _, compression := range []string{"zstd", "none"} {
			export := model.ExportConfig{ExportFormat: format, Compression: compression}
			t.Run(export.Extension(), func(t *testing.T) {
				store, err := storage.NewStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				m := model.BackupManifest{ID: "relocated", ExportConfig: export}
				if err = store.CreateBackup(m.ID); err != nil {
					t.Fatal(err)
				}
				plain := []byte("{\"id\":10}\n")
				if format == "native" {
					plain = []byte("\x01\x01\x02id\x05UInt8\x0a")
				}
				data := plain
				if compression == "zstd" {
					data = enc.EncodeAll(plain, nil)
				}
				entry := model.DateFile{File: storage.DataFileRel("tbl", "", export), Rows: 1, Bytes: int64(len(data)), Digest: fmt.Sprintf("%x", sha256.Sum256(data))}
				path := store.DataFilePath(m.ID, "tbl", "", export)
				recorder := &restoreRecorder{}
				svc := NewService(recorder, nil)
				if export.NeedsStreamCheck() {
					corrupt := bytes.Clone(data)
					corrupt[len(data)-1] ^= 1
					if err = os.WriteFile(path, corrupt, 0600); err != nil {
						t.Fatal(err)
					}
					if svc.insertFile(context.Background(), store, m, entry, "target", "stage") == nil || len(recorder.native)+len(recorder.inserted) > 0 {
						t.Fatal("corruption reached database")
					}
				}
				if err = os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
				if err = svc.insertFile(context.Background(), store, m, entry, "target", "stage"); err != nil {
					t.Fatal(err)
				}
				if format == "native" {
					if len(recorder.native) != 1 || !bytes.Equal(recorder.native[0], plain) || len(recorder.inserted) != 0 {
						t.Fatal("wrong binary payload")
					}
				} else if len(recorder.inserted) != 1 || recorder.inserted[0] != string(plain) || len(recorder.native) != 0 {
					t.Fatal("wrong JSONL payload")
				}
			})
		}
	}
}
