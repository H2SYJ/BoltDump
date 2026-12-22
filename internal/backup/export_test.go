package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/payload"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

// One revision-zero Native block with a UInt8 column, a newline in the
// binary payload, and no text framing.
type binarySource struct{ fakeSource }

func (*binarySource) ExportNative(_ context.Context, _, _ string, _ *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	n, err := io.WriteString(dst, "\x01\x01\x02id\x05UInt8\x0a")
	return 1, int64(n), err
}

func TestFormatMatrixStagingResumeAndVerify(t *testing.T) {
	for _, format := range []string{"native", "jsonl"} {
		for _, compression := range []string{"none", "zstd"} {
			for _, split := range []bool{false, true} {
				for _, staged := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/days=%v/staged=%v", format, compression, split, staged), func(t *testing.T) {
						testFormatRoundTrip(t, model.ExportConfig{ExportFormat: format, Compression: compression}, split, staged)
					})
				}
			}
		}
	}
}

func testFormatRoundTrip(t *testing.T, cfg model.ExportConfig, split, staged bool) {
	ctx := context.Background()
	src := &binarySource{}
	svc := fastStagedService(src, t.TempDir(), nil)
	svc.ForceStaging = staged
	svc.Export = cfg
	req := model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: t.TempDir()}
	if split {
		req.DateRange = dayRange()
	}
	m, err := svc.Start(ctx, req)
	if err != nil || !m.Restorable() {
		t.Fatalf("backup: %v %s", err, m.Error)
	}
	store, _ := storage.NewStore(req.Destination)
	m, err = store.LoadManifest(m.ID)
	if err != nil || m.ExportConfig != cfg || m.FileExtension != cfg.Extension() {
		t.Fatal("manifest", err, m.ExportConfig)
	}
	table := m.Tables[0]
	units := table.DateFiles
	if !split {
		units = []model.DateFile{{File: table.DataFile, Rows: table.Rows, Bytes: table.Bytes, Digest: table.Digest}}
	}
	if len(units) == 0 {
		t.Fatal("missing day units")
	}
	for _, u := range units {
		path, err := store.SafeDataPath(m.ID, u.File)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.Sum256(data)
		if !strings.HasSuffix(u.File, cfg.Extension()) || int64(len(data)) != u.Bytes || hex.EncodeToString(h[:]) != u.Digest || u.Rows != 1 {
			t.Fatalf("bad unit %+v", u)
		}
		if _, err := os.Stat(path + ".part"); !os.IsNotExist(err) {
			t.Fatal("leftover part")
		}
		unit := payload.File{ExportConfig: cfg, Rows: u.Rows, Bytes: u.Bytes, Digest: u.Digest}
		if err := unit.Verify(ctx, bytes.NewReader(data), nil); err != nil {
			t.Fatal(err)
		}
	}
	// Move the entire backup tree. Resume with an opposite global
	// setting and an interrupted unit containing incompatible bytes.
	other, _ := storage.NewStore(t.TempDir())
	if err := os.Rename(filepath.Join(store.Root, "backups"), filepath.Join(other.Root, "backups")); err != nil {
		t.Fatal(err)
	}
	m.Status = model.BackupInterrupted
	m.Tables = append(m.Tables, model.TableManifest{Name: "pending", Status: model.TablePending})
	if err := other.SaveManifest(m); err != nil {
		t.Fatal(err)
	}
	if !split {
		if err := os.WriteFile(other.DataFilePath(m.ID, "pending", "", cfg)+".part", []byte("garbage"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if cfg.ExportFormat == "native" {
		svc.Export = model.ExportConfig{ExportFormat: "jsonl", Compression: "none"}
	} else {
		svc.Export = model.ExportConfig{ExportFormat: "native", Compression: "zstd"}
	}
	if cfg.UncompressedNative() {
		svc.RequireResumeConfirmation = true
		if _, err := svc.Resume(ctx, other.Root, m.ID); err != ErrNativeConfirmation {
			t.Fatalf("resume did not require confirmation: %v", err)
		}
		svc.RequireResumeConfirmation = false
	}
	m, err = svc.Resume(ctx, other.Root, m.ID)
	if err != nil || !m.Restorable() || m.ExportConfig != cfg {
		t.Fatalf("resume %v %s", err, m.Error)
	}
	name := m.Tables[1].DataFile
	if split {
		name = m.Tables[1].DateFiles[0].File
	}
	if !strings.HasSuffix(name, cfg.Extension()) {
		t.Fatal("mixed backup", name)
	}
	if !cfg.NeedsStreamCheck() {
		return
	}
	path, _ := other.SafeDataPath(m.ID, units[0].File)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	for _, full := range []bool{false, true} {
		_, err := svc.verifyResumeFiles(ctx, other, &m, split, model.VerifyConfig{FullVerify: full, Concurrency: 1})
		if err == nil {
			t.Fatalf("accepted same-size corruption, full=%t", full)
		}
	}
}
