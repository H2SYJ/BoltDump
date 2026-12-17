package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

type countingVerifyIO struct {
	statCalls   atomic.Int64
	openCalls   atomic.Int64
	readBytes   atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	statDelay   time.Duration
	openDelay   time.Duration
	chunkDelay  time.Duration
	statErrFor  func(path string) error
	onChunkRead func(totalRead int64)
}

func (c *countingVerifyIO) trackEnter() {
	cur := c.inFlight.Add(1)
	for {
		prev := c.maxInFlight.Load()
		if cur <= prev || c.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
}

func (c *countingVerifyIO) trackLeave() {
	c.inFlight.Add(-1)
}

func (c *countingVerifyIO) Stat(path string) (os.FileInfo, error) {
	c.statCalls.Add(1)
	c.trackEnter()
	defer c.trackLeave()
	if c.statDelay > 0 {
		time.Sleep(c.statDelay)
	}
	if c.statErrFor != nil {
		if err := c.statErrFor(path); err != nil {
			return nil, err
		}
	}
	return os.Stat(path)
}

func (c *countingVerifyIO) Open(path string) (io.ReadCloser, error) {
	c.openCalls.Add(1)
	if c.openDelay > 0 {
		time.Sleep(c.openDelay)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &countingReader{file: f, io: c}, nil
}

type countingReader struct {
	file *os.File
	io   *countingVerifyIO
}

func (r *countingReader) Read(p []byte) (int, error) {
	r.io.trackEnter()
	defer r.io.trackLeave()
	if r.io.chunkDelay > 0 {
		time.Sleep(r.io.chunkDelay)
	}
	n, err := r.file.Read(p)
	if n > 0 {
		total := r.io.readBytes.Add(int64(n))
		if r.io.onChunkRead != nil {
			r.io.onChunkRead(total)
		}
	}
	return n, err
}

func (r *countingReader) Close() error { return r.file.Close() }

type trackingSource struct {
	sliceFallback
	mu       sync.Mutex
	exports  []string
	failWhen func(table string, r *clickhouse.DateRange) error
}

func (s *trackingSource) Name() string { return "fake" }
func (s *trackingSource) ListTables(context.Context, string) ([]string, error) {
	return nil, nil
}
func (s *trackingSource) CreateStatement(context.Context, string, string) (string, error) {
	return "CREATE TABLE default.t (id UInt64)", nil
}
func (s *trackingSource) ExportTable(_ context.Context, _, table string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	key := table
	if r != nil && !r.From.IsZero() {
		key += ":" + r.From.UTC().Format("2006-01-02")
	}
	s.mu.Lock()
	s.exports = append(s.exports, key)
	s.mu.Unlock()
	if s.failWhen != nil {
		if err := s.failWhen(table, r); err != nil {
			return 0, 0, err
		}
	}
	data := withDay(`{"id":1}`+"\n", r)
	if _, err := io.Copy(dst, strings.NewReader(data)); err != nil {
		return 0, 0, err
	}
	return 1, int64(len(data)), nil
}
func (s *trackingSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (s *trackingSource) Execute(context.Context, string) error                              { return nil }
func (s *trackingSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error { return nil }

func writeVerifyFixtureFile(t *testing.T, store *storage.Store, backupID, rel string, content []byte) (int64, string) {
	t.Helper()
	p, err := store.SafeDataPath(backupID, rel)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, content, 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(content)
	return int64(len(content)), hex.EncodeToString(sum[:])
}

func dayWindow(year int, month time.Month, day int) (time.Time, time.Time) {
	from := time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
	return from, from.AddDate(0, 0, 1)
}

func TestVerifyFastModeZeroNormalFileReadsAndValidEmptyFile(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "backup-fast-01"
	normBytes, normDigest := writeVerifyFixtureFile(t, store, backupID, "tables/t_norm.jsonl", []byte(`{"id":1}`+"\n"))
	emptyBytes, emptyDigest := writeVerifyFixtureFile(t, store, backupID, "tables/t_empty.jsonl", nil)
	d1Bytes, d1Digest := writeVerifyFixtureFile(t, store, backupID, "tables/t_split_done/2026-01-01.jsonl", []byte(`{"id":2,"created":"2026-01-01"}`+"\n"))
	d2Bytes, d2Digest := writeVerifyFixtureFile(t, store, backupID, "tables/t_split_done/2026-01-02.jsonl", nil)
	p1Bytes, p1Digest := writeVerifyFixtureFile(t, store, backupID, "tables/t_split_part/2026-01-01.jsonl", []byte(`{"id":3,"created":"2026-01-01"}`+"\n"))

	f1, t1 := dayWindow(2026, 1, 1)
	f2, t2 := dayWindow(2026, 1, 2)
	manifest := model.BackupManifest{
		Version:     1,
		ID:          backupID,
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
		Database:    "default",
		Source:      "fake",
		Origin:      "origin-1",
		Destination: dest,
		DateRange:   &model.DateRange{Column: "created", From: f1, To: t2},
		Split:       &model.SplitConfig{Enabled: true, Concurrency: 4},
		Status:      model.BackupFailed,
		Tables: []model.TableManifest{
			{Name: "t_norm", Status: model.TableCompleted, Rows: 1, Bytes: normBytes, Digest: normDigest, CreateSQL: "CREATE TABLE default.t_norm (id UInt64)", DataFile: "tables/t_norm.jsonl"},
			{Name: "t_empty", Status: model.TableCompleted, Rows: 0, Bytes: emptyBytes, Digest: emptyDigest, CreateSQL: "CREATE TABLE default.t_empty (id UInt64)", DataFile: "tables/t_empty.jsonl"},
			{
				Name: "t_split_done", Status: model.TableCompleted, Layout: model.DayLayout, Rows: 1, Bytes: d1Bytes + d2Bytes,
				CreateSQL: "CREATE TABLE default.t_split_done (id UInt64)", DataFile: "tables/t_split_done",
				DateFiles: []model.DateFile{
					{Date: "2026-01-01", File: "tables/t_split_done/2026-01-01.jsonl", Rows: 1, Bytes: d1Bytes, Digest: d1Digest},
					{Date: "2026-01-02", File: "tables/t_split_done/2026-01-02.jsonl", Rows: 0, Bytes: d2Bytes, Digest: d2Digest},
				},
			},
			{
				Name: "t_split_part", Status: model.TableInProgress, Layout: model.DayLayout,
				CreateSQL: "CREATE TABLE default.t_split_part (id UInt64)", DataFile: "tables/t_split_part",
				Slices: []model.SliceManifest{
					{
						Index: 0, Day: "2026-01-01", From: f1, To: t1, Status: model.TableCompleted, Rows: 1, Bytes: p1Bytes, Digest: p1Digest,
						Days: []model.DateFile{{Date: "2026-01-01", File: "tables/t_split_part/2026-01-01.jsonl", Rows: 1, Bytes: p1Bytes, Digest: p1Digest}},
					},
					{Index: 1, Day: "2026-01-02", From: f2, To: t2, Status: model.TablePending},
				},
			},
		},
	}
	if err := store.SaveManifest(manifest); err != nil {
		t.Fatal(err)
	}

	vio := &countingVerifyIO{}
	src := &trackingSource{}
	svc := NewService(nil, src, "origin-1", nil)
	svc.Verify = model.VerifyConfig{FullVerify: false, Concurrency: 2}
	svc.VerifyIO = vio

	out, err := svc.Resume(context.Background(), dest, backupID)
	if err != nil {
		t.Fatalf("Resume failed: %v", err)
	}
	if out.Status != model.BackupCompleted {
		t.Fatalf("expected completed, got %s", out.Status)
	}
	if vio.openCalls.Load() != 0 || vio.readBytes.Load() != 0 {
		t.Fatalf("fast mode must read 0 normal-file bytes: open=%d read=%d", vio.openCalls.Load(), vio.readBytes.Load())
	}
	if vio.statCalls.Load() != 5 {
		t.Fatalf("expected 5 stat calls, got %d", vio.statCalls.Load())
	}
	stats := svc.LastVerifyStats()
	if stats == nil || stats.Mode != model.VerifyFast || stats.ReadBytes != 0 || stats.VerifiedFiles != 5 || stats.SkippedBytes != normBytes+d1Bytes+p1Bytes {
		t.Fatalf("unexpected verify stats: %+v", stats)
	}
	if !slices.Equal(src.exports, []string{"t_split_part:2026-01-02"}) {
		t.Fatalf("expected only pending slice re-export, got %v", src.exports)
	}
}

func TestVerifyMissingReliableSizeFallbackAndError(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}

	// Case A: Bytes=0 while Rows>0 (unreliable size), Digest present -> falls back to digest check and passes.
	backupA := "backup-unreliable-a"
	_, digestA := writeVerifyFixtureFile(t, store, backupA, "tables/t1.jsonl", []byte(`{"id":1}`+"\n"))
	if err := store.SaveManifest(model.BackupManifest{
		Version: 1, ID: backupA, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: "default", Source: "fake", Origin: "origin-1", Destination: dest, Status: model.BackupFailed,
		Tables: []model.TableManifest{
			{Name: "t1", Status: model.TableCompleted, Rows: 1, Bytes: 0, Digest: digestA, CreateSQL: "CREATE TABLE default.t1 (id UInt64)", DataFile: "tables/t1.jsonl"},
			{Name: "t2", Status: model.TablePending},
		},
	}); err != nil {
		t.Fatal(err)
	}
	vioA := &countingVerifyIO{}
	svcA := NewService(nil, &trackingSource{}, "origin-1", nil)
	svcA.Verify = model.VerifyConfig{FullVerify: false, Concurrency: 2}
	svcA.VerifyIO = vioA
	if _, err := svcA.Resume(context.Background(), dest, backupA); err != nil {
		t.Fatalf("expected fallback digest verification to pass, got %v", err)
	}
	if vioA.openCalls.Load() != 1 || vioA.readBytes.Load() == 0 {
		t.Fatalf("expected digest fallback read when size is unreliable, got open=%d read=%d", vioA.openCalls.Load(), vioA.readBytes.Load())
	}

	// Case B: Bytes=0, Rows=0, Digest="" -> unverifiable, must error explicitly.
	backupB := "backup-unreliable-b"
	writeVerifyFixtureFile(t, store, backupB, "tables/t1.jsonl", nil)
	if err := store.SaveManifest(model.BackupManifest{
		Version: 1, ID: backupB, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: "default", Source: "fake", Origin: "origin-1", Destination: dest, Status: model.BackupFailed,
		Tables: []model.TableManifest{
			{Name: "t1", Status: model.TableCompleted, Rows: 0, Bytes: 0, Digest: "", CreateSQL: "CREATE TABLE default.t1 (id UInt64)", DataFile: "tables/t1.jsonl"},
			{Name: "t2", Status: model.TablePending},
		},
	}); err != nil {
		t.Fatal(err)
	}
	svcB := NewService(nil, &trackingSource{}, "origin-1", nil)
	_, err = svcB.Resume(context.Background(), dest, backupB)
	var ve *VerifyError
	if !errors.As(err, &ve) || ve.Code != ErrVerifyUnverifiable {
		t.Fatalf("expected ErrVerifyUnverifiable, got %v", err)
	}
}

func TestVerifyEqualLengthTamperFastPassesFullDetects(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "backup-tamper-eq"
	orig := []byte(`{"id":1001}` + "\n")
	nBytes, origDigest := writeVerifyFixtureFile(t, store, backupID, "tables/t_done.jsonl", orig)
	if err := store.SaveManifest(model.BackupManifest{
		Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: "default", Source: "fake", Origin: "origin-1", Destination: dest, Status: model.BackupFailed,
		Tables: []model.TableManifest{
			{Name: "t_done", Status: model.TableCompleted, Rows: 1, Bytes: nBytes, Digest: origDigest, CreateSQL: "CREATE TABLE default.t_done (id UInt64)", DataFile: "tables/t_done.jsonl"},
			{Name: "t_next", Status: model.TablePending},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Equal-length tamper: same byte count, different content.
	tampered := []byte(`{"id":9001}` + "\n")
	if len(tampered) != len(orig) {
		t.Fatalf("fixture must keep equal length")
	}
	writeVerifyFixtureFile(t, store, backupID, "tables/t_done.jsonl", tampered)

	// Full mode must detect equal-length tamper and abort without mutating manifest.
	manifestPath := filepath.Join(dest, "backups", backupID, "manifest.json")
	beforeBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}

	srcFull := &trackingSource{}
	vioFull := &countingVerifyIO{}
	svcFull := NewService(nil, srcFull, "origin-1", nil)
	svcFull.Verify = model.VerifyConfig{FullVerify: true, Concurrency: 2}
	svcFull.VerifyIO = vioFull
	_, err = svcFull.Resume(context.Background(), dest, backupID)
	var ve *VerifyError
	if !errors.As(err, &ve) || ve.Code != ErrVerifyChecksumMismatch || ve.Table != "t_done" || !ve.TableCompleted {
		t.Fatalf("expected ErrVerifyChecksumMismatch on t_done, got %v", err)
	}
	if len(srcFull.exports) != 0 {
		t.Fatalf("aborted resume must not export anything, got %v", srcFull.exports)
	}
	afterBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(beforeBytes, afterBytes) {
		t.Fatalf("aborted verify must not mutate manifest.json")
	}

	// Fast mode checks only existence + byte size (0 B read), so equal-length tamper passes.
	srcFast := &trackingSource{}
	vioFast := &countingVerifyIO{}
	svcFast := NewService(nil, srcFast, "origin-1", nil)
	svcFast.Verify = model.VerifyConfig{FullVerify: false, Concurrency: 2}
	svcFast.VerifyIO = vioFast
	if _, err := svcFast.Resume(context.Background(), dest, backupID); err != nil {
		t.Fatalf("expected fast mode to pass equal-length tamper, got %v", err)
	}
	if vioFast.readBytes.Load() != 0 || vioFast.openCalls.Load() != 0 {
		t.Fatalf("expected 0 reads in fast mode, got open=%d read=%d", vioFast.openCalls.Load(), vioFast.readBytes.Load())
	}
}

func TestVerifyCompletedTableAnomaliesAbortWithoutMutatingManifest(t *testing.T) {
	cases := []struct {
		name     string
		split    bool
		mutate   func(t *testing.T, path string)
		wantCode VerifyErrorCode
	}{
		{
			name:     "whole_missing",
			mutate:   func(t *testing.T, path string) { _ = os.Remove(path) },
			wantCode: ErrVerifyFileMissing,
		},
		{
			name:     "whole_truncated",
			mutate:   func(t *testing.T, path string) { _ = os.WriteFile(path, []byte(`{"id":1`), 0o644) },
			wantCode: ErrVerifySizeMismatch,
		},
		{
			name:     "whole_appended",
			mutate:   func(t *testing.T, path string) { _ = os.WriteFile(path, []byte(`{"id":1}`+"\nextra\n"), 0o644) },
			wantCode: ErrVerifySizeMismatch,
		},
		{
			name:     "split_day_missing",
			split:    true,
			mutate:   func(t *testing.T, path string) { _ = os.Remove(path) },
			wantCode: ErrVerifyFileMissing,
		},
		{
			name:     "split_day_size_mismatch",
			split:    true,
			mutate:   func(t *testing.T, path string) { _ = os.WriteFile(path, []byte(`short`), 0o644) },
			wantCode: ErrVerifySizeMismatch,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := t.TempDir()
			store, err := storage.NewStore(dest)
			if err != nil {
				t.Fatal(err)
			}
			backupID := "backup-" + tc.name
			var tables []model.TableManifest
			var targetPath string

			if tc.split {
				d1Bytes, d1Digest := writeVerifyFixtureFile(t, store, backupID, "tables/t_done/2026-01-01.jsonl", []byte(`{"id":1,"created":"2026-01-01"}`+"\n"))
				d2Bytes, d2Digest := writeVerifyFixtureFile(t, store, backupID, "tables/t_done/2026-01-02.jsonl", []byte(`{"id":2,"created":"2026-01-02"}`+"\n"))
				targetPath, _ = store.SafeDataPath(backupID, "tables/t_done/2026-01-02.jsonl")
				tables = []model.TableManifest{
					{
						Name: "t_done", Status: model.TableCompleted, Layout: model.DayLayout, Rows: 2, Bytes: d1Bytes + d2Bytes,
						CreateSQL: "CREATE TABLE default.t_done (id UInt64)", DataFile: "tables/t_done",
						DateFiles: []model.DateFile{
							{Date: "2026-01-01", File: "tables/t_done/2026-01-01.jsonl", Rows: 1, Bytes: d1Bytes, Digest: d1Digest},
							{Date: "2026-01-02", File: "tables/t_done/2026-01-02.jsonl", Rows: 1, Bytes: d2Bytes, Digest: d2Digest},
						},
					},
					{Name: "t_pending", Status: model.TablePending},
				}
			} else {
				b, d := writeVerifyFixtureFile(t, store, backupID, "tables/t_done.jsonl", []byte(`{"id":1}`+"\n"))
				targetPath, _ = store.SafeDataPath(backupID, "tables/t_done.jsonl")
				tables = []model.TableManifest{
					{Name: "t_done", Status: model.TableCompleted, Rows: 1, Bytes: b, Digest: d, CreateSQL: "CREATE TABLE default.t_done (id UInt64)", DataFile: "tables/t_done.jsonl"},
					{Name: "t_pending", Status: model.TablePending},
				}
			}

			if err := store.SaveManifest(model.BackupManifest{
				Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
				Database: "default", Source: "fake", Origin: "origin-1", Destination: dest, Status: model.BackupFailed,
				Tables: tables,
			}); err != nil {
				t.Fatal(err)
			}

			tc.mutate(t, targetPath)
			manifestPath := filepath.Join(dest, "backups", backupID, "manifest.json")
			beforeManifest, err := os.ReadFile(manifestPath)
			if err != nil {
				t.Fatal(err)
			}

			src := &trackingSource{}
			svc := NewService(nil, src, "origin-1", nil)
			_, err = svc.Resume(context.Background(), dest, backupID)
			var ve *VerifyError
			if !errors.As(err, &ve) {
				t.Fatalf("expected *VerifyError, got %v", err)
			}
			if ve.Code != tc.wantCode || ve.Table != "t_done" || !ve.TableCompleted {
				t.Fatalf("unexpected verify error: %+v", ve)
			}
			if tc.split && ve.Date != "2026-01-02" {
				t.Fatalf("expected date 2026-01-02 on split error, got %q", ve.Date)
			}
			if slices.Contains(ve.VerifiedTables, "t_done") {
				t.Fatalf("failed split table must not appear in VerifiedTables: %v", ve.VerifiedTables)
			}
			if len(src.exports) != 0 {
				t.Fatalf("must not export after completed-table verify abort: %v", src.exports)
			}
			afterManifest, err := os.ReadFile(manifestPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(beforeManifest, afterManifest) {
				t.Fatalf("manifest.json must remain unmodified on verify abort")
			}
		})
	}
}

func TestVerifyIncompleteSplitTableSelectiveReexportAPP21(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "backup-app21-selective"
	d1Content := []byte(`{"id":101,"created":"2026-01-01"}` + "\n")
	d1Bytes, d1Digest := writeVerifyFixtureFile(t, store, backupID, "tables/events/2026-01-01.jsonl", d1Content)
	d2Content := []byte(`{"id":202,"created":"2026-01-02"}` + "\n")
	d2Bytes, d2Digest := writeVerifyFixtureFile(t, store, backupID, "tables/events/2026-01-02.jsonl", d2Content)
	// Tamper day 2 with equal-length bytes so full verify catches it while day 1 stays valid.
	tamperedD2 := []byte(`{"id":999,"created":"2026-01-02"}` + "\n")
	writeVerifyFixtureFile(t, store, backupID, "tables/events/2026-01-02.jsonl", tamperedD2)

	f1, t1 := dayWindow(2026, 1, 1)
	f2, t2 := dayWindow(2026, 1, 2)
	f3, t3 := dayWindow(2026, 1, 3)

	if err := store.SaveManifest(model.BackupManifest{
		Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: "default", Source: "fake", Origin: "origin-1", Destination: dest,
		DateRange: &model.DateRange{Column: "created", From: f1, To: t3},
		Split:     &model.SplitConfig{Enabled: true, Concurrency: 2},
		Status:    model.BackupFailed,
		Tables: []model.TableManifest{
			{
				Name: "events", Status: model.TableInProgress, Layout: model.DayLayout,
				CreateSQL: "CREATE TABLE default.events (id UInt64)", DataFile: "tables/events",
				Slices: []model.SliceManifest{
					{
						Index: 0, Day: "2026-01-01", From: f1, To: t1, Status: model.TableCompleted, Rows: 1, Bytes: d1Bytes, Digest: d1Digest,
						Days: []model.DateFile{{Date: "2026-01-01", File: "tables/events/2026-01-01.jsonl", Rows: 1, Bytes: d1Bytes, Digest: d1Digest}},
					},
					{
						Index: 1, Day: "2026-01-02", From: f2, To: t2, Status: model.TableCompleted, Rows: 1, Bytes: d2Bytes, Digest: d2Digest,
						Days: []model.DateFile{{Date: "2026-01-02", File: "tables/events/2026-01-02.jsonl", Rows: 1, Bytes: d2Bytes, Digest: d2Digest}},
					},
					{Index: 2, Day: "2026-01-03", From: f3, To: t3, Status: model.TablePending},
				},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	src := &trackingSource{}
	svc := NewService(nil, src, "origin-1", nil)
	svc.Verify = model.VerifyConfig{FullVerify: true, Concurrency: 2}
	out, err := svc.Resume(context.Background(), dest, backupID)
	if err != nil {
		t.Fatalf("expected selective re-export to succeed, got %v", err)
	}
	if out.Status != model.BackupCompleted {
		t.Fatalf("expected completed, got %s", out.Status)
	}
	slices.Sort(src.exports)
	if !slices.Equal(src.exports, []string{"events:2026-01-02", "events:2026-01-03"}) {
		t.Fatalf("expected only day 2 (tampered) and day 3 (pending) re-exported, got %v", src.exports)
	}
	p1, _ := store.SafeDataPath(backupID, "tables/events/2026-01-01.jsonl")
	gotD1, _ := os.ReadFile(p1)
	if !bytes.Equal(gotD1, d1Content) {
		t.Fatalf("healthy day 1 file must remain untouched")
	}
}

func TestVerifyAccessErrorDoesNotCorruptOrReexport(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "backup-access-err"
	d1Bytes, d1Digest := writeVerifyFixtureFile(t, store, backupID, "tables/events/2026-01-01.jsonl", []byte(`{"id":1,"created":"2026-01-01"}`+"\n"))
	f1, t1 := dayWindow(2026, 1, 1)
	f2, t2 := dayWindow(2026, 1, 2)
	if err := store.SaveManifest(model.BackupManifest{
		Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: "default", Source: "fake", Origin: "origin-1", Destination: dest,
		DateRange: &model.DateRange{Column: "created", From: f1, To: t2},
		Split:     &model.SplitConfig{Enabled: true, Concurrency: 2},
		Status:    model.BackupFailed,
		Tables: []model.TableManifest{
			{
				Name: "events", Status: model.TableInProgress, Layout: model.DayLayout,
				CreateSQL: "CREATE TABLE default.events (id UInt64)", DataFile: "tables/events",
				Slices: []model.SliceManifest{
					{
						Index: 0, Day: "2026-01-01", From: f1, To: t1, Status: model.TableCompleted, Rows: 1, Bytes: d1Bytes, Digest: d1Digest,
						Days: []model.DateFile{{Date: "2026-01-01", File: "tables/events/2026-01-01.jsonl", Rows: 1, Bytes: d1Bytes, Digest: d1Digest}},
					},
					{Index: 1, Day: "2026-01-02", From: f2, To: t2, Status: model.TablePending},
				},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	src := &trackingSource{}
	vio := &countingVerifyIO{
		statErrFor: func(string) error { return errors.New("network share unavailable") },
	}
	svc := NewService(nil, src, "origin-1", nil)
	svc.VerifyIO = vio
	_, err = svc.Resume(context.Background(), dest, backupID)
	var ve *VerifyError
	if !errors.As(err, &ve) || ve.Code != ErrVerifyAccessFailed {
		t.Fatalf("expected ErrVerifyAccessFailed, got %v", err)
	}
	if len(src.exports) != 0 {
		t.Fatalf("access failure must not trigger re-export, got %v", src.exports)
	}
}

func TestVerifyConcurrencySerialAndParallelIndependentOfExportSplit(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "backup-concurrency"
	var tables []model.TableManifest
	for i := 0; i < 8; i++ {
		name := "t_" + string(rune('a'+i))
		rel := "tables/" + name + ".jsonl"
		b, d := writeVerifyFixtureFile(t, store, backupID, rel, []byte(`{"id":1}`+"\n"))
		tables = append(tables, model.TableManifest{
			Name: name, Status: model.TableCompleted, Rows: 1, Bytes: b, Digest: d,
			CreateSQL: "CREATE TABLE default." + name + " (id UInt64)", DataFile: rel,
		})
	}
	// Include one pending table so Resume runs the verify phase, with Split.Concurrency=6
	// to prove verify concurrency does not inherit export split concurrency.
	f1, t1 := dayWindow(2026, 1, 1)
	tables = append(tables, model.TableManifest{Name: "t_last", Status: model.TablePending})
	if err := store.SaveManifest(model.BackupManifest{
		Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: "default", Source: "fake", Origin: "origin-1", Destination: dest,
		DateRange: &model.DateRange{Column: "created", From: f1, To: t1},
		Split:     &model.SplitConfig{Enabled: true, Concurrency: 6},
		Status:    model.BackupFailed,
		Tables:    tables,
	}); err != nil {
		t.Fatal(err)
	}

	// Serial: concurrency = 1
	vio1 := &countingVerifyIO{statDelay: 15 * time.Millisecond}
	svc1 := NewService(nil, &trackingSource{}, "origin-1", nil)
	svc1.Verify = model.VerifyConfig{FullVerify: false, Concurrency: 1}
	svc1.VerifyIO = vio1
	if _, err := svc1.Resume(context.Background(), dest, backupID); err != nil {
		t.Fatal(err)
	}
	if vio1.maxInFlight.Load() != 1 {
		t.Fatalf("concurrency=1 expected maxInFlight=1, got %d", vio1.maxInFlight.Load())
	}

	// Reset manifest to failed so we can resume again with concurrency = 4
	m, err := store.LoadManifest(backupID)
	if err != nil {
		t.Fatal(err)
	}
	m.Status = model.BackupFailed
	m.Tables[len(m.Tables)-1] = model.TableManifest{Name: "t_last", Status: model.TablePending}
	if err := store.SaveManifest(m); err != nil {
		t.Fatal(err)
	}

	vio4 := &countingVerifyIO{statDelay: 25 * time.Millisecond}
	svc4 := NewService(nil, &trackingSource{}, "origin-1", nil)
	svc4.Verify = model.VerifyConfig{FullVerify: false, Concurrency: 4}
	svc4.VerifyIO = vio4
	if _, err := svc4.Resume(context.Background(), dest, backupID); err != nil {
		t.Fatal(err)
	}
	max4 := vio4.maxInFlight.Load()
	if max4 < 2 || max4 > 4 {
		t.Fatalf("concurrency=4 expected 2 <= maxInFlight <= 4, got %d", max4)
	}
}

func TestVerifyProgressMonotonicWarmupAndCancelCleanly(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "backup-progress-cancel"
	payload := bytes.Repeat([]byte("a"), 512*1024) // 8 chunks of 64 KiB
	b1, d1 := writeVerifyFixtureFile(t, store, backupID, "tables/t1.jsonl", payload)
	b2, d2 := writeVerifyFixtureFile(t, store, backupID, "tables/t2.jsonl", payload)

	if err := store.SaveManifest(model.BackupManifest{
		Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: "default", Source: "fake", Origin: "origin-1", Destination: dest, Status: model.BackupFailed,
		Tables: []model.TableManifest{
			{Name: "t1", Status: model.TableCompleted, Rows: 100, Bytes: b1, Digest: d1, CreateSQL: "CREATE TABLE default.t1 (id UInt64)", DataFile: "tables/t1.jsonl"},
			{Name: "t2", Status: model.TableCompleted, Rows: 100, Bytes: b2, Digest: d2, CreateSQL: "CREATE TABLE default.t2 (id UInt64)", DataFile: "tables/t2.jsonl"},
			{Name: "t3", Status: model.TablePending},
		},
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	var snaps []*VerifySnapshot
	vioCancel := &countingVerifyIO{
		chunkDelay: 40 * time.Millisecond,
		onChunkRead: func(totalRead int64) {
			if totalRead >= 192*1024 {
				cancel()
			}
		},
	}
	svcCancel := NewService(nil, &trackingSource{}, "origin-1", func(p Progress) {
		if p.Verify != nil {
			if p.Done != 0 || p.Total != 0 {
				t.Errorf("verify progress must keep Done=0, Total=0; got %d/%d", p.Done, p.Total)
			}
			mu.Lock()
			snaps = append(snaps, p.Verify)
			mu.Unlock()
		}
	})
	svcCancel.Verify = model.VerifyConfig{FullVerify: true, Concurrency: 1}
	svcCancel.VerifyIO = vioCancel
	_, err = svcCancel.Resume(ctx, dest, backupID)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	var ve *VerifyError
	if errors.As(err, &ve) {
		t.Fatalf("cancel must not report VerifyError corruption: %+v", ve)
	}
	mu.Lock()
	if len(snaps) == 0 {
		t.Fatalf("expected verify progress snapshots before cancel")
	}
	if snaps[0].SampleReady || snaps[0].ETAText != "估算中" {
		t.Fatalf("expected initial snapshot to be warming up with 估算中, got %+v", snaps[0])
	}
	prevPct := -1
	for _, s := range snaps {
		if s.Percent < prevPct {
			t.Fatalf("progress percent regressed: %d -> %d", prevPct, s.Percent)
		}
		prevPct = s.Percent
	}
	mu.Unlock()

	// Subsequent resume without cancel must succeed and reach SampleReady after >= 500ms.
	var fullSnaps []*VerifySnapshot
	vioOK := &countingVerifyIO{chunkDelay: 80 * time.Millisecond}
	svcOK := NewService(nil, &trackingSource{}, "origin-1", func(p Progress) {
		if p.Verify != nil {
			mu.Lock()
			fullSnaps = append(fullSnaps, p.Verify)
			mu.Unlock()
		}
	})
	svcOK.Verify = model.VerifyConfig{FullVerify: true, Concurrency: 2}
	svcOK.VerifyIO = vioOK
	out, err := svcOK.Resume(context.Background(), dest, backupID)
	if err != nil {
		t.Fatalf("subsequent resume failed: %v", err)
	}
	if out.Status != model.BackupCompleted {
		t.Fatalf("expected completed, got %s", out.Status)
	}
	mu.Lock()
	sawReady := false
	for _, s := range fullSnaps {
		if s.SampleReady && s.ReadSpeedBytesPerSec > 0 && s.ETAText != "" && s.ETAText != "估算中" {
			sawReady = true
			break
		}
	}
	mu.Unlock()
	if !sawReady {
		t.Fatalf("expected SampleReady snapshot with speed & ETA after >=500ms")
	}
}

func TestVerifySameBatchFastVsFullComparison(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "backup-bench-compare"
	const fileSize = 16 * 1024 * 1024 // 16 MiB per file x 4 files = 64 MiB batch
	chunk := bytes.Repeat([]byte("0123456789abcdef"), fileSize/16)

	var tables []model.TableManifest
	for i := 0; i < 4; i++ {
		name := "big_" + string(rune('a'+i))
		rel := "tables/" + name + ".jsonl"
		b, d := writeVerifyFixtureFile(t, store, backupID, rel, chunk)
		tables = append(tables, model.TableManifest{
			Name: name, Status: model.TableCompleted, Rows: 10000, Bytes: b, Digest: d,
			CreateSQL: "CREATE TABLE default." + name + " (id UInt64)", DataFile: rel,
		})
	}
	tables = append(tables, model.TableManifest{Name: "t_tail", Status: model.TablePending})

	resetManifest := func() {
		if err := store.SaveManifest(model.BackupManifest{
			Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
			Database: "default", Source: "fake", Origin: "origin-1", Destination: dest, Status: model.BackupFailed,
			Tables: slices.Clone(tables),
		}); err != nil {
			t.Fatal(err)
		}
	}

	runCase := func(label string, full bool, vio *countingVerifyIO) VerifyStats {
		resetManifest()
		svc := NewService(nil, &trackingSource{}, "origin-1", nil)
		svc.Verify = model.VerifyConfig{FullVerify: full, Concurrency: 2}
		svc.VerifyIO = vio
		if _, err := svc.Resume(context.Background(), dest, backupID); err != nil {
			t.Fatalf("%s failed: %v", label, err)
		}
		st := svc.LastVerifyStats()
		if st == nil {
			t.Fatalf("%s missing verify stats", label)
		}
		t.Logf("[%s] mode=%s concurrency=%d files=%d duration=%s readBytes=%d skippedBytes=%d",
			label, st.Mode, st.Concurrency, st.VerifiedFiles, st.Duration.Round(time.Microsecond), st.ReadBytes, st.SkippedBytes)
		return *st
	}

	localFast := runCase("local-fast", false, &countingVerifyIO{})
	localFull := runCase("local-full", true, &countingVerifyIO{})
	nasFast := runCase("nas-sim-fast", false, &countingVerifyIO{statDelay: 2 * time.Millisecond})
	nasFull := runCase("nas-sim-full", true, &countingVerifyIO{statDelay: 2 * time.Millisecond, openDelay: 3 * time.Millisecond, chunkDelay: 2 * time.Millisecond})

	const totalBatchBytes = 4 * fileSize
	if localFast.ReadBytes != 0 || localFast.SkippedBytes != totalBatchBytes {
		t.Fatalf("local-fast unexpected read/skipped: %+v", localFast)
	}
	if localFull.ReadBytes != totalBatchBytes {
		t.Fatalf("local-full expected %d readBytes, got %d", totalBatchBytes, localFull.ReadBytes)
	}
	if nasFast.ReadBytes != 0 || nasFast.SkippedBytes != totalBatchBytes {
		t.Fatalf("nas-sim-fast unexpected read/skipped: %+v", nasFast)
	}
	if nasFull.ReadBytes != totalBatchBytes || nasFull.Duration <= nasFast.Duration {
		t.Fatalf("nas-sim-full expected full read and slower duration than fast: fast=%s full=%s", nasFast.Duration, nasFull.Duration)
	}
}

func TestVerifyManualStopPersistsInterruptedAndIsResumable(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "backup-manual-stop-verify"
	payload := bytes.Repeat([]byte("a"), 512*1024)
	b1, d1 := writeVerifyFixtureFile(t, store, backupID, "tables/t1.jsonl", payload)
	b2, d2 := writeVerifyFixtureFile(t, store, backupID, "tables/t2.jsonl", payload)

	origTables := []model.TableManifest{
		{Name: "t1", Status: model.TableCompleted, Rows: 100, Bytes: b1, Digest: d1, CreateSQL: "CREATE TABLE default.t1 (id UInt64)", DataFile: "tables/t1.jsonl"},
		{Name: "t2", Status: model.TableCompleted, Rows: 100, Bytes: b2, Digest: d2, CreateSQL: "CREATE TABLE default.t2 (id UInt64)", DataFile: "tables/t2.jsonl"},
		{Name: "t3", Status: model.TablePending},
	}
	if err := store.SaveManifest(model.BackupManifest{
		Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: "default", Source: "fake", Origin: "origin-1", Destination: dest, Status: model.BackupFailed,
		Error:  "previous failure",
		Tables: slices.Clone(origTables),
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	vioCancel := &countingVerifyIO{
		chunkDelay: 40 * time.Millisecond,
		onChunkRead: func(totalRead int64) {
			if totalRead >= 192*1024 {
				cancel(model.ErrManuallyStopped)
			}
		},
	}
	src := &trackingSource{}
	svc := NewService(nil, src, "origin-1", nil)
	svc.Verify = model.VerifyConfig{FullVerify: true, Concurrency: 1}
	svc.VerifyIO = vioCancel

	out, err := svc.Resume(ctx, dest, backupID)
	if err == nil {
		t.Fatal("expected manual stop error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if !strings.Contains(err.Error(), "手动停止") {
		t.Fatalf("expected manual-stop wording in error for UI toast suppression, got %v", err)
	}
	var ve *VerifyError
	if errors.As(err, &ve) {
		t.Fatalf("manual stop must not return VerifyError: %+v", ve)
	}
	if out.Status != model.BackupInterrupted {
		t.Fatalf("expected returned status interrupted, got %s", out.Status)
	}
	if !strings.Contains(out.Error, "任务已手动停止") {
		t.Fatalf("expected manual-stop error in manifest, got %q", out.Error)
	}

	reloaded, err := store.LoadManifest(backupID)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.Status != model.BackupInterrupted {
		t.Fatalf("expected persisted status interrupted, got %s", reloaded.Status)
	}
	if !strings.Contains(reloaded.Error, "任务已手动停止") {
		t.Fatalf("expected persisted manual-stop error, got %q", reloaded.Error)
	}
	for i := 0; i < 2; i++ {
		if !reflect.DeepEqual(reloaded.Tables[i], origTables[i]) {
			t.Fatalf("completed table %d mutated on manual stop: got %+v want %+v", i, reloaded.Tables[i], origTables[i])
		}
	}
	if len(src.exports) != 0 {
		t.Fatalf("manual stop during verify must not start exports, got %v", src.exports)
	}

	// Resuming again without cancel must complete and only export pending t3.
	srcOK := &trackingSource{}
	svcOK := NewService(nil, srcOK, "origin-1", nil)
	svcOK.Verify = model.VerifyConfig{FullVerify: true, Concurrency: 2}
	resumed, err := svcOK.Resume(context.Background(), dest, backupID)
	if err != nil {
		t.Fatalf("subsequent resume failed: %v", err)
	}
	if resumed.Status != model.BackupCompleted {
		t.Fatalf("expected completed, got %s", resumed.Status)
	}
	if !slices.Equal(srcOK.exports, []string{"t3"}) {
		t.Fatalf("expected only pending table t3 exported, got %v", srcOK.exports)
	}
}

func TestVerifyRealErrorNotMisclassifiedAsManualStop(t *testing.T) {
	cases := []struct {
		name     string
		tamper   bool
		statErr  error
		wantCode VerifyErrorCode
	}{
		{
			name:     "checksum_mismatch",
			tamper:   true,
			wantCode: ErrVerifyChecksumMismatch,
		},
		{
			name:     "access_failed",
			statErr:  errors.New("network share unavailable"),
			wantCode: ErrVerifyAccessFailed,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := t.TempDir()
			store, err := storage.NewStore(dest)
			if err != nil {
				t.Fatal(err)
			}
			backupID := "backup-real-err-" + tc.name
			b1, d1 := writeVerifyFixtureFile(t, store, backupID, "tables/t1.jsonl", []byte(`{"id":1}`+"\n"))
			if tc.tamper {
				writeVerifyFixtureFile(t, store, backupID, "tables/t1.jsonl", []byte(`{"id":9}`+"\n"))
			}
			if err := store.SaveManifest(model.BackupManifest{
				Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
				Database: "default", Source: "fake", Origin: "origin-1", Destination: dest, Status: model.BackupFailed,
				Error: "previous failure",
				Tables: []model.TableManifest{
					{Name: "t1", Status: model.TableCompleted, Rows: 1, Bytes: b1, Digest: d1, CreateSQL: "CREATE TABLE default.t1 (id UInt64)", DataFile: "tables/t1.jsonl"},
					{Name: "t2", Status: model.TablePending},
				},
			}); err != nil {
				t.Fatal(err)
			}

			src := &trackingSource{}
			svc := NewService(nil, src, "origin-1", nil)
			svc.Verify = model.VerifyConfig{FullVerify: true, Concurrency: 2}
			if tc.statErr != nil {
				svc.VerifyIO = &countingVerifyIO{
					statErrFor: func(string) error { return tc.statErr },
				}
			}

			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			_, err = svc.Resume(ctx, dest, backupID)
			if err == nil {
				t.Fatal("expected verify error")
			}
			if errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "手动停止") {
				t.Fatalf("real verify error misclassified as cancel/manual stop: %v", err)
			}
			var ve *VerifyError
			if !errors.As(err, &ve) || ve.Code != tc.wantCode {
				t.Fatalf("expected VerifyError(%s), got %v", tc.wantCode, err)
			}
			reloaded, err := store.LoadManifest(backupID)
			if err != nil {
				t.Fatal(err)
			}
			if reloaded.Status != model.BackupFailed {
				t.Fatalf("real verify error must keep status failed, got %s", reloaded.Status)
			}
			if strings.Contains(reloaded.Error, "手动停止") {
				t.Fatalf("real verify error must not write manual-stop wording: %q", reloaded.Error)
			}
			if len(src.exports) != 0 {
				t.Fatalf("real verify error must not start exports, got %v", src.exports)
			}
		})
	}
}

func TestVerifyIncompleteSplitTableSummaryReportsPassedAndFailedCounts(t *testing.T) {
	dest := t.TempDir()
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "backup-partial-summary"
	d1Bytes, d1Digest := writeVerifyFixtureFile(t, store, backupID, "tables/events/2026-01-01.jsonl", []byte(`{"id":101,"created":"2026-01-01"}`+"\n"))
	d2Bytes, d2Digest := writeVerifyFixtureFile(t, store, backupID, "tables/events/2026-01-02.jsonl", []byte(`{"id":202,"created":"2026-01-02"}`+"\n"))
	writeVerifyFixtureFile(t, store, backupID, "tables/events/2026-01-02.jsonl", []byte(`{"id":999,"created":"2026-01-02"}`+"\n"))

	f1, t1 := dayWindow(2026, 1, 1)
	f2, t2 := dayWindow(2026, 1, 2)
	f3, t3 := dayWindow(2026, 1, 3)
	if err := store.SaveManifest(model.BackupManifest{
		Version: 1, ID: backupID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: "default", Source: "fake", Origin: "origin-1", Destination: dest,
		DateRange: &model.DateRange{Column: "created", From: f1, To: t3},
		Split:     &model.SplitConfig{Enabled: true, Concurrency: 2},
		Status:    model.BackupFailed,
		Tables: []model.TableManifest{
			{
				Name: "events", Status: model.TableInProgress, Layout: model.DayLayout,
				CreateSQL: "CREATE TABLE default.events (id UInt64)", DataFile: "tables/events",
				Slices: []model.SliceManifest{
					{Index: 0, Day: "2026-01-01", From: f1, To: t1, Status: model.TableCompleted, Rows: 1, Bytes: d1Bytes, Digest: d1Digest, Days: []model.DateFile{{Date: "2026-01-01", File: "tables/events/2026-01-01.jsonl", Rows: 1, Bytes: d1Bytes, Digest: d1Digest}}},
					{Index: 1, Day: "2026-01-02", From: f2, To: t2, Status: model.TableCompleted, Rows: 1, Bytes: d2Bytes, Digest: d2Digest, Days: []model.DateFile{{Date: "2026-01-02", File: "tables/events/2026-01-02.jsonl", Rows: 1, Bytes: d2Bytes, Digest: d2Digest}}},
					{Index: 2, Day: "2026-01-03", From: f3, To: t3, Status: model.TablePending},
				},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	var doneSummary string
	svc := NewService(nil, &trackingSource{}, "origin-1", func(p Progress) {
		if p.Verify != nil && !p.Verify.Active && p.Verify.CompletedSummary != "" {
			doneSummary = p.Verify.CompletedSummary
		}
	})
	svc.Verify = model.VerifyConfig{FullVerify: true, Concurrency: 2}
	if _, err := svc.Resume(context.Background(), dest, backupID); err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if strings.Contains(doneSummary, "全部 2 个文件通过") {
		t.Fatalf("summary must not claim all files passed when partialFailed > 0: %q", doneSummary)
	}
	if !strings.Contains(doneSummary, "1 个文件通过") || !strings.Contains(doneSummary, "1 个异常分片") {
		t.Fatalf("summary must report passed and pending re-export counts separately, got %q", doneSummary)
	}
}
