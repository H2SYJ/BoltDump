package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

// sliceFallback gives test sources the default SliceBounds answer: no
// usable sorting key, so the planner exercises date-window slicing. Tests
// for sort-key slicing embed it too but override the method.
type sliceFallback struct{}

func (sliceFallback) SliceBounds(context.Context, string, string, *clickhouse.DateRange, int) (*clickhouse.SortKey, error) {
	return nil, nil
}

// DateColumn gives every test source a UTC DateTime date column, so day
// routing and the residual date window agree with the UTC fixtures.
func (sliceFallback) DateColumn(context.Context, string, string, string) (*clickhouse.DateColumn, error) {
	return &clickhouse.DateColumn{Base: "DateTime", Zone: time.UTC}, nil
}

// withDay injects the date column into one JSONEachRow line, carrying the
// export window's first day, so day routing files the row under the day the
// slice covers.
func withDay(line string, r *clickhouse.DateRange) string {
	day := "2026-01-01"
	if r != nil && !r.From.IsZero() {
		day = r.From.UTC().Format("2006-01-02")
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "}") + ",\"created\":\"" + day + "\"}\n"
}

type fakeSource struct {
	sliceFallback
	interrupted bool
}

func (f *fakeSource) Name() string { return "fake" }
func (f *fakeSource) ListTables(context.Context, string) ([]string, error) {
	return []string{"events", "users"}, nil
}
func (f *fakeSource) CreateStatement(context.Context, string, string) (string, error) {
	return "CREATE TABLE default.events (id UInt64)", nil
}
func (f *fakeSource) ExportTable(ctx context.Context, _, _ string, _ *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	if f.interrupted {
		return 0, 0, context.Canceled
	}
	data := withDay("{\"id\":1}\n", nil)
	if _, err := io.Copy(dst, strings.NewReader(data)); err != nil {
		return 0, 0, err
	}
	return 1, int64(len(data)), nil
}
func (f *fakeSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (f *fakeSource) Execute(context.Context, string) error                              { return nil }
func (f *fakeSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error { return nil }

func TestBackupCompletesOnlyAfterEachTableIsCommitted(t *testing.T) {
	source := &fakeSource{}
	service := NewService(nil, source, "test-origin", nil)
	manifest, err := service.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Status != model.BackupCompleted || !manifest.Restorable() {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}
	if manifest.Tables[0].Rows != 1 {
		t.Fatalf("expected one exported row, got %d", manifest.Tables[0].Rows)
	}
}

func TestInterruptedBackupCannotBeRestored(t *testing.T) {
	source := &fakeSource{interrupted: true}
	service := NewService(nil, source, "test-origin", nil)
	manifest, err := service.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: t.TempDir()})
	if err == nil {
		t.Fatal("expected interruption error")
	}
	if manifest.Status != model.BackupInterrupted || manifest.Restorable() {
		t.Fatalf("interrupted backup was restorable: %+v", manifest)
	}
}

type exportCall struct {
	Database, Table string
	Range           *clickhouse.DateRange
}

// recordingSource exports one fixed row per call and records every date
// range it was asked for, so tests can assert exact slice windows.
type recordingSource struct {
	sliceFallback
	mu       sync.Mutex
	calls    []exportCall
	failNext error
}

func (f *recordingSource) Name() string { return "fake" }
func (f *recordingSource) ListTables(context.Context, string) ([]string, error) {
	return []string{"events"}, nil
}
func (f *recordingSource) CreateStatement(context.Context, string, string) (string, error) {
	return "CREATE TABLE default.events (id UInt64)", nil
}
func (f *recordingSource) ExportTable(_ context.Context, database, table string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	f.mu.Lock()
	f.calls = append(f.calls, exportCall{Database: database, Table: table, Range: r})
	fail := f.failNext
	f.failNext = nil
	f.mu.Unlock()
	if fail != nil {
		return 0, 0, fail
	}
	data := withDay("{\"id\":1}\n", r)
	if _, err := io.Copy(dst, strings.NewReader(data)); err != nil {
		return 0, 0, err
	}
	return 1, int64(len(data)), nil
}
func (f *recordingSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (f *recordingSource) Execute(context.Context, string) error { return nil }
func (f *recordingSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error {
	return nil
}

// spSource exports one row per call stamped with the local day its export
// window opens on — how ClickHouse rows actually carry a local DateTime —
// and answers a Sao Paulo date column so day bounds and routing run in
// that zone.
type spSource struct {
	recordingSource
	sp *time.Location
}

func (f *spSource) DateColumn(context.Context, string, string, string) (*clickhouse.DateColumn, error) {
	return &clickhouse.DateColumn{Base: "DateTime", Zone: f.sp}, nil
}

func (f *spSource) ExportTable(_ context.Context, database, table string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	f.mu.Lock()
	f.calls = append(f.calls, exportCall{Database: database, Table: table, Range: r})
	f.mu.Unlock()
	day := r.From.In(f.sp).Format("2006-01-02")
	line := "{\"id\":1,\"created\":\"" + day + "\"}\n"
	if _, err := io.Copy(dst, strings.NewReader(line)); err != nil {
		return 0, 0, err
	}
	return 1, int64(len(line)), nil
}

func utcTime(y int, m time.Month, d int) time.Time {
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

func dayRange() *model.DateRange {
	return &model.DateRange{Column: "created", From: utcTime(2026, 1, 1), To: utcTime(2026, 1, 4)}
}

// A three-day range with default settings exports three half-open daily
// slices whose union covers the range without overlap, then concatenates
// them into the final table file (slices cleaned up afterwards).
func TestSplitBackupExportsDailySlices(t *testing.T) {
	source := &recordingSource{}
	service := NewService(nil, source, "test-origin", nil)
	dest := t.TempDir()
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Status != model.BackupCompleted || !manifest.Restorable() {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}
	if manifest.Split == nil || !manifest.Split.Enabled {
		t.Fatalf("splitting must default to on for date-range backups: %+v", manifest.Split)
	}
	table := manifest.Tables[0]
	if len(table.Slices) != 3 {
		t.Fatalf("expected 3 daily slices, got %d", len(table.Slices))
	}
	if table.Rows != 3 {
		t.Fatalf("expected 3 aggregated rows, got %d", table.Rows)
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if len(source.calls) != 3 {
		t.Fatalf("expected 3 export calls, got %d", len(source.calls))
	}
	// Collect and sort windows: order-independent because exports are concurrent.
	type window struct{ from, to time.Time }
	seen := map[window]bool{}
	for _, call := range source.calls {
		if call.Range == nil {
			t.Fatal("slice export must carry a date range")
		}
		seen[window{call.Range.From, call.Range.To}] = true
	}
	expect := []window{
		{utcTime(2026, 1, 1), utcTime(2026, 1, 2)},
		{utcTime(2026, 1, 2), utcTime(2026, 1, 3)},
		{utcTime(2026, 1, 3), utcTime(2026, 1, 4)},
	}
	for _, w := range expect {
		if !seen[w] {
			t.Fatalf("missing slice window [%s, %s); calls: %+v", w.from, w.to, source.calls)
		}
	}
	// The per-day files ARE the product: one file per (day, slice), no
	// assembled single file, and the manifest records each file with its
	// own digest.
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(store.TablePath(manifest.ID, "events")); !os.IsNotExist(err) {
		t.Fatalf("days layout must not produce a single table file: %v", err)
	}
	if len(table.DateFiles) != 3 {
		t.Fatalf("expected 3 day files, got %+v", table.DateFiles)
	}
	var total int64
	for i, day := range []string{"2026-01-01", "2026-01-02", "2026-01-03"} {
		entry := table.DateFiles[i]
		if entry.Date != day {
			t.Fatalf("day file %d must be %s, got %+v", i, day, entry)
		}
		data, readErr := os.ReadFile(store.DaySlicePath(manifest.ID, "events", day, i))
		if readErr != nil {
			t.Fatalf("day file for %s missing: %v", day, readErr)
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != entry.Digest {
			t.Fatalf("day file %s must pass its recorded checksum", entry.File)
		}
		if strings.Count(string(data), "\"created\":\""+day+"\"") != 1 {
			t.Fatalf("day file %s must hold exactly its own row, got %q", entry.File, data)
		}
		total += entry.Rows
	}
	if total != 3 {
		t.Fatalf("day files must account for all 3 rows, got %d", total)
	}
	for i := range table.Slices {
		if _, err := os.Stat(store.SlicePath(manifest.ID, "events", i)); !os.IsNotExist(err) {
			t.Fatalf("slice %d must not leave a legacy slice file", i)
		}
	}
}

// Sao Paulo skipped its local midnight at 2018-11-04 (clocks jumped
// 23:59:59 -> 01:00:00). The planner must still advance strictly, opening
// that day's window at its first surviving local instant (01:00 = 03:00
// UTC) so a row stamped late on 2018-11-03 cannot slide into it, and every
// window must join seamlessly. Three slices must produce three day files
// whose per-day row counts add up to the table total.
func TestSplitBackupAcrossSkippedMidnightDay(t *testing.T) {
	sp, err := time.LoadLocation("America/Sao_Paulo")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	source := &spSource{sp: sp}
	service := NewService(nil, source, "test-origin", nil)
	dest := t.TempDir()
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest,
		DateRange: &model.DateRange{Column: "created", From: utcTime(2018, 11, 4), To: utcTime(2018, 11, 7)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Status != model.BackupCompleted || !manifest.Restorable() {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}
	table := manifest.Tables[0]
	if len(table.Slices) != 3 {
		t.Fatalf("expected 3 slices across the skipped midnight, got %d", len(table.Slices))
	}
	if !table.Slices[0].From.Equal(time.Date(2018, 11, 4, 1, 0, 0, 0, sp)) {
		t.Fatalf("first slice must open at the first valid instant of the skipped-midnight day, got %v", table.Slices[0].From)
	}
	for i := 1; i < len(table.Slices); i++ {
		if !table.Slices[i-1].To.Equal(table.Slices[i].From) {
			t.Fatalf("slices must be seamless: %+v", table.Slices)
		}
	}
	for _, sl := range table.Slices {
		if !sl.To.After(sl.From) {
			t.Fatalf("empty or inverted slice: %+v", sl)
		}
	}
	// The recorded export windows must match the same bounds (concurrent
	// exports scramble call order, so compare as a set).
	type window struct{ from, to time.Time }
	seen := map[window]bool{}
	source.mu.Lock()
	for _, call := range source.calls {
		seen[window{call.Range.From, call.Range.To}] = true
	}
	source.mu.Unlock()
	for _, sl := range table.Slices {
		if !seen[window{sl.From, sl.To}] {
			t.Fatalf("export never ran for slice window [%v, %v); calls: %+v", sl.From, sl.To, source.calls)
		}
	}
	// One local-day file per slice, one row each, all three rows accounted
	// for — the row counts match the same-day/day-before/day-after data.
	if len(table.DateFiles) != 3 || table.Rows != 3 {
		t.Fatalf("expected 3 day files and 3 rows, got %+v rows=%d", table.DateFiles, table.Rows)
	}
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for i, day := range []string{"2018-11-04", "2018-11-05", "2018-11-06"} {
		entry := table.DateFiles[i]
		if entry.Date != day || entry.Rows != 1 {
			t.Fatalf("day file %d must hold one %s row, got %+v", i, day, entry)
		}
		data, readErr := os.ReadFile(store.DaySlicePath(manifest.ID, "events", day, i))
		if readErr != nil {
			t.Fatalf("day file for %s missing: %v", day, readErr)
		}
		if strings.Count(string(data), "\"created\":\""+day+"\"") != 1 {
			t.Fatalf("day file %s must hold exactly its own row, got %q", entry.File, data)
		}
		total += entry.Rows
	}
	if total != table.Rows {
		t.Fatalf("day-file row counts must add up to the table rows: %d != %d", total, table.Rows)
	}
}

// Resume after a mid-backup failure re-exports only the slices still pending;
// verified completed slices are never re-read from the source.
func TestSplitResumeSkipsCompletedSlices(t *testing.T) {
	// Deterministic failure injection: serial slice exports make call index
	// unambiguous, so the second export fails and the first one commits.
	source := &flakyCountSource{data: "{\"id\":1}\n", failCall: 2}
	service := NewService(nil, source, "test-origin", nil)
	dest := t.TempDir()
	req := model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, SliceHours: 24, Concurrency: 1},
	}
	first, err := service.Start(context.Background(), req)
	if err == nil {
		t.Fatal("expected failure")
	}
	source.mu.Lock()
	callsBefore := len(source.calls)
	source.mu.Unlock()
	if callsBefore != 2 {
		t.Fatalf("expected exactly 2 export attempts before the failure, got %d", callsBefore)
	}
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	failed, err := store.LoadManifest(first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if failed.Tables[0].Slices[0].Status != model.TableCompleted {
		t.Fatalf("slice 0 must have committed before the failure: %+v", failed.Tables[0].Slices)
	}
	completedSlices := 1
	// Resume: only the remaining slices are exported.
	resumed, err := service.Resume(context.Background(), dest, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.BackupCompleted || !resumed.Restorable() {
		t.Fatalf("resume did not complete: %+v", resumed)
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if got := len(source.calls) - callsBefore; got != 3-completedSlices {
		t.Fatalf("resume re-exported wrong slices: %d new calls, %d completed before", got, completedSlices)
	}
}

// Non-midnight-aligned ranges must be rejected outright, not silently
// truncated: exporting them with truncated literals would drop rows inside
// the range and export rows outside it.
func TestNonMidnightRangeIsRejected(t *testing.T) {
	source := &recordingSource{}
	service := NewService(nil, source, "test-origin", nil)
	offsets := [][2]time.Duration{
		{6 * time.Hour, 0}, // from not midnight-aligned
		{0, 6 * time.Hour}, // to not midnight-aligned
		{time.Minute, time.Minute},
	}
	for i, off := range offsets {
		rng := &model.DateRange{Column: "created", From: utcTime(2026, 1, 1).Add(off[0]), To: utcTime(2026, 1, 4).Add(off[1])}
		_, err := service.Start(context.Background(), model.BackupRequest{
			Database: "default", Tables: []string{"events"}, Destination: t.TempDir(), DateRange: rng,
		})
		if err == nil {
			t.Fatalf("case %d: non-midnight range must be rejected", i)
		}
		if !strings.Contains(err.Error(), "零点") {
			t.Fatalf("case %d: rejection must explain the midnight alignment rule, got %q", i, err)
		}
	}
	// Nothing may be exported for a rejected range.
	source.mu.Lock()
	defer source.mu.Unlock()
	if len(source.calls) != 0 {
		t.Fatalf("rejected ranges must never export, got %d calls", len(source.calls))
	}
}

// Sub-day granularity slices must carry their time-of-day into the export
// windows, so each slice exports its own rows instead of collapsing into
// empty same-day ranges (the date-literal truncation defect).
func TestSubDaySlicesCarryTimeOfDay(t *testing.T) {
	source := &recordingSource{}
	service := NewService(nil, source, "test-origin", nil)
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: t.TempDir(),
		DateRange: &model.DateRange{Column: "created", From: utcTime(2026, 1, 1), To: utcTime(2026, 1, 2)},
		Split:     &model.SplitConfig{Enabled: true, SliceHours: 6, Concurrency: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	table := manifest.Tables[0]
	if len(table.Slices) != 4 {
		t.Fatalf("expected 4 six-hour slices, got %d", len(table.Slices))
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if len(source.calls) != 4 {
		t.Fatalf("expected 4 export calls, got %d", len(source.calls))
	}
	type window struct{ from, to time.Time }
	seen := map[window]bool{}
	for _, call := range source.calls {
		if call.Range == nil {
			t.Fatal("slice export must carry a date range")
		}
		w := window{call.Range.From, call.Range.To}
		if seen[w] {
			t.Fatalf("duplicate slice window: %+v", w)
		}
		seen[w] = true
		if !w.to.After(w.from) {
			t.Fatalf("empty or inverted slice window (same-day truncation regression): %+v", w)
		}
	}
	for h := 0; h < 24; h += 6 {
		want := window{utcTime(2026, 1, 1).Add(time.Duration(h) * time.Hour), utcTime(2026, 1, 1).Add(time.Duration(h+6) * time.Hour)}
		if !seen[want] {
			t.Fatalf("missing slice window %v; calls: %+v", want, source.calls)
		}
	}
}

// Explicitly disabled splitting falls back to one whole-range export.
func TestSplitDisabledUsesWholeRangeExport(t *testing.T) {
	source := &recordingSource{}
	service := NewService(nil, source, "test-origin", nil)
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: t.TempDir(), DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: false, SliceHours: 24, Concurrency: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if len(source.calls) != 1 {
		t.Fatalf("expected exactly one export call, got %d", len(source.calls))
	}
	call := source.calls[0]
	if !call.Range.From.Equal(utcTime(2026, 1, 1)) || !call.Range.To.Equal(utcTime(2026, 1, 4)) {
		t.Fatalf("whole-range export used wrong window: %+v", call.Range)
	}
	if len(manifest.Tables[0].Slices) != 0 {
		t.Fatalf("no slices expected with splitting disabled: %+v", manifest.Tables[0].Slices)
	}
}

// flakyCountSource exports one fixed row per call, except exactly the
// failCall-th export (1-based) which fails — deterministic failure injection
// for serial (concurrency 1) slice runs.
type flakyCountSource struct {
	sliceFallback
	mu       sync.Mutex
	data     string
	calls    []exportCall
	failCall int
}

func (f *flakyCountSource) Name() string { return "fake" }
func (f *flakyCountSource) ListTables(context.Context, string) ([]string, error) {
	return []string{"events"}, nil
}
func (f *flakyCountSource) CreateStatement(context.Context, string, string) (string, error) {
	return "CREATE TABLE default.events (id UInt64)", nil
}
func (f *flakyCountSource) ExportTable(_ context.Context, database, table string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	f.mu.Lock()
	f.calls = append(f.calls, exportCall{Database: database, Table: table, Range: r})
	fail := len(f.calls) == f.failCall
	f.mu.Unlock()
	if fail {
		return 0, 0, errors.New("boom")
	}
	n, err := io.WriteString(dst, withDay(f.data, r))
	return int64(1), int64(n), err
}
func (f *flakyCountSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (f *flakyCountSource) Execute(context.Context, string) error { return nil }
func (f *flakyCountSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error {
	return nil
}

// A user-initiated stop (cancel cause model.ErrManuallyStopped) must land as
// interrupted with the manual-stop wording, the partial file removed, and a
// resume must re-export only the unfinished tables.
func TestManualStopIsMarkedAndResumable(t *testing.T) {
	source := &fakeSource{}
	service := NewService(nil, source, "test-origin", nil)
	destination := t.TempDir()
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(model.ErrManuallyStopped)
	manifest, err := service.Start(ctx, model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: destination})
	if err == nil {
		t.Fatal("expected stop error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("wrapped error must stay cancelable: %v", err)
	}
	if manifest.Status != model.BackupInterrupted {
		t.Fatalf("expected interrupted, got %+v", manifest)
	}
	if !strings.Contains(manifest.Error, "手动停止") || strings.Contains(manifest.Error, "任务中断") {
		t.Fatalf("manual-stop wording missing: %q", manifest.Error)
	}
	store, err := storage.NewStore(destination)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(store.TablePartPath(manifest.ID, "events")); !os.IsNotExist(err) {
		t.Fatalf("partial file must be gone: %v", err)
	}
	// Resume: the only table was never exported, so it is re-exported now and
	// the version completes.
	resumed, err := service.Resume(context.Background(), destination, manifest.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.BackupCompleted {
		t.Fatalf("resume must complete: %+v", resumed)
	}
}

// The same cancel without the manual cause keeps the process-interrupt
// wording, so audit logs can tell the two apart.
func TestProcessInterruptWordingDiffers(t *testing.T) {
	source := &fakeSource{interrupted: true}
	service := NewService(nil, source, "test-origin", nil)
	manifest, err := service.Start(context.Background(), model.BackupRequest{Database: "default", Tables: []string{"events"}, Destination: t.TempDir()})
	if err == nil {
		t.Fatal("expected interruption error")
	}
	if strings.Contains(manifest.Error, "手动停止") || !strings.Contains(manifest.Error, "任务中断") {
		t.Fatalf("process-interrupt wording wrong: %q", manifest.Error)
	}
}

// After a manual stop following a completed table, resume verifies the
// completed file by checksum without re-exporting it.
func TestResumeAfterManualStopReexportsOnlyUnfinishedTables(t *testing.T) {
	source := &cancelAfterFirstSource{data: "{\"id\":1}\n"}
	service := NewService(nil, source, "test-origin", nil)
	destination := t.TempDir()
	ctx, cancel := context.WithCancelCause(context.Background())
	source.cancel = func() { cancel(model.ErrManuallyStopped) }
	manifest, err := service.Start(ctx, model.BackupRequest{Database: "default", Tables: []string{"events", "users"}, Destination: destination})
	if err == nil {
		t.Fatal("expected stop error")
	}
	if manifest.Status != model.BackupInterrupted {
		t.Fatalf("expected interrupted: %+v", manifest)
	}
	source.cancel = nil
	source.exports = nil
	resumed, err := service.Resume(context.Background(), destination, manifest.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.BackupCompleted {
		t.Fatalf("resume must complete: %+v", resumed)
	}
	if len(source.exports) != 1 || source.exports[0] != "users" {
		t.Fatalf("only the unfinished table may be re-exported, got %v", source.exports)
	}
}

type cancelAfterFirstSource struct {
	sliceFallback
	fakeSource
	data    string
	cancel  func()
	exports []string
}

func (f *cancelAfterFirstSource) ExportTable(ctx context.Context, _, table string, _ *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	f.exports = append(f.exports, table)
	if f.cancel != nil && len(f.exports) == 2 {
		f.cancel()
		return 0, 0, context.Canceled
	}
	n, err := io.WriteString(dst, f.data)
	return int64(1), int64(n), err
}

// A manual stop mid-way through a split backup must keep cancellation
// semantics at slice granularity: the committed slice is kept, the in-flight
// slice falls back to pending with its .part removed, the manifest carries
// the manual-stop wording, and a resume re-exports only the pending slices.
func TestManualStopDuringSplitKeepsCompletedSlices(t *testing.T) {
	source := &cancelAfterCountSource{data: "{\"id\":1}\n"}
	service := NewService(nil, source, "test-origin", nil)
	destination := t.TempDir()
	// Serial slice exports: slice 0 commits, the cancel lands on slice 1,
	// slice 2 is never attempted.
	source.cancelAfter = 1
	ctx, cancel := context.WithCancelCause(context.Background())
	source.cancel = func() { cancel(model.ErrManuallyStopped) }
	manifest, err := service.Start(ctx, model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: destination, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, SliceHours: 24, Concurrency: 1},
	})
	if err == nil {
		t.Fatal("expected stop error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("wrapped error must stay cancelable: %v", err)
	}
	if manifest.Status != model.BackupInterrupted || manifest.Restorable() {
		t.Fatalf("expected interrupted non-restorable manifest: %+v", manifest)
	}
	if !strings.Contains(manifest.Error, "手动停止") {
		t.Fatalf("manual-stop wording missing: %q", manifest.Error)
	}
	slices := manifest.Tables[0].Slices
	if len(slices) != 3 {
		t.Fatalf("expected 3 daily slices, got %d", len(slices))
	}
	if slices[0].Status != model.TableCompleted {
		t.Fatalf("slice 0 must stay completed, got %s", slices[0].Status)
	}
	for _, idx := range []int{1, 2} {
		if slices[idx].Status != model.TablePending {
			t.Fatalf("slice %d must fall back to pending, got %s", idx, slices[idx].Status)
		}
	}
	source.mu.Lock()
	if len(source.calls) != 2 {
		t.Fatalf("slice 2 must not be exported after the stop, got %d calls", len(source.calls))
	}
	source.mu.Unlock()
	store, err := storage.NewStore(destination)
	if err != nil {
		t.Fatal(err)
	}
	// Slice 0's committed day file survives; the interrupted slice's .part
	// day file is gone.
	if _, err := os.Stat(store.DaySlicePath(manifest.ID, "events", "2026-01-01", 0)); err != nil {
		t.Fatalf("completed slice 0 day file missing: %v", err)
	}
	if _, err := os.Stat(store.DaySlicePartPath(manifest.ID, "events", "2026-01-02", 1)); !os.IsNotExist(err) {
		t.Fatalf("interrupted slice .part must be removed: %v", err)
	}
	// Resume: only the two pending slices are re-exported.
	source.cancel = nil
	source.mu.Lock()
	source.calls = nil
	source.mu.Unlock()
	resumed, err := service.Resume(context.Background(), destination, manifest.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.BackupCompleted || !resumed.Restorable() {
		t.Fatalf("resume must complete: %+v", resumed)
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if len(source.calls) != 2 {
		t.Fatalf("resume must re-export only the 2 pending slices, got %d calls", len(source.calls))
	}
	for _, call := range source.calls {
		if call.Range.From.Equal(utcTime(2026, 1, 1)) && call.Range.To.Equal(utcTime(2026, 1, 2)) {
			t.Fatalf("completed slice 0 window was re-exported: %+v", source.calls)
		}
	}
}

// cancelAfterCountSource exports one fixed row per call until a configured
// count, then invokes a cancel hook and reports the context as canceled —
// modeling the ClickHouse query dropping out when its context is canceled.
type cancelAfterCountSource struct {
	sliceFallback
	mu          sync.Mutex
	data        string
	calls       []exportCall
	cancelAfter int
	cancel      func()
}

func (f *cancelAfterCountSource) Name() string { return "fake" }
func (f *cancelAfterCountSource) ListTables(context.Context, string) ([]string, error) {
	return []string{"events"}, nil
}
func (f *cancelAfterCountSource) CreateStatement(context.Context, string, string) (string, error) {
	return "CREATE TABLE default.events (id UInt64)", nil
}
func (f *cancelAfterCountSource) ExportTable(ctx context.Context, database, table string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	f.mu.Lock()
	f.calls = append(f.calls, exportCall{Database: database, Table: table, Range: r})
	count := len(f.calls)
	f.mu.Unlock()
	if f.cancel != nil && count > f.cancelAfter {
		f.cancel()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	n, err := io.WriteString(dst, withDay(f.data, r))
	return int64(1), int64(n), err
}
func (f *cancelAfterCountSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (f *cancelAfterCountSource) Execute(context.Context, string) error { return nil }
func (f *cancelAfterCountSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error {
	return nil
}

// A stop that lands while the table is being assembled must interrupt the
// task before the commit, discarding the partial table file and keeping the
// per-slice files that resume will re-assemble from.
func TestStopDuringAssemblyKeepsSlicesAndSkipsCommit(t *testing.T) {
	store, err := storage.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	manifest := model.BackupManifest{ID: "bk-assembly", Database: "default", Status: model.BackupRunning}
	manifest.Tables = []model.TableManifest{{Name: "events", Status: model.TableInProgress}}
	table := &manifest.Tables[0]
	table.Slices = []model.SliceManifest{
		{Index: 0, From: utcTime(2026, 1, 1), To: utcTime(2026, 1, 2), Status: model.TableCompleted, Rows: 1, Bytes: 6},
		{Index: 1, From: utcTime(2026, 1, 2), To: utcTime(2026, 1, 3), Status: model.TableCompleted, Rows: 1, Bytes: 6},
	}
	if err := store.CreateBackup(manifest.ID); err != nil {
		t.Fatal(err)
	}
	for _, slice := range table.Slices {
		if err := os.WriteFile(store.SlicePath(manifest.ID, "events", slice.Index), []byte("{}\n{}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(model.ErrManuallyStopped)
	service := NewService(nil, &fakeSource{}, "test-origin", nil)
	if err := service.assembleTable(ctx, store, &manifest, table); !errors.Is(err, context.Canceled) {
		t.Fatalf("assembly must report cancellation, got %v", err)
	}
	if _, err := os.Stat(store.TablePartPath(manifest.ID, "events")); !os.IsNotExist(err) {
		t.Fatalf("partial table must be removed on cancellation: %v", err)
	}
	if _, err := os.Stat(store.TablePath(manifest.ID, "events")); !os.IsNotExist(err) {
		t.Fatalf("table must not be committed on cancellation: %v", err)
	}
	for _, slice := range table.Slices {
		if _, err := os.Stat(store.SlicePath(manifest.ID, "events", slice.Index)); err != nil {
			t.Fatalf("completed slice %d must survive: %v", slice.Index, err)
		}
	}
	if table.Status == model.TableCompleted {
		t.Fatalf("table must not be marked completed: %+v", table)
	}
}

// A failure persisting the completed-table state must roll forward: the
// committed table file and its slices are all kept, so a retry re-assembles
// from the same slices instead of finding a manifest that points at files
// already deleted.
func TestAssemblyPersistFailureKeepsSlicesForRetry(t *testing.T) {
	store, err := storage.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	manifest := model.BackupManifest{ID: "bk-persist", Database: "default", Status: model.BackupRunning}
	manifest.Tables = []model.TableManifest{{Name: "events", Status: model.TableInProgress}}
	table := &manifest.Tables[0]
	table.Slices = []model.SliceManifest{
		{Index: 0, From: utcTime(2026, 1, 1), To: utcTime(2026, 1, 2), Status: model.TableCompleted, Rows: 1, Bytes: 3},
		{Index: 1, From: utcTime(2026, 1, 2), To: utcTime(2026, 1, 3), Status: model.TableCompleted, Rows: 1, Bytes: 3},
	}
	if err := store.CreateBackup(manifest.ID); err != nil {
		t.Fatal(err)
	}
	for _, slice := range table.Slices {
		if err := os.WriteFile(store.SlicePath(manifest.ID, "events", slice.Index), []byte("{}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// A directory where the manifest file belongs makes the atomic rename fail.
	if err := os.Mkdir(store.ManifestPath(manifest.ID), 0o755); err != nil {
		t.Fatal(err)
	}
	service := NewService(nil, &fakeSource{}, "test-origin", nil)
	if err := service.assembleTable(context.Background(), store, &manifest, table); err == nil {
		t.Fatal("expected the manifest persist failure to surface")
	}
	for _, slice := range table.Slices {
		if _, err := os.Stat(store.SlicePath(manifest.ID, "events", slice.Index)); err != nil {
			t.Fatalf("slice %d must be kept until the completion is persisted: %v", slice.Index, err)
		}
	}
	if _, err := os.Stat(store.TablePath(manifest.ID, "events")); err != nil {
		t.Fatalf("committed table file must be kept: %v", err)
	}
	// Retry after the storage fault clears: assembly succeeds and the slices
	// are cleaned up only now.
	if err := os.RemoveAll(store.ManifestPath(manifest.ID)); err != nil {
		t.Fatal(err)
	}
	if err := service.assembleTable(context.Background(), store, &manifest, table); err != nil {
		t.Fatalf("retry must succeed: %v", err)
	}
	if table.Status != model.TableCompleted {
		t.Fatalf("retry must mark the table completed: %+v", table)
	}
	for _, slice := range table.Slices {
		if _, err := os.Stat(store.SlicePath(manifest.ID, "events", slice.Index)); !os.IsNotExist(err) {
			t.Fatalf("slice %d must be cleaned up after the persisted commit: %v", slice.Index, err)
		}
	}
}

// A slice whose file is committed but whose completion state cannot be
// persisted must fall back to pending: resume re-exports it rather than
// trusting a slice the manifest does not record as done.
func TestSlicePersistFailureFallsBackToPending(t *testing.T) {
	destination := t.TempDir()
	source := &persistBreakSource{data: "{\"id\":1}\n", dest: destination}
	service := NewService(nil, source, "test-origin", nil)
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: destination, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, SliceHours: 24, Concurrency: 1},
	})
	if err == nil {
		t.Fatal("expected the manifest persist failure to surface")
	}
	if manifest.ID == "" {
		t.Fatal("manifest id must be assigned before persisting")
	}
	if !strings.Contains(err.Error(), "persist slice") {
		t.Fatalf("error should name the failed slice persist, got %v", err)
	}
	// The slice's day files were committed before the failed persist; they
	// are discarded when the slice is re-planned (re-export replaces them),
	// so the invariant that matters is that the manifest never claims the
	// slice is done.
	if manifest.Tables[0].Slices[0].Status == model.TableCompleted {
		t.Fatalf("slice must not be reported completed: %+v", manifest.Tables[0].Slices[0])
	}
	if manifest.Status == model.BackupCompleted {
		t.Fatalf("backup must not be reported completed: %+v", manifest)
	}
}

// persistBreakSource commits its first slice normally but first makes the
// manifest file unwritable (replaced by a directory), so the completion
// state of that slice cannot be persisted — fault injection for the
// slice-commit ordering.
type persistBreakSource struct {
	sliceFallback
	data string
	dest string
	once sync.Once
}

func (f *persistBreakSource) Name() string { return "fake" }
func (f *persistBreakSource) ListTables(context.Context, string) ([]string, error) {
	return []string{"events"}, nil
}
func (f *persistBreakSource) CreateStatement(context.Context, string, string) (string, error) {
	return "CREATE TABLE default.events (id UInt64)", nil
}
func (f *persistBreakSource) ExportTable(_ context.Context, _, _ string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	f.once.Do(func() {
		// The backup root holds exactly one manifest directory by now; swap
		// its manifest.json for a directory so the atomic rename fails.
		entries, err := os.ReadDir(filepath.Join(f.dest, "backups"))
		if err != nil || len(entries) != 1 {
			return
		}
		manifestPath := filepath.Join(f.dest, "backups", entries[0].Name(), "manifest.json")
		if err := os.Remove(manifestPath); err != nil {
			return
		}
		_ = os.Mkdir(manifestPath, 0o755)
	})
	n, err := io.WriteString(dst, withDay(f.data, r))
	return int64(1), int64(n), err
}
func (f *persistBreakSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (f *persistBreakSource) Execute(context.Context, string) error { return nil }
func (f *persistBreakSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error {
	return nil
}

// With concurrency above one, a manual stop landing while several slices
// are in flight must interrupt every in-flight export without committing
// any further slice, and resume must re-export exactly the pending windows.
func TestConcurrentStopInterruptsInFlightSlices(t *testing.T) {
	source := &blockingSliceSource{}
	service := NewService(nil, source, "test-origin", nil)
	destination := t.TempDir()
	ctx, cancel := context.WithCancelCause(context.Background())
	source.mu.Lock()
	source.cancel = func() { cancel(model.ErrManuallyStopped) }
	source.blocking = true
	source.mu.Unlock()
	manifest, err := service.Start(ctx, model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: destination, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, SliceHours: 24, Concurrency: 2},
	})
	if err == nil {
		t.Fatal("expected stop error")
	}
	if manifest.Status != model.BackupInterrupted {
		t.Fatalf("expected interrupted: %+v", manifest)
	}
	// Slice 0 committed before the concurrency window filled; nothing in
	// flight at stop time may have committed afterwards.
	completed := 0
	for _, slice := range manifest.Tables[0].Slices {
		if slice.Status == model.TableCompleted {
			completed++
		}
	}
	if completed != 1 {
		t.Fatalf("exactly the pre-stop slice may be completed, got %d of %+v", completed, manifest.Tables[0].Slices)
	}
	store, storeErr := storage.NewStore(destination)
	if storeErr != nil {
		t.Fatal(storeErr)
	}
	for idx := 1; idx < len(manifest.Tables[0].Slices); idx++ {
		if _, statErr := os.Stat(store.SlicePartPath(manifest.ID, "events", idx)); !os.IsNotExist(statErr) {
			t.Fatalf("in-flight slice %d .part must be removed: %v", idx, statErr)
		}
	}
	// Resume re-exports exactly the two pending windows.
	source.mu.Lock()
	source.blocking = false
	source.cancel = nil
	source.calls = nil
	source.mu.Unlock()
	resumed, err := service.Resume(context.Background(), destination, manifest.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.BackupCompleted {
		t.Fatalf("resume must complete: %+v", resumed)
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if len(source.calls) != 2 {
		t.Fatalf("resume must re-export only the 2 pending slices, got %d calls", len(source.calls))
	}
	seen := map[string]bool{}
	for _, call := range source.calls {
		key := call.Range.From.UTC().Format("01-02") + "/" + call.Range.To.UTC().Format("01-02")
		seen[key] = true
	}
	if seen["01-01/01-02"] {
		t.Fatalf("completed slice 0 must not be re-exported: %+v", source.calls)
	}
	if !seen["01-02/01-03"] || !seen["01-03/01-04"] {
		t.Fatalf("both pending windows must be re-exported: %+v", source.calls)
	}
}

// blockingSliceSource blocks exports until cancellation arrives, simulating
// slow queries in flight at stop time; the cancel hook fires once the
// concurrency window is full.
type blockingSliceSource struct {
	sliceFallback
	mu       sync.Mutex
	inflight int
	calls    []exportCall
	cancel   func()
	blocking bool
}

func (f *blockingSliceSource) Name() string { return "fake" }
func (f *blockingSliceSource) ListTables(context.Context, string) ([]string, error) {
	return []string{"events"}, nil
}
func (f *blockingSliceSource) CreateStatement(context.Context, string, string) (string, error) {
	return "CREATE TABLE default.events (id UInt64)", nil
}
func (f *blockingSliceSource) ExportTable(ctx context.Context, database, table string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	f.mu.Lock()
	f.calls = append(f.calls, exportCall{Database: database, Table: table, Range: r})
	f.inflight++
	inflight := f.inflight
	blocking := f.blocking
	cancel := f.cancel
	f.mu.Unlock()
	if blocking && inflight >= 2 && cancel != nil {
		f.mu.Lock()
		f.cancel = nil
		f.mu.Unlock()
		cancel()
	}
	if blocking && len(f.calls) > 1 {
		// A slow query: it completes only when its context is canceled. The
		// first call is exempt so one slice commits before the stop lands.
		select {
		case <-ctx.Done():
			f.mu.Lock()
			f.inflight--
			f.mu.Unlock()
			return 0, 0, ctx.Err()
		}
	}
	data := withDay("{\"id\":1}\n", r)
	f.mu.Lock()
	f.inflight--
	f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	n, err := io.WriteString(dst, data)
	return int64(1), int64(n), err
}
func (f *blockingSliceSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (f *blockingSliceSource) Execute(context.Context, string) error { return nil }
func (f *blockingSliceSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error {
	return nil
}

// The checksum contract is per-file integrity plus row-multiset equality
// across export shapes, not byte-identical files: there is no ORDER BY in
// the export, so split and unsplit modes may emit the same rows in
// different byte order. A static dataset whose whole-range order differs
// from its per-slice order must compare as equal multisets while both
// files pass their own checksum.
func TestSplitAndWholeExportShareRowMultiset(t *testing.T) {
	rows := []string{
		"{\"id\":1,\"day\":\"2026-01-01\",\"created\":\"2026-01-01\"}\n",
		"{\"id\":2,\"day\":\"2026-01-02\",\"created\":\"2026-01-02\"}\n",
		"{\"id\":3,\"day\":\"2026-01-03\",\"created\":\"2026-01-03\"}\n",
	}
	runShape := func(split *model.SplitConfig) (model.BackupManifest, *storage.Store) {
		source := &orderedSource{rows: rows}
		service := NewService(nil, source, "test-origin", nil)
		destination := t.TempDir()
		manifest, err := service.Start(context.Background(), model.BackupRequest{
			Database: "default", Tables: []string{"events"}, Destination: destination,
			DateRange: dayRange(), Split: split,
		})
		if err != nil {
			t.Fatal(err)
		}
		if manifest.Status != model.BackupCompleted {
			t.Fatalf("backup must complete: %+v", manifest)
		}
		store, storeErr := storage.NewStore(destination)
		if storeErr != nil {
			t.Fatal(storeErr)
		}
		// Per-file checksum verification: the digest in the manifest must
		// match the file on disk. A days-layout table has no single file —
		// readRows verifies each day file against its own digest instead.
		if len(manifest.Tables[0].DateFiles) == 0 {
			data, readErr := os.ReadFile(store.TablePath(manifest.ID, "events"))
			if readErr != nil {
				t.Fatal(readErr)
			}
			sum := sha256.Sum256(data)
			if hex.EncodeToString(sum[:]) != manifest.Tables[0].Digest {
				t.Fatal("file must pass its recorded checksum")
			}
		}
		return manifest, store
	}
	whole, wholeStore := runShape(&model.SplitConfig{Enabled: false})
	split, splitStore := runShape(&model.SplitConfig{Enabled: true, SliceHours: 24, Concurrency: 1})
	// The split (days) shape keeps its rows spread over one file per
	// (day, slice); read every committed day file back.
	readRows := func(store *storage.Store, manifest model.BackupManifest) []string {
		table := manifest.Tables[0]
		var out []string
		if len(table.DateFiles) > 0 {
			for _, entry := range table.DateFiles {
				data, err := store.OpenDataFile(manifest.ID, entry.File)
				if err != nil {
					t.Fatal(err)
				}
				buf, err := io.ReadAll(data)
				data.Close()
				if err != nil {
					t.Fatal(err)
				}
				sum := sha256.Sum256(buf)
				if hex.EncodeToString(sum[:]) != entry.Digest {
					t.Fatalf("day file %s must pass its recorded checksum", entry.File)
				}
				for _, line := range strings.Split(strings.TrimSpace(string(buf)), "\n") {
					out = append(out, strings.TrimSpace(line))
				}
			}
			return out
		}
		data, err := os.ReadFile(store.TablePath(manifest.ID, "events"))
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			out = append(out, strings.TrimSpace(line))
		}
		return out
	}
	wholeRows := readRows(wholeStore, whole)
	splitRows := readRows(splitStore, split)
	counts := map[string]int{}
	for _, row := range wholeRows {
		counts[row]++
	}
	for _, row := range splitRows {
		counts[row]--
	}
	for row, c := range counts {
		if c != 0 {
			t.Fatalf("row multiset mismatch for %q (imbalance %d): whole %v vs split %v", row, c, wholeRows, splitRows)
		}
	}
	if len(splitRows) != 3 {
		t.Fatalf("split export must carry the 3 day rows exactly once, got %v", splitRows)
	}
	// The fixture emits whole-range rows in reverse order, so the byte-level
	// digests of the two shapes genuinely differ — demonstrating why the
	// contract is multiset equality plus per-file integrity, never a
	// cross-shape byte comparison.
	if whole.Tables[0].Digest == split.Tables[0].Digest {
		t.Fatalf("fixture must produce differing byte order: %s == %s", whole.Tables[0].Digest, split.Tables[0].Digest)
	}
}

// orderedSource exports rows in forward order per slice but reverse order
// for a whole-range export, producing different byte layouts for the same
// logical rows.
type orderedSource struct {
	sliceFallback
	mu    sync.Mutex
	rows  []string
	calls []exportCall
}

func (f *orderedSource) Name() string { return "fake" }
func (f *orderedSource) ListTables(context.Context, string) ([]string, error) {
	return []string{"events"}, nil
}
func (f *orderedSource) CreateStatement(context.Context, string, string) (string, error) {
	return "CREATE TABLE default.events (id UInt64)", nil
}
func (f *orderedSource) ExportTable(_ context.Context, database, table string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	f.mu.Lock()
	f.calls = append(f.calls, exportCall{Database: database, Table: table, Range: r})
	f.mu.Unlock()
	var emit []string
	dayCount := int(r.To.Sub(r.From).Hours() / 24)
	if dayCount >= 3 {
		for i := len(f.rows) - 1; i >= 0; i-- {
			emit = append(emit, f.rows[i])
		}
	} else {
		day := r.From.UTC().Day()
		emit = append(emit, f.rows[day-1])
	}
	var total int64
	for _, row := range emit {
		n, err := io.WriteString(dst, row)
		if err != nil {
			return 0, 0, err
		}
		total += int64(n)
	}
	return int64(len(emit)), total, nil
}
func (f *orderedSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (f *orderedSource) Execute(context.Context, string) error { return nil }
func (f *orderedSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error {
	return nil
}

// Progress counting: with slicing enabled, a resume that verifies
// already-finished slices counts them in BOTH done and total, so the ratio
// never reads like the pre-fix skew (1/2 growing into 3/2 for a 3-slice
// table). Events must satisfy done <= total throughout and finish at 3/3.
func TestProgressCountsVerifiedSlicesInTotal(t *testing.T) {
	var mu sync.Mutex
	var events []Progress
	collect := func(p Progress) {
		mu.Lock()
		events = append(events, p)
		mu.Unlock()
	}
	source := &flakyCountSource{data: "{\"id\":1}\n", failCall: 2}
	service := NewService(nil, source, "test-origin", collect)
	destination := t.TempDir()
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: destination, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, SliceHours: 24, Concurrency: 1},
	})
	if err == nil {
		t.Fatal("expected the injected slice failure")
	}
	mu.Lock()
	events = nil
	mu.Unlock()
	// Slice 0 is already verified on disk; resume re-exports slices 1 and 2.
	resumed, err := service.Resume(context.Background(), destination, manifest.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.BackupCompleted {
		t.Fatalf("resume must complete: %+v", resumed)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) == 0 {
		t.Fatal("progress events expected")
	}
	for _, p := range events {
		if p.Total == 0 {
			continue
		}
		if p.Done > p.Total {
			t.Fatalf("done must never exceed total: event %+v", p)
		}
	}
	last := events[len(events)-1]
	if last.Done != 3 || last.Total != 3 {
		t.Fatalf("final progress must read 3/3, got %d/%d (events: %+v)", last.Done, last.Total, events)
	}
	// The very first slice-counted event must already include the verified
	// slice in total: 1/3, not the pre-fix 1/2.
	for _, p := range events {
		if p.Total == 0 || p.Done == 0 {
			continue
		}
		if p.Total != 3 {
			t.Fatalf("total must include verified slices from the start: event %+v (all: %+v)", p, events)
		}
		break
	}
}

// keySource overrides SliceBounds with real sort-key boundaries so the
// planner can exercise the sort-key slicing path.
type keySource struct {
	recordingSource
	sortKey *clickhouse.SortKey
	err     error
}

func (k *keySource) SliceBounds(context.Context, string, string, *clickhouse.DateRange, int) (*clickhouse.SortKey, error) {
	return k.sortKey, k.err
}

// When the source reports sort-key bounds, the planner slices each date
// window into key bands: every slice records its half-open key band and the
// export call carries it as a leading key predicate alongside the residual
// date window.
func TestSplitBackupPrefersSortKeySlices(t *testing.T) {
	source := &keySource{sortKey: &clickhouse.SortKey{
		Column: "id", Bounds: []string{"0", "1000", "2000", "3000"},
	}}
	service := NewService(nil, source, "test-origin", nil)
	dest := t.TempDir()
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Status != model.BackupCompleted {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}
	slices := manifest.Tables[0].Slices
	if len(slices) != 3 {
		t.Fatalf("expected 3 key-band slices, got %d", len(slices))
	}
	wantBands := [][2]string{{"0", "1000"}, {"1000", "2000"}, {"2000", "3000"}}
	for i, s := range slices {
		if s.KeyColumn != "id" || s.KeyFrom != wantBands[i][0] || s.KeyTo != wantBands[i][1] {
			t.Fatalf("slice %d missing key band: %+v", i, s)
		}
		if s.Status != model.TableCompleted {
			t.Fatalf("slice %d not completed: %+v", i, s)
		}
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	seen := map[string]bool{}
	for _, call := range source.calls {
		if call.Range == nil || call.Range.Key == nil {
			t.Fatalf("slice export must carry a key range: %+v", call.Range)
		}
		if call.Range.Key.Column != "id" {
			t.Fatalf("unexpected key column: %+v", call.Range.Key)
		}
		// Every key band must pair with the WHOLE date range as residual
		// filter, never with a single date window — pairing window i with
		// band i silently drops all rows in the off-diagonal cells when
		// key and date are uncorrelated.
		if !call.Range.From.Equal(utcTime(2026, 1, 1)) || !call.Range.To.Equal(utcTime(2026, 1, 4)) {
			t.Fatalf("key slice must keep the full date range, got [%s, %s)", call.Range.From, call.Range.To)
		}
		seen[call.Range.Key.From+"|"+call.Range.Key.To] = true
	}
	for _, band := range wantBands {
		if !seen[band[0]+"|"+band[1]] {
			t.Fatalf("missing export for band %v; calls: %+v", band, source.calls)
		}
	}
}

// matrixSource simulates a table whose sorting key is UNCORRELATED with
// the date column: rows exist in every (date day, key band) cell, not just
// on the diagonal. ExportTable applies the same predicates ClickHouse
// would — the date residual filter plus the half-open key band — so a
// diagonal window×band plan loses every off-diagonal row exactly like the
// real regression did, and the fixed full-range plan exports each row once.
type matrixSource struct {
	sliceFallback
	mu      sync.Mutex
	sortKey *clickhouse.SortKey
	emitted map[int]int // row id -> times exported across all slices
	rows    []matrixRow
}

type matrixRow struct {
	id      int
	key     int
	created time.Time
}

func (m *matrixSource) Name() string { return "matrix" }
func (m *matrixSource) ListTables(context.Context, string) ([]string, error) {
	return []string{"events"}, nil
}
func (m *matrixSource) CreateStatement(context.Context, string, string) (string, error) {
	return "CREATE TABLE default.events (id UInt64, key UInt64, created DateTime)", nil
}
func (m *matrixSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (m *matrixSource) Execute(context.Context, string) error { return nil }
func (m *matrixSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error {
	return nil
}
func (m *matrixSource) SliceBounds(context.Context, string, string, *clickhouse.DateRange, int) (*clickhouse.SortKey, error) {
	return m.sortKey, nil
}

func (m *matrixSource) ExportTable(_ context.Context, _, _ string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var rows, bytes int64
	for _, row := range m.rows {
		// Same predicates ClickHouse applies: residual date window plus
		// the key band (half-open, last band inclusive).
		if row.created.Before(r.From) || !row.created.Before(r.To) {
			continue
		}
		if r.Key != nil {
			lo, err := strconv.Atoi(r.Key.From)
			if err != nil {
				return 0, 0, err
			}
			hi, err := strconv.Atoi(r.Key.To)
			if err != nil {
				return 0, 0, err
			}
			inBand := row.key >= lo && (row.key < hi || (r.Key.EndInclusive && row.key <= hi))
			if !inBand {
				continue
			}
		}
		line := fmt.Sprintf("{\"id\":%d,\"created\":\"%s\"}\n", row.id, row.created.Format("2006-01-02"))
		if _, err := io.Copy(dst, strings.NewReader(line)); err != nil {
			return rows, bytes, err
		}
		m.emitted[row.id]++
		rows++
		bytes += int64(len(line))
	}
	return rows, bytes, nil
}

// With the sorting key uncorrelated to the date column, every row lives in
// an off-diagonal (window, band) cell except the diagonal ones. A plan
// that pairs windows[i] with Bounds[i] exports only the diagonal cells and
// silently drops the rest; the full-range plan must emit each row exactly
// once. This is the regression test for the P0 diagonal-pairing bug.
func TestSplitBackupKeyBandsCoverFullDateRange(t *testing.T) {
	// 3 days x 3 key bands, one row per cell: id = day*10+band*100+...
	// Spread keys across bands [0,300) so band index is NOT the day index.
	source := &matrixSource{
		sortKey: &clickhouse.SortKey{Column: "key", Bounds: []string{"0", "100", "200", "300"}},
		emitted: map[int]int{},
	}
	for day := 0; day < 3; day++ {
		for band := 0; band < 3; band++ {
			source.rows = append(source.rows, matrixRow{
				id:      day*3 + band + 1,
				key:     band*100 + day, // key band uncorrelated to the day
				created: utcTime(2026, 1, day+1),
			})
		}
	}
	service := NewService(nil, source, "test-origin", nil)
	dest := t.TempDir()
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, SliceHours: 24, Concurrency: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Status != model.BackupCompleted {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	for _, row := range source.rows {
		if source.emitted[row.id] != 1 {
			t.Fatalf("row %d (key %d, day %s) exported %d times, expected exactly once; emitted: %+v",
				row.id, row.key, row.created.Format("2006-01-02"), source.emitted[row.id], source.emitted)
		}
	}
	// The committed day files must hold all nine rows between them.
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	var merged strings.Builder
	for _, entry := range manifest.Tables[0].DateFiles {
		file, readErr := store.OpenDataFile(manifest.ID, entry.File)
		if readErr != nil {
			t.Fatal(readErr)
		}
		buf, readErr := io.ReadAll(file)
		file.Close()
		if readErr != nil {
			t.Fatal(readErr)
		}
		merged.Write(buf)
	}
	data := merged.String()
	for _, row := range source.rows {
		want := fmt.Sprintf("{\"id\":%d,", row.id)
		if !strings.Contains(data, want) {
			t.Fatalf("row %d missing from day files: %q", row.id, data)
		}
	}
	if manifest.Tables[0].Rows != int64(len(source.rows)) {
		t.Fatalf("expected %d rows, got %d", len(source.rows), manifest.Tables[0].Rows)
	}
}

// A source without a usable sort key (nil bounds) keeps the original
// day-window slicing — every slice spans a full day and carries no key band.
func TestSplitBackupFallsBackWithoutSortKey(t *testing.T) {
	source := &keySource{}
	service := NewService(nil, source, "test-origin", nil)
	dest := t.TempDir()
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range manifest.Tables[0].Slices {
		if s.KeyColumn != "" {
			t.Fatalf("date-window slices must not carry a key band: %+v", s)
		}
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	for _, call := range source.calls {
		if call.Range.Key != nil {
			t.Fatalf("fallback export must not send a key range: %+v", call.Range.Key)
		}
	}
}
