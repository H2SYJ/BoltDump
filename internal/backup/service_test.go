package backup

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

type fakeSource struct {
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
	data := "{\"id\":1}\n"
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
	data := "{\"id\":1}\n"
	if _, err := io.Copy(dst, strings.NewReader(data)); err != nil {
		return 0, 0, err
	}
	return 1, int64(len(data)), nil
}
func (f *recordingSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (f *recordingSource) Execute(context.Context, string) error                              { return nil }
func (f *recordingSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error { return nil }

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
	// The final table file exists and slice files are cleaned up.
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(store.TablePath(manifest.ID, "events")); err != nil {
		t.Fatalf("final table file missing: %v", err)
	}
	for i := range table.Slices {
		if _, err := os.Stat(store.SlicePath(manifest.ID, "events", i)); !os.IsNotExist(err) {
			t.Fatalf("slice %d file not cleaned up after assembly", i)
		}
	}
	// Concatenated content is all slices' rows.
	data, err := os.ReadFile(store.TablePath(manifest.ID, "events"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(data), "{\"id\":1}") != 3 {
		t.Fatalf("expected 3 concatenated rows, got %q", data)
	}
}

// Resume after a mid-backup failure re-exports only the slices still pending;
// verified completed slices are never re-read from the source.
func TestSplitResumeSkipsCompletedSlices(t *testing.T) {
	source := &recordingSource{}
	service := NewService(nil, source, "test-origin", nil)
	dest := t.TempDir()
	req := model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, SliceHours: 24, Concurrency: 1},
	}
	// Serial execution: the first slice commits, the second one fails.
	source.mu.Lock()
	source.failNext = nil
	source.mu.Unlock()
	callsBefore := 0
	// Run with a hook: fail the second export by preloading failNext after the first completes.
	// Simpler deterministic setup: complete slice 0 manually via a first run that
	// fails on call 2.
	source.failNext = errors.New("boom")
	first, err := service.Start(context.Background(), req)
	if err == nil {
		t.Fatal("expected failure")
	}
	source.mu.Lock()
	callsBefore = len(source.calls)
	source.mu.Unlock()
	if callsBefore < 1 {
		t.Fatalf("expected at least one export attempt, got %d", callsBefore)
	}
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	failed, err := store.LoadManifest(first.ID)
	if err != nil {
		t.Fatal(err)
	}
	completedSlices := 0
	for _, sl := range failed.Tables[0].Slices {
		if sl.Status == model.TableCompleted {
			completedSlices++
		}
	}
	if completedSlices == 0 {
		t.Fatalf("expected at least one committed slice before failure: %+v", failed.Tables[0].Slices)
	}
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
