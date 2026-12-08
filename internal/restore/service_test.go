package restore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

type conflictSource struct {
	dbErr    error
	existing map[string]bool
	executed int
}

func (f *conflictSource) CountRows(context.Context, string, string) (int64, error) { return 7, nil }

func (f *conflictSource) RequireAtomicDatabase(context.Context, string) error { return f.dbErr }

func (f *conflictSource) Name() string                                         { return "fake" }
func (f *conflictSource) ListTables(context.Context, string) ([]string, error) { return nil, nil }
func (f *conflictSource) CreateStatement(context.Context, string, string) (string, error) {
	return "", nil
}
func (f *conflictSource) ExportTable(context.Context, string, string, *clickhouse.DateRange, io.Writer) (int64, int64, error) {
	return 0, 0, nil
}
func (f *conflictSource) SliceBounds(context.Context, string, string, *clickhouse.DateRange, int) (*clickhouse.SortKey, error) {
	return nil, nil
}
func (f *conflictSource) DateColumn(context.Context, string, string, string) (*clickhouse.DateColumn, error) {
	return &clickhouse.DateColumn{Base: "DateTime", Zone: time.UTC}, nil
}
func (f *conflictSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return f.existing, nil
}
func (f *conflictSource) Execute(context.Context, string) error { f.executed++; return nil }
func (f *conflictSource) InsertJSONEachRow(context.Context, string, string, io.Reader) error {
	return nil
}

func testBackup(t *testing.T) (string, string) {
	root := t.TempDir()
	store, _ := storage.NewStore(root)
	id := "backup-conflict"
	_ = store.CreateBackup(id)
	data := []byte("{\"id\":1}\n")
	_ = os.WriteFile(store.TablePath(id, "events"), data, 0o600)
	digest := sha256.Sum256(data)
	manifest := model.BackupManifest{Version: 1, ID: id, CreatedAt: time.Now(), Database: "default", Destination: root, Status: model.BackupCompleted, Tables: []model.TableManifest{{Name: "events", CreateSQL: "CREATE TABLE default.events (id UInt64)", DataFile: "tables/events.jsonl", Digest: hex.EncodeToString(digest[:]), Status: model.TableCompleted}}}
	if err := store.SaveManifest(manifest); err != nil {
		t.Fatal(err)
	}
	return root, store.BackupDir(id)
}

func TestInvalidTargetStopsStartAndResume(t *testing.T) {
	root, path := testBackup(t)
	src := &conflictSource{dbErr: errors.New("invalid target")}
	svc := NewService(src, nil)
	ctx := context.Background()
	if _, err := svc.Start(ctx, model.RestoreRequest{BackupPath: path, TargetDB: "target"}); !errors.Is(err, src.dbErr) {
		t.Fatalf("start: %v", err)
	}
	store, err := storage.NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	task := model.RestoreTask{ID: "restore-test", Endpoint: src.Name(), BackupPath: path, TargetDB: "target", Status: model.RestorePaused, Tables: []model.RestoreTable{{Name: "events", Status: model.TablePending}}}
	if err := store.SaveRestoreTask(task); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Resume(ctx, path, task.ID); !errors.Is(err, src.dbErr) {
		t.Fatalf("resume: %v", err)
	}
	if src.executed != 0 {
		t.Fatal("unexpected target DDL")
	}
}

func TestConflictStopsByDefaultAndExplicitSkipCompletes(t *testing.T) {
	_, backupPath := testBackup(t)
	source := &conflictSource{existing: map[string]bool{"events": true}}
	service := NewService(source, nil)
	stopped, err := service.Start(context.Background(), model.RestoreRequest{BackupPath: backupPath, TargetDB: "target", Policy: model.ConflictStop})
	if err != nil {
		t.Fatal(err)
	}
	if stopped.Status != model.RestorePreflight || len(stopped.Conflicts) != 1 {
		t.Fatalf("expected preflight conflict: %+v", stopped)
	}
	if r := stopped.Tables[0]; r.TargetRows == nil || *r.TargetRows != 7 || r.BackupRows == nil || *r.BackupRows != 0 || source.executed != 0 {
		t.Fatalf("wrong preflight evidence: %+v", r)
	}
	before := source.executed
	skipped, err := service.Start(context.Background(), model.RestoreRequest{BackupPath: backupPath, TargetDB: "target", Policy: model.ConflictSkip})
	if err != nil {
		t.Fatal(err)
	}
	if skipped.Status != model.RestoreCompleted || len(skipped.Skipped) != 1 {
		t.Fatalf("expected skipped restore: %+v", skipped)
	}
	if source.executed != before {
		t.Fatal("skip must not write the conflicting table")
	}
}

// A user-initiated stop during an insert must pause the task with the
// manual-stop wording, and resuming must verify committed tables by UUID
// without rewriting them.
func TestManualStopPausesRestoreAndResumeCompletes(t *testing.T) {
	root, backupPath := testBackup(t)
	source := &pauseSource{existing: map[string]bool{}, uuids: map[string]string{"stage": "uuid-1", "events": "uuid-1"}}
	service := NewService(source, nil)
	ctx, cancel := context.WithCancelCause(context.Background())
	source.beforeInsert = func() { cancel(model.ErrManuallyStopped) }
	task, err := service.Start(ctx, model.RestoreRequest{BackupPath: backupPath, TargetDB: "target"})
	if err == nil {
		t.Fatal("expected stop error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("wrapped error must stay cancelable: %v", err)
	}
	if task.Status != model.RestorePaused {
		t.Fatalf("expected paused, got %+v", task)
	}
	if !strings.Contains(task.Error, "手动停止") || strings.Contains(task.Error, "任务中断") {
		t.Fatalf("manual-stop wording missing: %q", task.Error)
	}
	// Reload from disk: the paused checkpoint is persisted for resume.
	store, err := storage.NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	persisted, err := store.LoadRestoreTask(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Status != model.RestorePaused {
		t.Fatalf("persisted task not paused: %+v", persisted)
	}
	// Resume: no cancel in play — the table is re-staged (the temporary table
	// is rebuilt under a new random name) and completes.
	source.beforeInsert = nil
	resumed, err := service.Resume(context.Background(), backupPath, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.RestoreCompleted {
		t.Fatalf("resume must complete: %+v", resumed)
	}
	if resumed.Error != "" {
		t.Fatalf("no error expected, got %q", resumed.Error)
	}
}

// The same interruption without the manual cause keeps the process-interrupt
// wording.
func TestProcessInterruptRestoreWordingDiffers(t *testing.T) {
	_, backupPath := testBackup(t)
	source := &pauseSource{existing: map[string]bool{}, uuids: map[string]string{}}
	service := NewService(source, nil)
	ctx, cancel := context.WithCancel(context.Background())
	source.beforeInsert = cancel
	task, err := service.Start(ctx, model.RestoreRequest{BackupPath: backupPath, TargetDB: "target"})
	if err == nil {
		t.Fatal("expected interruption")
	}
	if strings.Contains(task.Error, "手动停止") || !strings.Contains(task.Error, "任务中断") {
		t.Fatalf("process-interrupt wording wrong: %q", task.Error)
	}
}

type pauseSource struct {
	conflictSource
	existing     map[string]bool
	uuids        map[string]string
	beforeInsert func()
}

func (f *pauseSource) ExistingTables(context.Context, string) (map[string]bool, error) {
	return f.existing, nil
}
func (f *pauseSource) TableUUID(_ context.Context, _, table string) (string, error) {
	return f.uuids[table], nil
}
func (f *pauseSource) InsertJSONEachRow(ctx context.Context, _, _ string, src io.Reader) error {
	if f.beforeInsert != nil {
		f.beforeInsert()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := io.Copy(io.Discard, src)
	return err
}

// dayBackup builds a days-layout backup: one committed file per day label,
// each recorded with its own sha256, exactly as the backup side writes it.
func dayBackup(t *testing.T) (string, *storage.Store, string) {
	t.Helper()
	root := t.TempDir()
	store, err := storage.NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	id := "backup-days"
	if err := store.CreateBackup(id); err != nil {
		t.Fatal(err)
	}
	table := model.TableManifest{
		Name: "events", CreateSQL: "CREATE TABLE default.events (id UInt64)",
		DataFile: "tables/events", Status: model.TableCompleted, Layout: model.DayLayout,
	}
	for i, day := range []string{"2026-01-01", "2026-01-02", "2026-01-03"} {
		data := []byte(`{"id":` + strconv.Itoa(i+1) + `,"created":"` + day + `"}` + "\n")
		path := store.DaySlicePath(id, "events", day, i)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(data)
		table.DateFiles = append(table.DateFiles, model.DateFile{
			Date: day, File: storage.DaySliceRel("events", day, i),
			Digest: hex.EncodeToString(sum[:]), Rows: 1, Bytes: int64(len(data)),
		})
		table.Rows++
		table.Bytes += int64(len(data))
	}
	manifest := model.BackupManifest{
		Version: 1, ID: id, CreatedAt: time.Now(), Database: "default", Destination: root,
		Status: model.BackupCompleted, Tables: []model.TableManifest{table},
	}
	if err := store.SaveManifest(manifest); err != nil {
		t.Fatal(err)
	}
	return root, store, store.BackupDir(id)
}

// daySource records every JSONEachRow payload a restore inserts so a test
// can prove which day files were read.
type daySource struct {
	conflictSource
	inserted []string
}

func (f *daySource) InsertJSONEachRow(_ context.Context, _, _ string, src io.Reader) error {
	data, err := io.ReadAll(src)
	f.inserted = append(f.inserted, string(data))
	return err
}

func (f *daySource) TableUUID(_ context.Context, _, table string) (string, error) {
	return "uuid-" + table, nil
}

// renameCommitSource simulates a server-side RENAME that landed but whose
// reply never reached the client: Execute fails for the rename while the
// target already exists with the stage's UUID.
type renameCommitSource struct {
	daySource
	uuids map[string]string
}

func (f *renameCommitSource) Execute(_ context.Context, query string) error {
	if strings.HasPrefix(query, "RENAME TABLE") {
		// RENAME TABLE `db`.`stage` TO `db`.`name` — the rename keeps the
		// stage table's identity, so the target answers TableUUID with the
		// same value the pre-rename checkpoint persisted.
		parts := strings.Split(query, "`")
		source, target := parts[3], parts[7]
		f.uuids[target] = f.uuids[source]
		f.existing[target] = true
		return errors.New("connection lost after rename")
	}
	f.executed++
	return nil
}

func (f *renameCommitSource) TableUUID(_ context.Context, _, table string) (string, error) {
	if f.uuids == nil {
		f.uuids = map[string]string{}
	}
	if id, ok := f.uuids[table]; ok {
		return id, nil
	}
	f.uuids[table] = "uuid-" + table
	return f.uuids[table], nil
}

// When the RENAME landed server-side but the completion checkpoint was
// never written, resume must detect our own target by UUID, not write
// again, and report the same restored/skipped dates and row count an
// uninterrupted run records — the pre-rename checkpoint already carried
// the real outcome.
func TestDayRestoreResumeAfterRenamedButNotCheckpointed(t *testing.T) {
	root, _, path := dayBackup(t)
	source := &renameCommitSource{daySource: daySource{conflictSource: conflictSource{existing: map[string]bool{}}}}
	service := NewService(source, nil)
	dates := &model.DayRange{From: dayLabel(t, 2026, 1, 1), To: dayLabel(t, 2026, 1, 5)}
	task, err := service.Start(context.Background(), model.RestoreRequest{
		BackupPath: path, TargetDB: "target", Dates: dates,
	})
	if err == nil {
		t.Fatal("rename failure must surface as an error")
	}
	if !strings.Contains(err.Error(), "commit restored table") {
		t.Fatalf("expected rename failure: %v", err)
	}
	insertedOnce := len(source.inserted)
	if insertedOnce != 3 {
		t.Fatalf("first run must insert the three day files, got %d", insertedOnce)
	}

	// The persisted checkpoint must already carry the real outcome — it was
	// written before the rename, together with the stage UUID.
	store, err := storage.NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := store.LoadRestoreTask(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	row := checkpoint.Tables[0]
	if row.UUID == "" || strings.Join(row.RestoredDates, ",") != "2026-01-01,2026-01-02,2026-01-03" || strings.Join(row.SkippedDates, ",") != "2026-01-04" {
		t.Fatalf("pre-rename checkpoint must carry the real outcome: %+v", row)
	}
	if row.BackupRows == nil || *row.BackupRows != 3 {
		t.Fatalf("checkpoint must record inserted rows: %+v", row.BackupRows)
	}

	// Resume sees the renamed target with the checkpointed UUID, completes
	// without a second write, and reports the identical result.
	resumed, err := service.Resume(context.Background(), path, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.RestoreCompleted {
		t.Fatalf("resume must complete: %+v", resumed)
	}
	resRow := resumed.Tables[0]
	if strings.Join(resRow.RestoredDates, ",") != "2026-01-01,2026-01-02,2026-01-03" {
		t.Fatalf("resumed restore lost restored dates: %v", resRow.RestoredDates)
	}
	if strings.Join(resRow.SkippedDates, ",") != "2026-01-04" {
		t.Fatalf("resumed restore lost skipped dates: %v", resRow.SkippedDates)
	}
	if resRow.BackupRows == nil || *resRow.BackupRows != 3 {
		t.Fatalf("resumed restore lost the row count: %+v", resRow.BackupRows)
	}
	if len(source.inserted) != insertedOnce {
		t.Fatalf("resume must not re-insert: before=%d after=%d", insertedOnce, len(source.inserted))
	}
}

func dayLabel(t *testing.T, y int, m time.Month, d int) time.Time {
	t.Helper()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// A date selection must read only the selected day files and report the
// actual coverage on the table.
func TestDayRestoreReadsOnlySelectedDates(t *testing.T) {
	_, _, path := dayBackup(t)
	source := &daySource{conflictSource: conflictSource{existing: map[string]bool{}}}
	service := NewService(source, nil)
	task, err := service.Start(context.Background(), model.RestoreRequest{
		BackupPath: path, TargetDB: "target",
		Dates: &model.DayRange{From: dayLabel(t, 2026, 1, 2), To: dayLabel(t, 2026, 1, 4)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != model.RestoreCompleted {
		t.Fatalf("expected completed restore: %+v", task)
	}
	table := task.Tables[0]
	if strings.Join(table.RestoredDates, ",") != "2026-01-02,2026-01-03" {
		t.Fatalf("wrong restored dates: %v", table.RestoredDates)
	}
	if len(table.SkippedDates) != 0 {
		t.Fatalf("no date should be skipped: %v", table.SkippedDates)
	}
	if table.BackupRows == nil || *table.BackupRows != 2 {
		t.Fatalf("backup rows must count the read files: %+v", table.BackupRows)
	}
	if len(source.inserted) != 2 {
		t.Fatalf("expected 2 inserted day files, got %d", len(source.inserted))
	}
	for _, payload := range source.inserted {
		if strings.Contains(payload, "2026-01-01") {
			t.Fatalf("unselected day leaked into the restore: %q", payload)
		}
	}
}

// A selected day with no manifest entry is a data gap: it is skipped and
// reported, never fatal, and the gap never stops the other days.
func TestDayRestoreReportsMissingDates(t *testing.T) {
	_, _, path := dayBackup(t)
	source := &daySource{conflictSource: conflictSource{existing: map[string]bool{}}}
	service := NewService(source, nil)
	task, err := service.Start(context.Background(), model.RestoreRequest{
		BackupPath: path, TargetDB: "target",
		Dates: &model.DayRange{From: dayLabel(t, 2026, 1, 1), To: dayLabel(t, 2026, 1, 5)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != model.RestoreCompleted {
		t.Fatalf("expected completed restore: %+v", task)
	}
	table := task.Tables[0]
	if strings.Join(table.RestoredDates, ",") != "2026-01-01,2026-01-02,2026-01-03" {
		t.Fatalf("wrong restored dates: %v", table.RestoredDates)
	}
	if strings.Join(table.SkippedDates, ",") != "2026-01-04" {
		t.Fatalf("out-of-backup day must be reported skipped: %v", table.SkippedDates)
	}
}

// A file the manifest registered but that vanished from disk is an
// integrity failure — the restore must fail and never publish a target
// table that is missing rows the manifest promised.
func TestDayRestoreFailsOnMissingManifestFile(t *testing.T) {
	_, store, path := dayBackup(t)
	if err := os.Remove(store.DaySlicePath("backup-days", "events", "2026-01-02", 1)); err != nil {
		t.Fatal(err)
	}
	source := &daySource{conflictSource: conflictSource{existing: map[string]bool{}}}
	service := NewService(source, nil)
	task, err := service.Start(context.Background(), model.RestoreRequest{
		BackupPath: path, TargetDB: "target",
		Dates: &model.DayRange{From: dayLabel(t, 2026, 1, 1), To: dayLabel(t, 2026, 1, 4)},
	})
	if err == nil {
		t.Fatalf("manifest file missing on disk must fail, got %+v", task)
	}
	if task.Status != model.RestoreFailed {
		t.Fatalf("expected failed restore: %+v", task)
	}
	if !strings.Contains(task.Error, "backup file missing") {
		t.Fatalf("failure must name the missing manifest file: %q", task.Error)
	}
	if source.existing["events"] {
		t.Fatal("missing shard must not publish the target table")
	}
}

// Every manifest file missing on disk is the same integrity failure; the
// days must not degrade into a skipped table.
func TestDayRestoreFailsWhenAllManifestFilesMissing(t *testing.T) {
	_, store, path := dayBackup(t)
	for i, day := range []string{"2026-01-01", "2026-01-02", "2026-01-03"} {
		if err := os.Remove(store.DaySlicePath("backup-days", "events", day, i)); err != nil {
			t.Fatal(err)
		}
	}
	service := NewService(&daySource{conflictSource: conflictSource{existing: map[string]bool{}}}, nil)
	task, err := service.Start(context.Background(), model.RestoreRequest{
		BackupPath: path, TargetDB: "target",
	})
	if err == nil {
		t.Fatalf("all manifest files missing must fail, got %+v", task)
	}
	if task.Tables[0].Skipped {
		t.Fatalf("registered-but-missing files are not a skippable gap: %+v", task.Tables[0])
	}
}

// A selection that matches no day file must skip the table entirely: no
// staging table, no DDL, and the selection reported back as skipped.
func TestDayRestoreSkipsTableWhenSelectionHasNoData(t *testing.T) {
	_, _, path := dayBackup(t)
	source := &daySource{conflictSource: conflictSource{existing: map[string]bool{}}}
	service := NewService(source, nil)
	task, err := service.Start(context.Background(), model.RestoreRequest{
		BackupPath: path, TargetDB: "target",
		Dates: &model.DayRange{From: dayLabel(t, 2026, 2, 1), To: dayLabel(t, 2026, 2, 3)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != model.RestoreCompleted {
		t.Fatalf("expected completed restore: %+v", task)
	}
	table := task.Tables[0]
	if !table.Skipped {
		t.Fatalf("table must be skipped: %+v", table)
	}
	if strings.Join(table.SkippedDates, ",") != "2026-02-01,2026-02-02" {
		t.Fatalf("wrong skipped dates: %v", table.SkippedDates)
	}
	if len(source.inserted) != 0 || source.executed != 0 {
		t.Fatalf("skipped table must not write: inserted=%d ddl=%d", len(source.inserted), source.executed)
	}
}

// A date selection carrying a time-of-day is rejected before any work.
func TestDayRestoreRejectsNonMidnightSelection(t *testing.T) {
	_, _, path := dayBackup(t)
	service := NewService(&daySource{conflictSource: conflictSource{}}, nil)
	_, err := service.Start(context.Background(), model.RestoreRequest{
		BackupPath: path, TargetDB: "target",
		Dates: &model.DayRange{From: dayLabel(t, 2026, 1, 1).Add(6 * time.Hour), To: dayLabel(t, 2026, 1, 3)},
	})
	if err == nil || !strings.Contains(err.Error(), "零点") {
		t.Fatalf("expected midnight-alignment rejection, got %v", err)
	}
}

// A corrupt day file must fail the restore with the checksum error naming
// the file, instead of inserting unverified rows.
func TestDayRestoreRejectsCorruptDayFile(t *testing.T) {
	_, store, path := dayBackup(t)
	if err := os.WriteFile(store.DaySlicePath("backup-days", "events", "2026-01-02", 1), []byte("{\"id\":9}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	service := NewService(&daySource{conflictSource: conflictSource{existing: map[string]bool{}}}, nil)
	task, err := service.Start(context.Background(), model.RestoreRequest{
		BackupPath: path, TargetDB: "target",
		Dates: &model.DayRange{From: dayLabel(t, 2026, 1, 2), To: dayLabel(t, 2026, 1, 3)},
	})
	if err == nil && task.Status == model.RestoreCompleted {
		t.Fatalf("corrupt day file must fail the restore: %+v", task)
	}
	if err == nil && !strings.Contains(task.Error, "checksum mismatch") {
		t.Fatalf("failure must name the checksum: %+v", task)
	}
	if err != nil && !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// The preflight must compare against the selected days only, and report the
// days the selection cannot cover before anything is written.
func TestDayRestorePreflightCountsSelectedDays(t *testing.T) {
	_, _, path := dayBackup(t)
	source := &daySource{conflictSource: conflictSource{existing: map[string]bool{"events": true}}}
	service := NewService(source, nil)
	task, err := service.Start(context.Background(), model.RestoreRequest{
		BackupPath: path, TargetDB: "target", Policy: model.ConflictStop,
		Dates: &model.DayRange{From: dayLabel(t, 2026, 1, 2), To: dayLabel(t, 2026, 1, 5)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != model.RestorePreflight {
		t.Fatalf("expected preflight stop: %+v", task)
	}
	row := task.Tables[0]
	if row.BackupRows == nil || *row.BackupRows != 2 {
		t.Fatalf("preflight must count only the selected days: %+v", row.BackupRows)
	}
	if strings.Join(row.SkippedDates, ",") != "2026-01-04" {
		t.Fatalf("preflight must report uncovered selected days: %v", row.SkippedDates)
	}
	if len(source.inserted) != 0 {
		t.Fatal("preflight must not write")
	}
}
