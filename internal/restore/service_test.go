package restore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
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
