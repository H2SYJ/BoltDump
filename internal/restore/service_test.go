package restore

import (
	"context"
	"errors"
	"io"
	"os"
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
	_ = os.WriteFile(store.TablePath(id, "events"), []byte("{\"id\":1}\n"), 0o600)
	manifest := model.BackupManifest{Version: 1, ID: id, CreatedAt: time.Now(), Database: "default", Destination: root, Status: model.BackupCompleted, Tables: []model.TableManifest{{Name: "events", CreateSQL: "CREATE TABLE default.events (id UInt64)", DataFile: "tables/events.jsonl", Status: model.TableCompleted}}}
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
