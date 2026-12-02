package restore

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

type conflictSource struct {
	existing map[string]bool
	executed int
}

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
