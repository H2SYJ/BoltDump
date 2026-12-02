package backup

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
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
