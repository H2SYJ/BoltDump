package backup

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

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
