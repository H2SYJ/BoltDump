package restore

import (
	"context"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/backup"
	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/taskguard"
)

// blockingSource blocks both export and insert until release is closed, so a
// test can hold a task's table claims while another task tries to start.
type blockingSource struct {
	conflictSource
	started chan string
	release chan struct{}
	mu      sync.Mutex
	inserts int
	uuids   map[string]string
}

func (b *blockingSource) ExportTable(_ context.Context, _ string, table string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	b.started <- "export:" + table
	<-b.release
	data := `{"id":1}` + "\n"
	if _, err := io.Copy(dst, strings.NewReader(data)); err != nil {
		return 0, 0, err
	}
	return 1, int64(len(data)), nil
}

func (b *blockingSource) InsertJSONEachRow(_ context.Context, _, _ string, src io.Reader) error {
	b.mu.Lock()
	b.inserts++
	b.mu.Unlock()
	b.started <- "insert"
	<-b.release
	_, err := io.Copy(io.Discard, src)
	return err
}

func (b *blockingSource) TableUUID(_ context.Context, _, table string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.uuids == nil {
		b.uuids = map[string]string{}
	}
	if id, ok := b.uuids[table]; ok {
		return id, nil
	}
	b.uuids[table] = "uuid-" + table
	return b.uuids[table], nil
}

func waitStarted(t *testing.T, source *blockingSource) string {
	t.Helper()
	select {
	case got := <-source.started:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("task never reached the database")
		return ""
	}
}

func TestConcurrentRestoresOnSameTableAreRejectedBeforeWrite(t *testing.T) {
	_, backupPath := testBackup(t)
	source := &blockingSource{conflictSource: conflictSource{existing: map[string]bool{}}, started: make(chan string, 2), release: make(chan struct{})}
	guard := taskguard.NewRegistry()
	first := NewService(source, nil)
	first.Guard = guard
	first.NewVersion = "restore-1"
	second := NewService(source, nil)
	second.Guard = guard
	second.NewVersion = "restore-2"

	done := make(chan error, 1)
	go func() {
		_, err := first.Start(context.Background(), model.RestoreRequest{BackupPath: backupPath, TargetDB: "default"})
		done <- err
	}()
	waitStarted(t, source)
	if _, err := second.Start(context.Background(), model.RestoreRequest{BackupPath: backupPath, TargetDB: "default"}); err == nil || !strings.Contains(err.Error(), "同表写入冲突") {
		t.Fatalf("same-table restore must be rejected with a reason, got %v", err)
	}
	source.mu.Lock()
	inserts := source.inserts
	source.mu.Unlock()
	if inserts != 1 {
		t.Fatalf("rejected restore must not write anything, inserts=%d", inserts)
	}
	close(source.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestBackupReadBlocksRestoreWriteOnSameTable(t *testing.T) {
	_, backupPath := testBackup(t)
	source := &blockingSource{conflictSource: conflictSource{existing: map[string]bool{}}, started: make(chan string, 2), release: make(chan struct{})}
	guard := taskguard.NewRegistry()
	backupService := backup.NewService(nil, source, "test-origin", nil)
	backupService.Guard = guard
	backupService.NewVersion = "backup-1"
	restoreService := NewService(source, nil)
	restoreService.Guard = guard
	restoreService.NewVersion = "restore-1"

	done := make(chan error, 1)
	go func() {
		_, err := backupService.Start(context.Background(), model.BackupRequest{
			Database: "default", Tables: []string{"events"}, Destination: t.TempDir(),
		})
		done <- err
	}()
	if got := waitStarted(t, source); got != "export:events" {
		t.Fatalf("expected a blocking export, got %s", got)
	}
	if _, err := restoreService.Start(context.Background(), model.RestoreRequest{BackupPath: backupPath, TargetDB: "default"}); err == nil || !strings.Contains(err.Error(), "备份读取/恢复写入冲突") {
		t.Fatalf("restore must be rejected while a backup reads the table, got %v", err)
	}
	close(source.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// Once the backup released its read claim the restore can run.
	restoreService.Guard = guard
	restoreService.NewVersion = "restore-2"
	source.release = make(chan struct{})
	close(source.release)
	if _, err := restoreService.Start(context.Background(), model.RestoreRequest{BackupPath: backupPath, TargetDB: "default"}); err != nil {
		t.Fatalf("restore after the backup finished must succeed: %v", err)
	}
}

func TestTwoBackupsReadSameTableConcurrently(t *testing.T) {
	source := &blockingSource{conflictSource: conflictSource{existing: map[string]bool{}}, started: make(chan string, 2), release: make(chan struct{})}
	guard := taskguard.NewRegistry()
	first := backup.NewService(nil, source, "test-origin", nil)
	first.Guard = guard
	first.NewVersion = "backup-1"
	second := backup.NewService(nil, source, "test-origin", nil)
	second.Guard = guard
	second.NewVersion = "backup-2"
	done := make(chan error, 2)
	for _, svc := range []*backup.Service{first, second} {
		svc := svc
		go func() {
			_, err := svc.Start(context.Background(), model.BackupRequest{
				Database: "default", Tables: []string{"events"}, Destination: t.TempDir(),
			})
			done <- err
		}()
	}
	waitStarted(t, source)
	waitStarted(t, source)
	close(source.release)
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatalf("concurrent read backup failed: %v", err)
		}
	}
}
