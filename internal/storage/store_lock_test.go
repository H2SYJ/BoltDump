package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/model"
)

func sampleManifest(id, root string, round int) model.BackupManifest {
	return model.BackupManifest{
		Version: 1, ID: id, CreatedAt: time.Now(), Database: "default",
		Destination: root, Status: model.BackupCompleted,
		Error:  fmt.Sprintf("round-%d", round),
		Tables: []model.TableManifest{{Name: "events", Status: model.TableCompleted, CreateSQL: "CREATE TABLE events", DataFile: "tables/events.jsonl", Rows: int64(round)}},
	}
}

// TestConcurrentManifestReadWriteAcrossStoreInstances hammers one manifest
// from two independent Store instances — like the backup writer and the
// history scanner — and requires every successful read to be complete and
// valid JSON for the right backup. A half-written or interleaved file fails
// the unmarshal or the id check inside LoadManifest.
func TestConcurrentManifestReadWriteAcrossStoreInstances(t *testing.T) {
	root := t.TempDir()
	writer, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	const id = "backup-lock"
	if err := writer.CreateBackup(id); err != nil {
		t.Fatal(err)
	}
	if err := writer.SaveManifest(sampleManifest(id, root, 0)); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	readErrs := make(chan error, 64)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				loaded, err := reader.LoadManifest(id)
				if err != nil {
					if errors.Is(err, os.ErrNotExist) {
						continue
					}
					readErrs <- fmt.Errorf("load: %w", err)
					return
				}
				if loaded.ID != id {
					readErrs <- fmt.Errorf("wrong id %q", loaded.ID)
					return
				}
				if len(loaded.Tables) != 1 || loaded.Tables[0].Name != "events" {
					readErrs <- fmt.Errorf("truncated or corrupt manifest: %+v", loaded.Tables)
					return
				}
			}
		}()
	}
	const rounds = 60
	for i := 1; i <= rounds; i++ {
		if err := writer.SaveManifest(sampleManifest(id, root, i)); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("save round %d: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-readErrs:
		t.Fatal(err)
	default:
	}
	loaded, err := writer.LoadManifest(id)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Tables[0].Rows != rounds {
		t.Fatalf("final manifest lost writes: rows=%d want %d", loaded.Tables[0].Rows, rounds)
	}
	if entries, err := filepath.Glob(filepath.Join(writer.BackupDir(id), ".boltdump-*.tmp")); err != nil || len(entries) != 0 {
		t.Fatalf("temporary files left behind: %v %v", entries, err)
	}
}

// TestConcurrentRestoreTaskReadWrite mirrors the manifest test for the
// resume state file task.json.
func TestConcurrentRestoreTaskReadWrite(t *testing.T) {
	root := t.TempDir()
	writer, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	const id = "restore-lock"
	if err := writer.SaveRestoreTask(model.RestoreTask{ID: id, CreatedAt: time.Now(), TargetDB: "db", Status: model.RestoreRunning}); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	readErrs := make(chan error, 64)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			loaded, err := reader.LoadRestoreTask(id)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				readErrs <- fmt.Errorf("load: %w", err)
				return
			}
			if loaded.ID != id {
				readErrs <- fmt.Errorf("wrong id %q", loaded.ID)
				return
			}
		}
	}()
	const rounds = 60
	for i := 1; i <= rounds; i++ {
		task := model.RestoreTask{ID: id, CreatedAt: time.Now(), TargetDB: "db", Status: model.RestoreRunning, Error: fmt.Sprintf("%d", i)}
		if err := writer.SaveRestoreTask(task); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("save round %d: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-readErrs:
		t.Fatal(err)
	default:
	}
	loaded, err := writer.LoadRestoreTask(id)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Error != fmt.Sprintf("%d", rounds) {
		t.Fatalf("final task lost writes: error=%q want %d", loaded.Error, rounds)
	}
}

func TestHistoryVersionBumpsOnStateWrites(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	before := HistoryVersion()
	if err := store.CreateBackup("backup-v"); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveManifest(sampleManifest("backup-v", root, 1)); err != nil {
		t.Fatal(err)
	}
	if after := HistoryVersion(); after <= before {
		t.Fatalf("manifest write did not bump history version: %d -> %d", before, after)
	}
	before = HistoryVersion()
	if err := store.SaveRestoreTask(model.RestoreTask{ID: "restore-v", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if after := HistoryVersion(); after <= before {
		t.Fatalf("restore task write did not bump history version: %d -> %d", before, after)
	}
}

func TestPathLockRegistryDoesNotAccumulate(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateBackup("backup-gc"); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		id := fmt.Sprintf("backup-gc%d", i)
		if err := store.CreateBackup(id); err != nil {
			t.Fatal(err)
		}
		if err := store.SaveManifest(sampleManifest(id, root, 1)); err != nil {
			t.Fatal(err)
		}
		if _, err := store.LoadManifest(id); err != nil {
			t.Fatal(err)
		}
	}
	pathLocks.Lock()
	remaining := len(pathLocks.entries)
	pathLocks.Unlock()
	if remaining != 0 {
		t.Fatalf("path lock registry leaked %d entries", remaining)
	}
}

func TestDirectoryConflictIsNotRetried(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "manifest.json")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(dir, "tmpfile")
	if err := os.WriteFile(tmp, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := renameWithRetry(tmp, target)
	if err == nil {
		t.Fatal("renaming over a directory must fail")
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("directory conflict was retried: took %v", elapsed)
	}
}

func TestSaveManifestKeepsValidJSONShape(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	manifest := sampleManifest("backup-json", root, 7)
	if err := store.CreateBackup(manifest.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveManifest(manifest); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(store.ManifestPath(manifest.ID))
	if err != nil {
		t.Fatal(err)
	}
	var probe struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		t.Fatalf("manifest on disk is not valid JSON: %v", err)
	}
	if probe.ID != manifest.ID {
		t.Fatalf("manifest id mismatch on disk: %q", probe.ID)
	}
}
