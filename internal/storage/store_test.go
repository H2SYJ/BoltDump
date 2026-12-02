package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/model"
)

func TestIncompleteManifestIsNotRestorableOrReadable(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	manifest := model.BackupManifest{Version: 1, ID: "backup-1", CreatedAt: time.Now(), Database: "default", Destination: root, Status: model.BackupInterrupted, Tables: []model.TableManifest{{Name: "events", Status: model.TableInProgress, DataFile: "tables/events.jsonl.part"}}}
	if err := store.CreateBackup(manifest.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveManifest(manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Restorable() {
		t.Fatal("interrupted backup must not be restorable")
	}
	if _, err := store.OpenTable(manifest, manifest.Tables[0]); err == nil {
		t.Fatal("incomplete backup data must be rejected")
	}
}

func TestAtomicWriteAndTablePath(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	manifest := model.BackupManifest{Version: 1, ID: "backup-2", CreatedAt: time.Now(), Database: "default", Destination: root, Status: model.BackupCompleted, Tables: []model.TableManifest{{Name: "events", Status: model.TableCompleted, CreateSQL: "CREATE TABLE events", DataFile: "tables/events.jsonl"}}}
	if err := store.CreateBackup(manifest.ID); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.TablePath(manifest.ID, "events"), []byte("{\"id\":1}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveManifest(manifest); err != nil {
		t.Fatal(err)
	}
	loaded, err := store.LoadManifest(manifest.ID)
	if err != nil || !loaded.Restorable() {
		t.Fatalf("manifest should load as restorable: %v", err)
	}
	reader, err := store.OpenTable(loaded, loaded.Tables[0])
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()
	if _, err := os.Stat(filepath.Join(root, "backups", manifest.ID, "manifest.json")); err != nil {
		t.Fatal(err)
	}
}
