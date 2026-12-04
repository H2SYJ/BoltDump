//go:build windows

package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

)

// TestRenameRetrySucceedsWhenReaderCloses holds an external read handle on
// the manifest for a short while — the situation behind the original Access
// is denied failure — and requires the replacement to succeed once the
// handle closes, without losing data.
func TestRenameRetrySucceedsWhenReaderCloses(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	const id = "backup-retry"
	if err := store.CreateBackup(id); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveManifest(sampleManifest(id, root, 1)); err != nil {
		t.Fatal(err)
	}
	handle, err := os.Open(store.ManifestPath(id))
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(250 * time.Millisecond)
		handle.Close()
	}()
	start := time.Now()
	if err := store.SaveManifest(sampleManifest(id, root, 2)); err != nil {
		handle.Close()
		t.Fatalf("replacement must succeed once the reader closes: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 200*time.Millisecond {
		t.Fatalf("replacement succeeded suspiciously fast (%v) — was the handle really blocking?", elapsed)
	}
	loaded, err := store.LoadManifest(id)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Tables[0].Rows != 2 {
		t.Fatalf("manifest content mismatch after retried replace: rows=%d", loaded.Tables[0].Rows)
	}
	if entries, _ := filepath.Glob(filepath.Join(store.BackupDir(id), ".boltdump-*.tmp")); len(entries) != 0 {
		t.Fatalf("temporary files left behind: %v", entries)
	}
}

// TestRenameFailsWithinBudgetWhenHeldKeepsOldFile holds the read handle
// beyond the retry budget: the write must fail within a bounded time, the
// original manifest must survive untouched and the temp file must be gone.
func TestRenameFailsWithinBudgetWhenHeldKeepsOldFile(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	const id = "backup-held"
	if err := store.CreateBackup(id); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveManifest(sampleManifest(id, root, 1)); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(store.ManifestPath(id))
	if err != nil {
		t.Fatal(err)
	}
	handle, err := os.Open(store.ManifestPath(id))
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	start := time.Now()
	err = store.SaveManifest(sampleManifest(id, root, 2))
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("replacement must fail while the read handle is held")
	}
	if elapsed > 3*time.Second {
		t.Fatalf("failure was not bounded by the retry budget: took %v", elapsed)
	}
	after, readErr := os.ReadFile(store.ManifestPath(id))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(after) != string(before) {
		t.Fatal("original manifest was damaged by the failed replacement")
	}
	if entries, _ := filepath.Glob(filepath.Join(store.BackupDir(id), ".boltdump-*.tmp")); len(entries) != 0 {
		t.Fatalf("temporary files left behind: %v", entries)
	}
}
