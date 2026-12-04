//go:build windows

package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/model"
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

// TestReadOnlyTargetIsNotRetried pins the read-only attribute on the target
// file: Windows then reports ERROR_ACCESS_DENIED for the replacement exactly
// like a transient open handle would, but the attribute never clears by
// itself, so the write must fail immediately without any backoff sleep.
func TestReadOnlyTargetIsNotRetried(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	const id = "backup-readonly"
	if err := store.CreateBackup(id); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveManifest(sampleManifest(id, root, 1)); err != nil {
		t.Fatal(err)
	}
	path := store.ManifestPath(id)
	if err := os.Chmod(path, 0o444); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(path, 0o644) }()
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = store.SaveManifest(sampleManifest(id, root, 2))
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("replacement over a read-only target must fail")
	}
	if elapsed > 400*time.Millisecond {
		t.Fatalf("read-only target must not enter the backoff loop: took %v", elapsed)
	}
	after, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(after) != string(before) {
		t.Fatal("read-only manifest was damaged")
	}
	if entries, _ := filepath.Glob(filepath.Join(store.BackupDir(id), ".boltdump-*.tmp")); len(entries) != 0 {
		t.Fatalf("temporary files left behind: %v", entries)
	}
}

// TestHeldRenameSleepBudgetIsCapped holds the read handle past exhaustion
// and verifies the failure is bounded: cumulative sleep is capped at the
// ~800 ms budget, so with fast local I/O the whole call must finish well
// inside one second while still returning the underlying access error.
func TestHeldRenameSleepBudgetIsCapped(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	const id = "backup-budget"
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
	defer handle.Close()
	start := time.Now()
	err = store.SaveManifest(sampleManifest(id, root, 2))
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("replacement must fail while the read handle is held")
	}
	// 800 ms of cumulative sleep plus a handful of fast local rename attempts.
	// Anything beyond ~1.1 s means the budget is not capping total sleep.
	if elapsed > 1100*time.Millisecond {
		t.Fatalf("failure exceeded the sleep budget: took %v", elapsed)
	}
	if elapsed < 500*time.Millisecond {
		t.Fatalf("failure was too fast for a retried transient error: %v", elapsed)
	}
}

// TestExtendedAndPlainSpellingsShareLock writes through one Store rooted at
// a plain path and reads through another rooted at the \\?\-prefixed spelling
// of the same directory: both spellings address the same files, so the two
// instances must share their path locks, and every read must observe whole
// JSON state with no ErrNotExist confusion.
func TestExtendedAndPlainSpellingsShareLock(t *testing.T) {
	root := t.TempDir()
	writer, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		t.Fatal(err)
	}
	extended := `\\?\` + abs
	reader, err := NewStore(extended)
	if err != nil {
		t.Fatal(err)
	}
	if canonicalPathKey(writer.ManifestPath("x")) != canonicalPathKey(reader.ManifestPath("x")) {
		t.Fatalf("equivalent spellings produce different lock keys: %q vs %q",
			canonicalPathKey(writer.ManifestPath("x")), canonicalPathKey(reader.ManifestPath("x")))
	}
	const id = "backup-share"
	if err := writer.CreateBackup(id); err != nil {
		t.Fatal(err)
	}
	if err := writer.SaveManifest(sampleManifest(id, root, 0)); err != nil {
		t.Fatal(err)
	}
	if err := writer.SaveRestoreTask(model.RestoreTask{ID: id, CreatedAt: time.Now(), Status: model.RestoreRunning}); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	readErrs := make(chan error, 8)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if m, err := reader.LoadManifest(id); err != nil {
				readErrs <- fmt.Errorf("manifest via extended path: %w", err)
				return
			} else if m.ID != id {
				readErrs <- fmt.Errorf("corrupt manifest id %q", m.ID)
				return
			}
			if task, err := reader.LoadRestoreTask(id); err != nil {
				readErrs <- fmt.Errorf("restore task via extended path: %w", err)
				return
			} else if task.ID != id {
				readErrs <- fmt.Errorf("corrupt task id %q", task.ID)
				return
			}
		}
	}()
	const rounds = 40
	for i := 1; i <= rounds; i++ {
		if err := writer.SaveManifest(sampleManifest(id, root, i)); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("save round %d: %v", i, err)
		}
		if err := writer.SaveRestoreTask(model.RestoreTask{ID: id, CreatedAt: time.Now(), Status: model.RestoreRunning, Error: fmt.Sprintf("%d", i)}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("save task round %d: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-readErrs:
		t.Fatal(err)
	default:
	}
	final, err := reader.LoadManifest(id)
	if err != nil {
		t.Fatal(err)
	}
	if final.Tables[0].Rows != rounds {
		t.Fatalf("final rows=%d want %d", final.Tables[0].Rows, rounds)
	}
	pathLocks.Lock()
	remaining := len(pathLocks.entries)
	pathLocks.Unlock()
	if remaining != 0 {
		t.Fatalf("lock registry leaked %d entries", remaining)
	}
}

// TestCanonicalPathKeySpellings pins the normalization table: forward
// slashes, letter case and the \\?\ / \\?\UNC\ prefixes must all collapse
// onto the plain spelling's key. UNCs require no file to exist because only
// the key string is compared.
func TestCanonicalPathKeySpellings(t *testing.T) {
	plain := canonicalPathKey(`C:\Data\Backups\manifest.json`)
	for _, spelling := range []string{
		`C:\Data\Backups\manifest.json`,
		`c:\data\backups\manifest.json`,
		`C:/Data/Backups/manifest.json`,
		`C:\Data\.\Backups\\manifest.json`,
		`\\?\C:\Data\Backups\manifest.json`,
		`\\?\c:\data\backups\manifest.json`,
		`\\?\C:/Data/Backups/manifest.json`,
	} {
		if got := canonicalPathKey(spelling); got != plain {
			t.Errorf("%q -> %q, want key of plain spelling %q", spelling, got, plain)
		}
	}
	unc := canonicalPathKey(`\\NAS01\Share\Backups\manifest.json`)
	for _, spelling := range []string{
		`\\NAS01\Share\Backups\manifest.json`,
		`\\nas01\share\backups\manifest.json`,
		`//NAS01/Share/Backups/manifest.json`,
		`\\?\UNC\NAS01\Share\Backups\manifest.json`,
		`\\?\UNC\nas01\share\backups\manifest.json`,
	} {
		if got := canonicalPathKey(spelling); got != unc {
			t.Errorf("%q -> %q, want key of UNC spelling %q", spelling, got, unc)
		}
	}
	// A UNC path must not collapse onto a same-shaped local path.
	if unc == plain {
		t.Error("UNC and drive-letter keys must stay distinct")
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
