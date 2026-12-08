package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/H2SYJ/BoltDump/internal/model"
)

var safeName = regexp.MustCompile(`[^a-zA-Z0-9._-]+`)

// Store is deliberately filesystem-only. A UNC path (for example
// \\nas01\backups) is handled by the same implementation as a local path on
// Windows, so the backup engine does not know or care where bytes live.
type Store struct {
	Root string
}

func NewStore(root string) (*Store, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil, errors.New("backup destination is required")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create backup destination: %w", err)
	}
	return &Store{Root: filepath.Clean(root)}, nil
}

// pathLocks serializes read and write access to individual state files
// (manifest.json, task.json) across all Store instances in this process. A
// backup writer and the history scanner used to open the same file without
// coordination, and on Windows an open reader makes the writer's rename
// fail with Access is denied. The lock covers only the open/read/close and
// the rename itself — never the backup or the full history scan — so a slow
// share cannot stall unrelated work. It is strictly in-process: it is not
// and must not be used as a cross-process or cross-machine lock.
var pathLocks = struct {
	sync.Mutex
	entries map[string]*pathLockEntry
}{entries: map[string]*pathLockEntry{}}

type pathLockEntry struct {
	mu   sync.RWMutex
	refs int32
}

// canonicalPathKey normalizes a path so that different spellings of the same
// file share one lock. On Windows the spellings \\?\C:\x and C:\x, and
// \\?\UNC\server\share\x and \\server\share\x, address the same file, so the
// extended-length prefix is folded away after forward slashes and letter
// case are normalized and the path is cleaned. Other platforms compare paths
// byte-wise. Mapped drives and similar aliases are deliberately out of scope.
// The registry holds one entry per distinct state file and entries are
// removed as soon as their last user releases them, so it cannot grow
// without bound.
func canonicalPathKey(path string) string {
	key := filepath.Clean(path)
	if runtime.GOOS == "windows" {
		key = strings.ToUpper(strings.ReplaceAll(key, "/", "\\"))
		if rest, ok := strings.CutPrefix(key, `\\?\UNC\`); ok {
			key = `\\` + rest
		} else {
			key = strings.TrimPrefix(key, `\\?\`)
		}
	}
	return key
}

func acquirePathLock(path string, write bool) func() {
	key := canonicalPathKey(path)
	pathLocks.Lock()
	entry, ok := pathLocks.entries[key]
	if !ok {
		entry = &pathLockEntry{}
		pathLocks.entries[key] = entry
	}
	atomic.AddInt32(&entry.refs, 1)
	pathLocks.Unlock()
	if write {
		entry.mu.Lock()
	} else {
		entry.mu.RLock()
	}
	return func() {
		if write {
			entry.mu.Unlock()
		} else {
			entry.mu.RUnlock()
		}
		pathLocks.Lock()
		if atomic.AddInt32(&entry.refs, -1) == 0 {
			// Zero refs means no holder and no waiter: acquire increments refs
			// while holding pathLocks before touching the entry lock.
			delete(pathLocks.entries, key)
		}
		pathLocks.Unlock()
	}
}

// renameWithRetry replaces target with the already-written temp file. On
// Windows a transient reader or writer holding the target file makes the
// rename fail with ERROR_ACCESS_DENIED (5) or ERROR_SHARING_VIOLATION (32);
// these are retried with a short backoff, bounded by a fixed wait budget so
// a persistently held file fails fast. Other errors — a conflicting
// directory, missing permissions, share-level failures — are returned
// immediately.
func renameWithRetry(tmp, target string) error {
	release := acquirePathLock(target, true)
	defer release()
	// The budget caps cumulative sleep, not wall clock: slow SMB I/O between
	// attempts does not consume it, and fast I/O cannot inflate the total
	// sleep past ~800 ms because the final sleep is truncated to what is left.
	const budget = 800 * time.Millisecond
	remaining := budget
	delay := 50 * time.Millisecond
	for {
		err := os.Rename(tmp, target)
		if err == nil || !isTransientRenameError(err) {
			return err
		}
		// Windows reports ERROR_ACCESS_DENIED for transient open handles but
		// also for definitive target states: an existing directory never turns
		// into a file, and a read-only file attribute survives until somebody
		// clears it — far beyond any backoff budget. Neither is retried.
		if info, statErr := os.Stat(target); statErr == nil && (info.IsDir() || isReadOnly(info)) {
			return err
		}
		if remaining <= 0 {
			return err
		}
		sleep := delay
		if sleep > remaining {
			sleep = remaining
		}
		time.Sleep(sleep)
		remaining -= sleep
		if delay < 200*time.Millisecond {
			delay *= 2
			if delay > 200*time.Millisecond {
				delay = 200 * time.Millisecond
			}
		}
	}
}

// historyVersion increments on every successful manifest or restore-task
// write anywhere in this process. The dashboard polls the cheap in-memory
// /api/status endpoint and fetches the filesystem-scanning /api/history only
// when this version — or the configured destination — actually changed.
var historyVersion atomic.Uint64

// HistoryVersion is the process-wide state-file generation counter.
func HistoryVersion() uint64 { return historyVersion.Load() }

func bumpHistoryVersion() { historyVersion.Add(1) }

func SafePart(value string) string {
	value = safeName.ReplaceAllString(value, "_")
	value = strings.Trim(value, "._")
	if value == "" {
		value = "item"
	}
	return value
}

func IDForPath(prefix, value string) string {
	h := sha256.Sum256([]byte(value))
	return prefix + "-" + hex.EncodeToString(h[:8])
}

func (s *Store) BackupDir(id string) string { return filepath.Join(s.Root, "backups", SafePart(id)) }
func (s *Store) ManifestPath(id string) string {
	return filepath.Join(s.BackupDir(id), "manifest.json")
}
func (s *Store) TableDir(id string) string { return filepath.Join(s.BackupDir(id), "tables") }
func (s *Store) TablePartPath(id, table string) string {
	return filepath.Join(s.TableDir(id), SafePart(table)+".jsonl.part")
}
func (s *Store) TablePath(id, table string) string {
	return filepath.Join(s.TableDir(id), SafePart(table)+".jsonl")
}

// SliceName is the canonical filename (without directory) for one slice of a
// table. The zero-padded index keeps lexicographic order equal to time order
// and avoids collisions between slices.
func SliceName(table string, index int) string {
	return fmt.Sprintf("%s.slice%04d.jsonl", SafePart(table), index)
}

func (s *Store) SlicePartPath(id, table string, index int) string {
	return filepath.Join(s.TableDir(id), SliceName(table, index)+".part")
}
func (s *Store) SlicePath(id, table string, index int) string {
	return filepath.Join(s.TableDir(id), SliceName(table, index))
}

// TableDayDir is the per-day data directory of a days-layout table:
// tables/<safe(table)>/. Split exports demultiplex rows by record date into
// one file per (day, slice) inside it; the directory itself is the table's
// final product, so unlike the legacy slice files nothing is deleted once
// the table completes.
func (s *Store) TableDayDir(id, table string) string {
	return filepath.Join(s.TableDir(id), SafePart(table))
}

// DaySliceName is the canonical filename for one slice's rows of one day.
// The day comes first so a directory listing groups by date; the zero-
// padded slice index keeps the per-day order deterministic for restore.
func DaySliceName(day string, index int) string {
	return fmt.Sprintf("%s.slice%04d.jsonl", day, index)
}

// DaySliceRel is the manifest-root-relative path of a days-layout file —
// the value persisted in DateFile.File / SliceManifest.Days[].File.
func DaySliceRel(table, day string, index int) string {
	return filepath.ToSlash(filepath.Join("tables", SafePart(table), DaySliceName(day, index)))
}

func (s *Store) DaySlicePartPath(id, table, day string, index int) string {
	return filepath.Join(s.TableDayDir(id, table), DaySliceName(day, index)+".part")
}
func (s *Store) DaySlicePath(id, table, day string, index int) string {
	return filepath.Join(s.TableDayDir(id, table), DaySliceName(day, index))
}
func (s *Store) RestoreDir(id string) string { return filepath.Join(s.Root, "restores", SafePart(id)) }
func (s *Store) RestoreTaskPath(id string) string {
	return filepath.Join(s.RestoreDir(id), "task.json")
}

func (s *Store) CreateBackup(id string) error {
	return os.MkdirAll(s.TableDir(id), 0o755)
}

func AtomicWriteJSON(path string, value any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".boltdump-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	// The write lock covers only the replacement itself, not the write and
	// sync of the temp file. The temp file has a unique random name, so the
	// unprotected phase cannot collide with readers of the target.
	return renameWithRetry(tmpName, path)
}

func (s *Store) SaveManifest(manifest model.BackupManifest) error {
	if err := AtomicWriteJSON(s.ManifestPath(manifest.ID), manifest); err != nil {
		return err
	}
	bumpHistoryVersion()
	return nil
}

func (s *Store) LoadManifest(id string) (model.BackupManifest, error) {
	var manifest model.BackupManifest
	release := acquirePathLock(s.ManifestPath(id), false)
	data, err := os.ReadFile(s.ManifestPath(id))
	release()
	if err != nil {
		return manifest, err
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return manifest, fmt.Errorf("read backup manifest %s: %w", id, err)
	}
	if manifest.ID == "" || manifest.ID != id {
		return manifest, fmt.Errorf("backup manifest id mismatch: expected %q, got %q", id, manifest.ID)
	}
	return manifest, nil
}

func (s *Store) ListManifests() ([]model.BackupManifest, error) {
	entries, err := os.ReadDir(filepath.Join(s.Root, "backups"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	manifests := make([]model.BackupManifest, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		manifest, err := s.LoadManifest(entry.Name())
		if err != nil {
			// A partial directory is visible in the UI as an interrupted task,
			// but must never make the whole history unreadable.
			continue
		}
		manifests = append(manifests, manifest)
	}
	sort.Slice(manifests, func(i, j int) bool { return manifests[i].CreatedAt.After(manifests[j].CreatedAt) })
	return manifests, nil
}

func (s *Store) OpenTable(manifest model.BackupManifest, table model.TableManifest) (io.ReadCloser, error) {
	if !manifest.Restorable() {
		return nil, errors.New("backup is incomplete and cannot be restored")
	}
	return s.OpenDataFile(manifest.ID, table.DataFile)
}

// OpenDataFile opens a manifest-relative data file — a whole-table file
// ("tables/x.jsonl") or a days-layout day file ("tables/x/2026-01-01.slice0000.jsonl").
// The path is resolved inside the backup's directory and rejected when it
// would escape it, same contract as OpenTable but for arbitrary entries
// recorded in the manifest (TableManifest.DateFiles, SliceManifest.Days).
func (s *Store) OpenDataFile(id, rel string) (io.ReadCloser, error) {
	path := filepath.Join(s.BackupDir(id), filepath.FromSlash(rel))
	root, err := filepath.Abs(s.BackupDir(id))
	if err != nil {
		return nil, err
	}
	full, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if full != root && !strings.HasPrefix(full, root+string(os.PathSeparator)) {
		return nil, errors.New("backup data file escapes backup directory")
	}
	return os.Open(full)
}

func (s *Store) SaveRestoreTask(task model.RestoreTask) error {
	if err := AtomicWriteJSON(s.RestoreTaskPath(task.ID), task); err != nil {
		return err
	}
	bumpHistoryVersion()
	return nil
}

func (s *Store) LoadRestoreTask(id string) (model.RestoreTask, error) {
	var task model.RestoreTask
	release := acquirePathLock(s.RestoreTaskPath(id), false)
	data, err := os.ReadFile(s.RestoreTaskPath(id))
	release()
	if err != nil {
		return task, err
	}
	if err := json.Unmarshal(data, &task); err != nil {
		return task, err
	}
	if task.ID != id {
		return task, fmt.Errorf("restore task id mismatch: expected %q, got %q", id, task.ID)
	}
	return task, nil
}

func (s *Store) ListRestoreTasks() ([]model.RestoreTask, error) {
	entries, err := os.ReadDir(filepath.Join(s.Root, "restores"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	result := make([]model.RestoreTask, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		task, err := s.LoadRestoreTask(entry.Name())
		if err == nil {
			result = append(result, task)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].CreatedAt.After(result[j].CreatedAt) })
	return result, nil
}
