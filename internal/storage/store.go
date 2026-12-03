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
	"sort"
	"strings"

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
	return os.Rename(tmpName, path)
}

func (s *Store) SaveManifest(manifest model.BackupManifest) error {
	return AtomicWriteJSON(s.ManifestPath(manifest.ID), manifest)
}

func (s *Store) LoadManifest(id string) (model.BackupManifest, error) {
	var manifest model.BackupManifest
	data, err := os.ReadFile(s.ManifestPath(id))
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
	path := filepath.Join(s.BackupDir(manifest.ID), filepath.FromSlash(table.DataFile))
	root, err := filepath.Abs(s.BackupDir(manifest.ID))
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
	return AtomicWriteJSON(s.RestoreTaskPath(task.ID), task)
}

func (s *Store) LoadRestoreTask(id string) (model.RestoreTask, error) {
	var task model.RestoreTask
	data, err := os.ReadFile(s.RestoreTaskPath(id))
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
