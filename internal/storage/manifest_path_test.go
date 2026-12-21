package storage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/model"
)

func writeTestManifest(t *testing.T, root, dirID string, manifest model.BackupManifest) string {
	t.Helper()
	dir := filepath.Join(root, "backups", dirID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "manifest.json")
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func validTestManifest(id string) model.BackupManifest {
	return model.BackupManifest{
		ID: id, Database: "events", Source: "clickhouse-http:test", Status: model.BackupInterrupted,
		Tables: []model.TableManifest{{Name: "daily", Status: model.TablePending}},
	}
}

func TestReadManifestPathAcceptsAbsoluteAndQuotedPath(t *testing.T) {
	root := t.TempDir()
	path := writeTestManifest(t, root, "backup-test", validTestManifest("backup-test"))
	for _, raw := range []string{path, `"` + path + `"`, "'" + path + "'"} {
		store, got, normalized, err := ReadManifestPath(raw)
		if err != nil {
			t.Fatalf("ReadManifestPath(%q): %v", raw, err)
		}
		if store.Root != filepath.Clean(root) || normalized != filepath.Clean(path) || got.ID != "backup-test" {
			t.Fatalf("unexpected result: root=%q path=%q id=%q", store.Root, normalized, got.ID)
		}
	}
}

func TestNormalizeManifestPathAcceptsUNC(t *testing.T) {
	path, err := NormalizeManifestPath(`\\nas01\share\backups\backup-test\manifest.json`)
	if err != nil {
		t.Fatalf("UNC path rejected: %v", err)
	}
	if !strings.EqualFold(filepath.Base(path), "manifest.json") {
		t.Fatalf("unexpected UNC path: %q", path)
	}
}

func TestReadManifestPathRejectsInvalidInputs(t *testing.T) {
	root := t.TempDir()
	validPath := writeTestManifest(t, root, "backup-test", validTestManifest("backup-test"))
	badJSON := filepath.Join(root, "backups", "bad-json")
	if err := os.MkdirAll(badJSON, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(badJSON, "manifest.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	missingField := validTestManifest("missing-source")
	missingField.Source = ""
	missingFieldPath := writeTestManifest(t, root, "missing-source", missingField)
	mismatchPath := writeTestManifest(t, root, "directory-id", validTestManifest("manifest-id"))
	cases := []struct {
		name string
		path string
		want string
	}{
		{"empty", "", "不能为空"},
		{"relative", filepath.Join("backups", "backup-test", "manifest.json"), "绝对路径"},
		{"wrong-name", filepath.Join(root, "backups", "backup-test", "state.json"), "manifest.json"},
		{"wrong-layout", filepath.Join(root, "backup-test", "manifest.json"), "backups"},
		{"missing-file", filepath.Join(root, "backups", "missing", "manifest.json"), "不存在"},
		{"bad-json", filepath.Join(root, "backups", "bad-json", "manifest.json"), "JSON"},
		{"missing-field", missingFieldPath, "源连接"},
		{"id-mismatch", mismatchPath, "目录名不一致"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, err := ReadManifestPath(tc.path)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error=%v, want text %q", err, tc.want)
			}
		})
	}
	if _, _, _, err := ReadManifestPath(validPath); err != nil {
		t.Fatalf("valid fixture became invalid: %v", err)
	}
}

func TestReadManifestPathRejectsInvalidPlan(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		modify     func(*model.BackupManifest)
	}{
		{"unsafe-id", "原目录", func(m *model.BackupManifest) { m.ID = "backup copy" }},
		{"unknown-status", "状态无效", func(m *model.BackupManifest) { m.Status = "unknown" }},
		{"no-name", "缺少表名", func(m *model.BackupManifest) { m.Tables[0] = model.TableManifest{} }},
		{"no-status", "缺少状态", func(m *model.BackupManifest) { m.Tables[0].Status = "" }},
		{"unknown-table-status", "状态无效", func(m *model.BackupManifest) { m.Tables[0].Status = "unknown" }},
		{"duplicate-file", "文件名重复", func(m *model.BackupManifest) { m.Tables = append(m.Tables, m.Tables[0]) }},
		{"bad-day", "切片日期", func(m *model.BackupManifest) {
			m.Tables[0].Slices = []model.SliceManifest{{Day: "2026-02-30", Status: model.TablePending}}
		}},
		{"bad-slice-status", "切片状态", func(m *model.BackupManifest) {
			m.Tables[0].Slices = []model.SliceManifest{{Day: "2026-01-01"}}
		}},
		{"no-file", "日期文件", func(m *model.BackupManifest) {
			m.Tables[0].DateFiles = []model.DateFile{{Date: "2026-01-01"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := validTestManifest("backup-test")
			tc.modify(&m)
			path := writeTestManifest(t, t.TempDir(), m.ID, m)
			if _, _, _, err := ReadManifestPath(path); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error=%v, want %q", err, tc.want)
			}
		})
	}
}

func TestReadManifestPathDoesNotCreateRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing-root")
	path := filepath.Join(root, "backups", "backup-test", "manifest.json")
	if _, _, _, err := ReadManifestPath(path); err == nil {
		t.Fatal("missing manifest must fail")
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("read-only validation created root, stat error=%v", err)
	}
}
