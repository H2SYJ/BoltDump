package app

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
)

func newManifestApp(t *testing.T, destination string) (*App, string, string) {
	t.Helper()
	profile := Profile{ID: "profile-test", Name: "测试连接", Connection: clickhouse.Config{URL: "http://127.0.0.1:8123", Database: "events"}}
	a := &App{
		cfg:  Config{Profiles: []Profile{profile}, Active: profile.ID, Destination: destination},
		path: filepath.Join(t.TempDir(), "config.json"),
		ctx:  context.Background(),
	}
	client, err := clickhouse.NewClient(profile.Connection)
	if err != nil {
		t.Fatal(err)
	}
	origin := client.BackupOrigin(profile.ID)
	return a, origin, client.Name()
}

func writeAppManifest(t *testing.T, root string, manifest model.BackupManifest) string {
	t.Helper()
	dir := filepath.Join(root, "backups", manifest.ID)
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

func TestManifestPreviewAndExplicitResumeKeepDestination(t *testing.T) {
	global := t.TempDir()
	external := t.TempDir()
	a, origin, source := newManifestApp(t, global)
	manifest := model.BackupManifest{
		ID: "backup-external", Database: "events", Source: source, Origin: origin,
		Destination: external, Status: model.BackupCompleted,
		Tables: []model.TableManifest{{Name: "daily", Status: model.TableCompleted, CreateSQL: "CREATE TABLE daily", DataFile: "tables/daily.jsonl", Rows: 3}},
	}
	path := writeAppManifest(t, external, manifest)

	previewRequest := httptest.NewRequest("POST", "/api/manifest/preview", strings.NewReader(`{"path":`+mustJSON(t, path)+`}`))
	previewResponse := httptest.NewRecorder()
	a.api(previewResponse, previewRequest)
	if previewResponse.Code != 200 {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var preview manifestPreview
	if err := json.Unmarshal(previewResponse.Body.Bytes(), &preview); err != nil {
		t.Fatal(err)
	}
	if preview.Root != external || preview.Path != path || !preview.Completed || preview.Resumable {
		t.Fatalf("unexpected preview: %+v", preview)
	}
	if preview.Message != "已完成，无需续接" {
		t.Fatalf("unexpected completed message: %q", preview.Message)
	}

	resumeRequest := httptest.NewRequest("POST", "/api/resume", strings.NewReader(`{"kind":"backup","path":`+mustJSON(t, path)+`}`))
	resumeResponse := httptest.NewRecorder()
	a.api(resumeResponse, resumeRequest)
	if resumeResponse.Code != 200 {
		t.Fatalf("resume status=%d body=%s", resumeResponse.Code, resumeResponse.Body.String())
	}
	if a.cfg.Destination != global {
		t.Fatalf("explicit resume changed global destination to %q", a.cfg.Destination)
	}
}

func TestManifestPreviewRejectsInvalidPathBeforeConnection(t *testing.T) {
	a, _, _ := newManifestApp(t, t.TempDir())
	response := httptest.NewRecorder()
	a.api(response, httptest.NewRequest("POST", "/api/manifest/preview", strings.NewReader(`{"path":"relative\\manifest.json"}`)))
	if response.Code != 400 || !strings.Contains(response.Body.String(), "绝对路径") {
		t.Fatalf("unexpected invalid path response: status=%d body=%s", response.Code, response.Body.String())
	}
}

func mustJSON(t *testing.T, value string) string {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestManifestPreviewBlocksMissingOrigin(t *testing.T) {
	a, _, source := newManifestApp(t, t.TempDir())
	root := t.TempDir()
	manifest := model.BackupManifest{
		ID: "backup-missing-origin", Database: "events", Source: source,
		Status: model.BackupInterrupted, Tables: []model.TableManifest{{Name: "daily", Status: model.TablePending}},
	}
	path := writeAppManifest(t, root, manifest)
	response := httptest.NewRecorder()
	a.api(response, httptest.NewRequest("POST", "/api/manifest/preview", strings.NewReader(`{"path":`+mustJSON(t, path)+`}`)))
	if response.Code != 200 {
		t.Fatalf("preview status=%d body=%s", response.Code, response.Body.String())
	}
	var preview manifestPreview
	if err := json.Unmarshal(response.Body.Bytes(), &preview); err != nil {
		t.Fatal(err)
	}
	if preview.Resumable || preview.OriginMatch || !strings.Contains(preview.Message, "缺少原连接") {
		t.Fatalf("missing-origin preview was not blocked: %+v", preview)
	}
}

func TestExplicitResumeRejectsIDMismatch(t *testing.T) {
	a, origin, source := newManifestApp(t, t.TempDir())
	root := t.TempDir()
	manifest := model.BackupManifest{
		ID: "backup-id", Database: "events", Source: source, Origin: origin,
		Status: model.BackupCompleted, Tables: []model.TableManifest{{Name: "daily", Status: model.TableCompleted}},
	}
	path := writeAppManifest(t, root, manifest)
	body := `{"kind":"backup","id":"other-id","path":` + mustJSON(t, path) + `}`
	response := httptest.NewRecorder()
	a.api(response, httptest.NewRequest("POST", "/api/resume", strings.NewReader(body)))
	if response.Code != 400 || !strings.Contains(response.Body.String(), "清单 ID 不一致") {
		t.Fatalf("unexpected ID mismatch response: status=%d body=%s", response.Code, response.Body.String())
	}
}
