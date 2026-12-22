package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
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

func TestExplicitResumeExportsOnlyGapToSelectedRoot(t *testing.T) {
	var exports atomic.Int32
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		if strings.Contains(query, "`done`") {
			t.Error("completed table was queried")
		}
		switch {
		case strings.HasPrefix(query, "SHOW CREATE TABLE"):
			_, _ = w.Write([]byte(`{"statement":"CREATE TABLE events.missing (id UInt32) ENGINE = Memory"}` + "\n"))
		case strings.HasPrefix(query, "SELECT * FROM"):
			exports.Add(1)
			_, _ = w.Write([]byte("{\"id\":1}\n"))
		}
	}))
	defer source.Close()
	global, external := t.TempDir(), t.TempDir()
	a, _, _ := newManifestApp(t, global)
	a.cfg.Profiles[0].Connection.URL = source.URL
	service, _, err := a.servicesFor(a.cfg, a.cfg.Active)
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.NewStore(external)
	if err != nil {
		t.Fatal(err)
	}
	m := model.BackupManifest{
		ID: "backup-gap", Database: "events", Source: service.Source.Name(), Origin: service.Origin(),
		Destination: external, Status: model.BackupFailed, Gaps: []model.ExportGap{{Table: "missing", Reason: "读取超时"}},
		Tables: []model.TableManifest{
			{Name: "done", Status: model.TableCompleted, CreateSQL: "CREATE TABLE events.done (id UInt32)", DataFile: "tables/done.jsonl", Bytes: 3, Rows: 1},
			{Name: "missing", Status: model.TableFailed},
		},
	}
	if err := store.CreateBackup(m.ID); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.TablePath(m.ID, "done"), []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	path := writeAppManifest(t, external, m)
	body := `{"kind":"backup","path":` + mustJSON(t, path) + `}`
	r := httptest.NewRecorder()
	a.api(r, httptest.NewRequest("POST", "/api/resume", strings.NewReader(body)))
	if r.Code != 200 || exports.Load() != 1 {
		t.Fatalf("resume status=%d exports=%d body=%s", r.Code, exports.Load(), r.Body.String())
	}
	got, err := store.LoadManifest(m.ID)
	if err != nil || !got.Restorable() || a.cfg.Destination != global {
		t.Fatalf("manifest=%+v destination=%s err=%v", got, a.cfg.Destination, err)
	}
	if data, err := os.ReadFile(store.TablePath(m.ID, "missing")); err != nil || string(data) != "{\"id\":1}\n" {
		t.Fatalf("external export=%q err=%v", data, err)
	}
}

func TestExplicitResumeUncompressedNativeRequiresConfirmation(t *testing.T) {
	// Revision-zero Native block with one UInt8 column ("id") and one row.
	nativeBlock := []byte("\x01\x01\x02id\x05UInt8\x0a")
	sum := sha256.Sum256(nativeBlock)
	digest := hex.EncodeToString(sum[:])

	var exports atomic.Int32
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		if strings.Contains(query, "`done`") {
			t.Error("completed table was queried")
		}
		switch {
		case strings.HasPrefix(query, "SHOW CREATE TABLE"):
			_, _ = w.Write([]byte(`{"statement":"CREATE TABLE events.missing (id UInt8) ENGINE = Memory"}` + "\n"))
		case strings.HasPrefix(query, "SELECT * FROM"):
			if !strings.HasSuffix(query, "FORMAT Native") {
				t.Errorf("expected FORMAT Native query, got %q", query)
			}
			exports.Add(1)
			_, _ = w.Write(nativeBlock)
		}
	}))
	defer source.Close()

	global, external := t.TempDir(), t.TempDir()
	a, _, _ := newManifestApp(t, global)
	a.cfg.Profiles[0].Connection.URL = source.URL
	a.cfg.ExportConfig = model.ExportConfig{ExportFormat: model.FormatJSONL, Compression: model.CompressionNone}
	service, _, err := a.servicesFor(a.cfg, a.cfg.Active)
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.NewStore(external)
	if err != nil {
		t.Fatal(err)
	}
	exportCfg := model.ExportConfig{ExportFormat: model.FormatNative, Compression: model.CompressionNone}
	m := model.BackupManifest{
		ExportConfig:  exportCfg,
		FileExtension: exportCfg.Extension(),
		ID:            "backup-native-gap",
		Database:      "events",
		Source:        service.Source.Name(),
		Origin:        service.Origin(),
		Destination:   external,
		Status:        model.BackupFailed,
		Gaps:          []model.ExportGap{{Table: "missing", Reason: "读取超时"}},
		Tables: []model.TableManifest{
			{
				Name: "done", Status: model.TableCompleted,
				CreateSQL: "CREATE TABLE events.done (id UInt8)",
				DataFile:  storage.DataFileRel("done", "", exportCfg),
				Bytes:     int64(len(nativeBlock)),
				Rows:      1,
				Digest:    digest,
			},
			{Name: "missing", Status: model.TableFailed},
		},
	}
	if err := store.CreateBackup(m.ID); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.DataFilePath(m.ID, "done", "", exportCfg), nativeBlock, 0o600); err != nil {
		t.Fatal(err)
	}
	path := writeAppManifest(t, external, m)

	// Preview exposes the manifest's own export format without modifying global settings.
	previewRec := httptest.NewRecorder()
	a.api(previewRec, httptest.NewRequest("POST", "/api/manifest/preview", strings.NewReader(`{"path":`+mustJSON(t, path)+`}`)))
	if previewRec.Code != 200 {
		t.Fatalf("preview status=%d body=%s", previewRec.Code, previewRec.Body.String())
	}
	var preview manifestPreview
	if err := json.Unmarshal(previewRec.Body.Bytes(), &preview); err != nil || !preview.Resumable || preview.ExportConfig != exportCfg {
		t.Fatalf("preview=%+v err=%v", preview, err)
	}

	// Unconfirmed explicit resume must be rejected before starting a task or querying ClickHouse.
	a.replacing = true
	unconfirmedRec := httptest.NewRecorder()
	a.api(unconfirmedRec, httptest.NewRequest("POST", "/api/resume", strings.NewReader(`{"kind":"backup","path":`+mustJSON(t, path)+`}`)))
	var unconfirmed struct {
		Error                      string `json:"error"`
		NativeConfirmationRequired bool   `json:"nativeConfirmationRequired"`
	}
	if err := json.Unmarshal(unconfirmedRec.Body.Bytes(), &unconfirmed); err != nil {
		t.Fatalf("decode unconfirmed response: %v body=%s", err, unconfirmedRec.Body.String())
	}
	if unconfirmedRec.Code != 400 || !unconfirmed.NativeConfirmationRequired || !strings.Contains(unconfirmed.Error, "未压缩 Native") {
		t.Fatalf("unconfirmed status=%d body=%s", unconfirmedRec.Code, unconfirmedRec.Body.String())
	}
	if exports.Load() != 0 || len(a.tasks) != 0 || a.cfg.Destination != global {
		t.Fatalf("unconfirmed resume mutated state: exports=%d tasks=%d dest=%s", exports.Load(), len(a.tasks), a.cfg.Destination)
	}
	if _, err := os.Stat(store.DataFilePath(m.ID, "missing", "", exportCfg)); !os.IsNotExist(err) {
		t.Fatalf("unexpected missing file before confirmation: %v", err)
	}
	a.replacing = false

	// Confirmed explicit resume exports only the gap in uncompressed Native to the manifest root.
	confirmedRec := httptest.NewRecorder()
	a.api(confirmedRec, httptest.NewRequest("POST", "/api/resume", strings.NewReader(`{"kind":"backup","path":`+mustJSON(t, path)+`,"nativeConfirmed":true}`)))
	if confirmedRec.Code != 200 || exports.Load() != 1 {
		t.Fatalf("confirmed resume status=%d exports=%d body=%s", confirmedRec.Code, exports.Load(), confirmedRec.Body.String())
	}
	got, err := store.LoadManifest(m.ID)
	if err != nil || !got.Restorable() || got.ExportConfig != exportCfg || got.FileExtension != ".native" {
		t.Fatalf("manifest=%+v err=%v", got, err)
	}
	if a.cfg.Destination != global || a.cfg.ExportConfig != (model.ExportConfig{ExportFormat: model.FormatJSONL, Compression: model.CompressionNone}) {
		t.Fatalf("global config mutated: dest=%s export=%+v", a.cfg.Destination, a.cfg.ExportConfig)
	}
	if data, err := os.ReadFile(store.DataFilePath(m.ID, "missing", "", exportCfg)); err != nil || string(data) != string(nativeBlock) {
		t.Fatalf("external native export=%x err=%v", data, err)
	}
}

func TestManifestPreviewShowsDailyProgress(t *testing.T) {
	a, origin, source := newManifestApp(t, t.TempDir())
	m := model.BackupManifest{
		ID: "backup-days", Database: "events", Source: source, Origin: origin, Staged: true,
		Status: model.BackupInterrupted, Tables: []model.TableManifest{{
			Name: "daily", Layout: model.DayLayout, Status: model.TableInProgress,
			Slices: []model.SliceManifest{
				{Day: "2026-01-01", Status: model.TableCompleted, Rows: 7, Bytes: 50},
				{Day: "2026-01-02", Status: model.TablePending, Stage: "staged"},
			},
		}},
	}
	root := t.TempDir()
	preview := func() []manifestDatePreview {
		t.Helper()
		p, err := a.previewManifest(a.cfg, writeAppManifest(t, root, m))
		if err != nil || !p.Resumable || !p.Staged || len(p.Tables) != 1 {
			t.Fatalf("preview=%+v err=%v", p, err)
		}
		return p.Tables[0].Dates
	}
	days := preview()
	if len(days) != 2 || days[0].Date != "2026-01-01" || days[0].Status != model.TableCompleted || days[0].Rows != 7 || days[1].Date != "2026-01-02" || days[1].Status != model.TablePending {
		t.Fatalf("progress without gaps: %+v", days)
	}
	m.Tables[0].DateFiles = []model.DateFile{{Date: "2026-01-03", File: "tables/daily/2026-01-03.jsonl"}}
	m.Gaps = []model.ExportGap{{Table: "daily", Day: "2026-01-02", Reason: "导出超时"}}
	days = preview()
	if len(days) != 3 || days[1].Status != model.TableFailed || days[1].Error != "导出超时" || days[2].Status != model.TableCompleted {
		t.Fatalf("progress with gaps: %+v", days)
	}
}

func TestManifestRejectsInvalidResumeBeforeTask(t *testing.T) {
	for _, tc := range []struct {
		name, want  string
		previewCode int
		modify      func(*model.BackupManifest)
	}{
		{"empty-table", "缺少表名", 400, func(m *model.BackupManifest) { m.Tables[0] = model.TableManifest{} }},
		{"unsafe-id", "原目录", 400, func(m *model.BackupManifest) { m.ID = "backup copy" }},
		{"wrong-origin", "切回原连接", 200, func(m *model.BackupManifest) { m.Origin = "different" }},
		{"incomplete-table", "表未完成", 200, func(m *model.BackupManifest) { m.Status = model.BackupCompleted }},
		{"completed-with-gap", "仍有缺口", 200, func(m *model.BackupManifest) {
			m.Status = model.BackupCompleted
			m.Tables[0] = model.TableManifest{Name: "daily", Status: model.TableCompleted, CreateSQL: "CREATE TABLE daily", DataFile: "tables/daily.jsonl"}
			m.Gaps = []model.ExportGap{{Table: "daily", Reason: "导出超时"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			global := t.TempDir()
			a, origin, source := newManifestApp(t, global)
			// beginTask would return the update-in-progress error if reached.
			a.replacing = true
			m := model.BackupManifest{ID: "backup-test", Database: "events", Source: source, Origin: origin,
				Status: model.BackupInterrupted, Tables: []model.TableManifest{{Name: "daily", Status: model.TablePending}}}
			tc.modify(&m)
			path := writeAppManifest(t, t.TempDir(), m)
			body := `{"kind":"backup","path":` + mustJSON(t, path) + `}`
			for endpoint, code := range map[string]int{"/api/manifest/preview": tc.previewCode, "/api/resume": 400} {
				r := httptest.NewRecorder()
				a.api(r, httptest.NewRequest("POST", endpoint, strings.NewReader(body)))
				if r.Code != code || !strings.Contains(r.Body.String(), tc.want) {
					t.Fatalf("%s: status=%d body=%s", endpoint, r.Code, r.Body.String())
				}
				if code == 200 {
					var p manifestPreview
					if err := json.Unmarshal(r.Body.Bytes(), &p); err != nil || p.Completed || p.Resumable {
						t.Fatalf("unexpected preview: %+v err=%v", p, err)
					}
				}
			}
			if len(a.tasks) != 0 || a.cfg.Destination != global {
				t.Fatal("invalid resume changed tasks or destination")
			}
		})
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
