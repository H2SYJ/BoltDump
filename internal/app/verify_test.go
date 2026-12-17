package app

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

func TestVerifyConfigLegacyFallbackSaveInvalidRejectAndRestart(t *testing.T) {
	appData := t.TempDir()
	t.Setenv("APPDATA", appData)
	t.Setenv("XDG_CONFIG_HOME", appData)

	// Legacy config.json without "verify" field.
	cfgDir := filepath.Join(appData, "BoltDump")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	legacyJSON := `{"clickhouse":{"url":"http://127.0.0.1:8123","database":"default","username":"default"},"destination":""}`
	if err := os.WriteFile(filepath.Join(cfgDir, "config.json"), []byte(legacyJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	a, err := New()
	if err != nil {
		t.Fatal(err)
	}

	// GET /api/config and /api/status must default to fast mode + concurrency 2.
	w := httptest.NewRecorder()
	a.api(w, httptest.NewRequest("GET", "/api/config", nil))
	if w.Code != 200 {
		t.Fatalf("GET /api/config status=%d body=%s", w.Code, w.Body.String())
	}
	var gotCfg Config
	if err := json.Unmarshal(w.Body.Bytes(), &gotCfg); err != nil {
		t.Fatal(err)
	}
	if gotCfg.Verify == nil || gotCfg.Verify.FullVerify || gotCfg.Verify.Concurrency != 2 {
		t.Fatalf("expected legacy fallback verify {false 2}, got %+v", gotCfg.Verify)
	}

	w = httptest.NewRecorder()
	a.api(w, httptest.NewRequest("GET", "/api/status", nil))
	if w.Code != 200 {
		t.Fatalf("GET /api/status status=%d", w.Code)
	}
	var statusResp struct {
		Verify model.VerifyConfig `json:"verify"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &statusResp); err != nil {
		t.Fatal(err)
	}
	if statusResp.Verify.FullVerify || statusResp.Verify.Concurrency != 2 {
		t.Fatalf("expected status verify fallback {false 2}, got %+v", statusResp.Verify)
	}

	bSvc, _, err := a.services()
	if err != nil {
		t.Fatal(err)
	}
	if bSvc.Verify.Mode() != model.VerifyFast || bSvc.Verify.Concurrency != 2 {
		t.Fatalf("services() verify mismatch: %+v", bSvc.Verify)
	}

	// Save valid verify settings via verifyOnly even when destination is empty.
	w = httptest.NewRecorder()
	a.api(w, httptest.NewRequest("POST", "/api/config", strings.NewReader(`{"verifyOnly":true,"verify":{"fullVerify":true,"concurrency":6}}`)))
	if w.Code != 200 {
		t.Fatalf("valid verifyOnly save failed: %d %s", w.Code, w.Body.String())
	}

	// Invalid concurrency must fail with 400 and leave saved config intact.
	for _, payload := range []string{
		`{"verifyOnly":true,"verify":{"fullVerify":false,"concurrency":0}}`,
		`{"verifyOnly":true,"verify":{"fullVerify":false,"concurrency":-1}}`,
		`{"verifyOnly":true,"verify":{"fullVerify":false,"concurrency":9}}`,
	} {
		w = httptest.NewRecorder()
		a.api(w, httptest.NewRequest("POST", "/api/config", strings.NewReader(payload)))
		if w.Code != 400 {
			t.Fatalf("expected 400 for %s, got %d: %s", payload, w.Code, w.Body.String())
		}
	}

	// Restart App from disk and verify persisted settings survived intact.
	a2, err := New()
	if err != nil {
		t.Fatal(err)
	}
	bSvc2, _, err := a2.services()
	if err != nil {
		t.Fatal(err)
	}
	if !bSvc2.Verify.FullVerify || bSvc2.Verify.Mode() != model.VerifyFull || bSvc2.Verify.Concurrency != 6 {
		t.Fatalf("expected persisted verify {true 6} after restart, got %+v", bSvc2.Verify)
	}
}

func TestResumeVerifyErrorSurfacesInAPIAndStatus(t *testing.T) {
	appData := t.TempDir()
	t.Setenv("APPDATA", appData)
	t.Setenv("XDG_CONFIG_HOME", appData)
	dest := t.TempDir()

	a, err := New()
	if err != nil {
		t.Fatal(err)
	}
	cfg := a.config()
	cfg.Destination = dest
	cfg.Verify = &model.VerifyConfig{FullVerify: true, Concurrency: 3}
	if err := a.save(cfg); err != nil {
		t.Fatal(err)
	}

	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	backupID := "b-app-verify-err"
	p, err := store.SafeDataPath(backupID, "tables/done_tbl.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	orig := []byte(`{"id":1}` + "\n")
	sum := sha256.Sum256(orig)
	// Write equal-length tampered file so full verify detects checksum mismatch.
	if err := os.WriteFile(p, []byte(`{"id":9}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	client, err := clickhouse.NewClient(cfg.ClickHouse)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveManifest(model.BackupManifest{
		Version:     1,
		ID:          backupID,
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
		Database:    "default",
		Source:      client.Name(),
		Origin:      client.BackupOrigin(cfg.Active),
		Destination: dest,
		Status:      model.BackupFailed,
		Tables: []model.TableManifest{
			{
				Name:      "done_tbl",
				Status:    model.TableCompleted,
				Rows:      1,
				Bytes:     int64(len(orig)),
				Digest:    hex.EncodeToString(sum[:]),
				CreateSQL: "CREATE TABLE default.done_tbl (id UInt64)",
				DataFile:  "tables/done_tbl.jsonl",
			},
			{Name: "pending_tbl", Status: model.TablePending},
		},
	}); err != nil {
		t.Fatal(err)
	}

	w := httptest.NewRecorder()
	a.api(w, httptest.NewRequest("POST", "/api/resume", strings.NewReader(`{"kind":"backup","id":"`+backupID+`"}`)))
	if w.Code != 400 {
		t.Fatalf("expected HTTP 400 on verify error, got %d: %s", w.Code, w.Body.String())
	}
	var resumeErrResp struct {
		Error       string `json:"error"`
		VerifyError struct {
			Code        string `json:"code"`
			Mode        string `json:"mode"`
			Concurrency int    `json:"concurrency"`
			Table       string `json:"table"`
		} `json:"verifyError"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resumeErrResp); err != nil {
		t.Fatal(err)
	}
	if resumeErrResp.VerifyError.Code != "ERR_VERIFY_CHECKSUM_MISMATCH" ||
		resumeErrResp.VerifyError.Mode != "full" ||
		resumeErrResp.VerifyError.Concurrency != 3 ||
		resumeErrResp.VerifyError.Table != "done_tbl" {
		t.Fatalf("unexpected verifyError payload: %+v", resumeErrResp)
	}

	// /api/status must carry verifyError so the overview card stays visible across polls.
	w = httptest.NewRecorder()
	a.api(w, httptest.NewRequest("GET", "/api/status", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"ERR_VERIFY_CHECKSUM_MISMATCH"`) {
		t.Fatalf("expected verifyError in /api/status, got %d: %s", w.Code, w.Body.String())
	}
}

func TestEmbeddedWebVerifyUIElements(t *testing.T) {
	html, err := pages.ReadFile("web/index.html")
	if err != nil {
		t.Fatal(err)
	}
	js, err := pages.ReadFile("web/dashboard.js")
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{
		`id="verifySettingsCard"`,
		`id="verifyFull"`,
		`id="verifyConc"`,
		`id="saveVerify"`,
		`id="resetVerify"`,
		`id="verifyPanel"`,
		`完整核验`,
	} {
		if !strings.Contains(string(html), token) {
			t.Fatalf("index.html missing %q", token)
		}
	}
	for _, token := range []string{
		`renderVerifyPanel`,
		`saveVerifySettings`,
		`估算中`,
		`重新校验并续接`,
	} {
		if !strings.Contains(string(js), token) {
			t.Fatalf("dashboard.js missing %q", token)
		}
	}
}
