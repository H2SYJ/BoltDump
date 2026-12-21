package app

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/backup"
	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
)

func decodeBody(t *testing.T, raw []byte, out any) {
	t.Helper()
	if err := json.Unmarshal(raw, out); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
}

func TestStagingConfigValidationStatusAndRestart(t *testing.T) {
	a := newTestApp(t)
	dir := t.TempDir()

	w := httptest.NewRecorder()
	a.api(w, httptest.NewRequest("GET", "/api/config", nil))
	if w.Code != 200 {
		t.Fatalf("GET config status=%d body=%s", w.Code, w.Body.String())
	}
	var cfg Config
	decodeBody(t, w.Body.Bytes(), &cfg)
	if cfg.StagingDir == "" || !strings.HasSuffix(filepath.Clean(cfg.StagingDir), "staging") {
		t.Fatalf("expected default staging dir next to config.json, got %q", cfg.StagingDir)
	}

	// Invalid staging-only saves must be rejected without changing config.
	for _, payload := range []string{
		`{"stagingOnly":true,"stagingDir":""}`,
		`{"stagingOnly":true,"stagingDir":"relative/dir"}`,
		`{"stagingOnly":true,"stagingDir":"\\\\nas\\share\\staging"}`,
		`{"stagingOnly":true,"stagingDir":"//nas/share/staging"}`,
	} {
		w = httptest.NewRecorder()
		a.api(w, httptest.NewRequest("POST", "/api/config", strings.NewReader(payload)))
		if w.Code != 400 {
			t.Fatalf("invalid staging payload %s must be rejected, got %d: %s", payload, w.Code, w.Body.String())
		}
	}

	w = httptest.NewRecorder()
	a.api(w, httptest.NewRequest("POST", "/api/config", strings.NewReader(`{"stagingOnly":true,"stagingDir":`+jsonString(dir)+`}`)))
	if w.Code != 200 {
		t.Fatalf("valid staging save failed: %d %s", w.Code, w.Body.String())
	}
	var saved Config
	decodeBody(t, w.Body.Bytes(), &saved)
	if saved.StagingDir != filepath.Clean(dir) {
		t.Fatalf("staging save returned %q want %q", saved.StagingDir, filepath.Clean(dir))
	}

	w = httptest.NewRecorder()
	a.api(w, httptest.NewRequest("GET", "/api/status", nil))
	if w.Code != 200 {
		t.Fatalf("GET status failed: %d %s", w.Code, w.Body.String())
	}
	var status struct {
		Staging map[string]any `json:"staging"`
	}
	decodeBody(t, w.Body.Bytes(), &status)
	if status.Staging == nil {
		t.Fatal("/api/status must expose staging status")
	}
	if got, _ := status.Staging["dir"].(string); got != filepath.Clean(dir) {
		t.Fatalf("status staging dir=%v want %q", status.Staging["dir"], dir)
	}
	if ok, _ := status.Staging["ok"].(bool); !ok {
		t.Fatalf("tempdir staging should have enough free space: %+v", status.Staging)
	}
	if free, _ := status.Staging["freeBytes"].(float64); free <= 0 {
		t.Fatalf("status staging must report freeBytes: %+v", status.Staging)
	}
	if min, _ := status.Staging["minFreeBytes"].(float64); uint64(min) != backup.DefaultMinStagingFree {
		t.Fatalf("status staging minFreeBytes=%v want %d", status.Staging["minFreeBytes"], backup.DefaultMinStagingFree)
	}

	// Persisted config survives restart and is wired into backup services.
	a2, err := New()
	if err != nil {
		t.Fatal(err)
	}
	cfg2 := a2.config()
	if cfg2.StagingDir != filepath.Clean(dir) {
		t.Fatalf("staging dir not persisted: %q", cfg2.StagingDir)
	}
	svc, _, err := a2.servicesFor(cfg2, cfg2.Active)
	if err != nil {
		t.Fatal(err)
	}
	if svc.StagingDir != filepath.Clean(dir) {
		t.Fatalf("backup service staging dir=%q want %q", svc.StagingDir, dir)
	}
	if !strings.HasSuffix(filepath.Clean(svc.LocalStateDir), "tasks") {
		t.Fatalf("backup service local state dir=%q", svc.LocalStateDir)
	}
}

func writeTinyFile(path string) error {
	return os.WriteFile(path, []byte("x"), 0o600)
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func TestStagingStatusRejectsNetworkAndReportsErrors(t *testing.T) {
	a := newTestApp(t)
	network := `\\nas\share\staging`
	st := a.stagingStatus(Config{StagingDir: network})
	if ok, _ := st["ok"].(bool); ok {
		t.Fatalf("network staging must not be ok: %+v", st)
	}
	if msg, _ := st["error"].(string); !strings.Contains(msg, "网络共享") {
		t.Fatalf("network staging error missing hint: %+v", st)
	}
	badFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := writeTinyFile(badFile); err != nil {
		t.Fatal(err)
	}
	st = a.stagingStatus(Config{StagingDir: badFile})
	if ok, _ := st["ok"].(bool); ok {
		t.Fatalf("file path staging must not be ok: %+v", st)
	}
	if msg, _ := st["error"].(string); msg == "" {
		t.Fatalf("expected staging error for a file path: %+v", st)
	}
}

func TestSetBackupProgressFoldsUnitMetricsAndCopiesSnapshots(t *testing.T) {
	a := newTestApp(t)
	v := taskView{Kind: "backup", Source: "手动备份", Version: "backup-metrics", Progress: "正在启动备份"}
	_, end, err := a.beginTask(v)
	if err != nil {
		t.Fatal(err)
	}
	defer end()

	a.setBackupProgress(backup.Progress{ID: v.Version, Stage: backup.StageCopyToNAS, StagingDir: `D:\BoltDumpStaging`, Message: "复制中", Table: "events"})
	got := a.snapshots()[0]
	if got.Stage != backup.StageCopyToNAS || got.StagingDir != `D:\BoltDumpStaging` {
		t.Fatalf("stage-only progress not surfaced: %+v", got)
	}
	if got.Progress != "正在启动备份" || got.Metrics != nil {
		t.Fatalf("stage-only progress must not overwrite progress or create metrics: %+v", got)
	}

	for i := 0; i < 10; i++ {
		u := &model.UnitMetrics{
			Day: "2026-01-" + twoDigit(i+1), Table: "events", Rows: int64(i + 1), Bytes: int64(i+1) * 100,
			QueryMs: 10, ReadMs: 4, LocalWriteMs: 2, FlushSyncMs: 3, CopyMs: 40, CommitMs: 5, ManifestMs: 1,
			QueueWaitMs: 7, RetryWaitMs: 8, Retries: i % 2, TotalMs: 60, StageSumMs: 80, Result: "completed", StagingUsed: true,
		}
		if i == 4 {
			u.Hint = "慢复制提示：仅基于本次样本"
		}
		if i == 9 {
			u.Result = "failed"
			u.Error = "connect https://alice:secret@ch.internal:8443/ timeout"
		}
		a.setBackupProgress(backup.Progress{ID: v.Version, Table: "events", Done: i + 1, Total: 10, Message: "done", Unit: u})
	}
	got = a.snapshots()[0]
	m := got.Metrics
	if m == nil || m.Units != 10 || len(m.Recent) != 8 {
		t.Fatalf("metrics folding mismatch: %+v", m)
	}
	if m.Rows != 55 || m.Bytes != 5500 || m.QueryMs != 100 || m.ReadMs != 40 || m.CopyMs != 400 || m.TotalMs != 600 {
		t.Fatalf("metrics sums mismatch: %+v", m)
	}
	if m.Retries != 5 || m.QueueWaitMs != 70 || m.RetryWaitMs != 80 {
		t.Fatalf("retry/queue sums mismatch: %+v", m)
	}
	if m.Hint != "慢复制提示：仅基于本次样本" {
		t.Fatalf("hint not propagated: %q", m.Hint)
	}
	if lastErr := m.Recent[7].Error; strings.Contains(lastErr, "secret") || !strings.Contains(lastErr, "[已隐藏]") {
		t.Fatalf("recent unit error must be sanitized: %q", lastErr)
	}
	if m.Recent[0].Day != "2026-01-03" || m.Recent[7].Day != "2026-01-10" {
		t.Fatalf("recent window must keep the last 8 units: %+v", m.Recent)
	}
	// Snapshots must deep-copy Recent so callers cannot mutate app state.
	got.Metrics.Recent[0].Day = "mutated"
	if again := a.snapshots()[0]; again.Metrics.Recent[0].Day != "2026-01-03" {
		t.Fatalf("snapshot leak: %+v", again.Metrics.Recent)
	}

	// A stage-only update after metrics keeps accumulated metrics intact.
	a.setBackupProgress(backup.Progress{ID: v.Version, Stage: backup.StageCommit, Message: "提交"})
	got = a.snapshots()[0]
	if got.Stage != backup.StageCommit || got.Metrics == nil || got.Metrics.Units != 10 {
		t.Fatalf("stage update lost metrics: %+v", got)
	}
}

func twoDigit(n int) string {
	if n < 10 {
		return "0" + string(rune('0'+n))
	}
	return string(rune('0'+n/10)) + string(rune('0'+n%10))
}

func TestLogsAPIFiltersByTableAndDay(t *testing.T) {
	a := newTestApp(t)
	ctx, end, err := a.beginTask(taskView{Kind: "backup", Source: "手动备份", Version: "backup-log-scope"})
	if err != nil {
		t.Fatal(err)
	}
	_ = ctx
	defer end()
	id := a.snapshots()[0].ID
	tl := logging.Default().WithTask(id)
	tl.Unit("events", "2026-01-01").Infof("备份", "events day1 done")
	tl.Unit("events", "2026-01-02").Infof("备份", "events day2 done")
	tl.Unit("orders", "2026-01-02").Warnf("备份", "orders day2 slow copy")
	tl.Infof("备份", "task only line")

	get := func(query string) logging.Page {
		w := httptest.NewRecorder()
		a.api(w, httptest.NewRequest("GET", "/api/logs"+query, nil))
		if w.Code != 200 {
			t.Fatalf("logs%s status=%d %s", query, w.Code, w.Body.String())
		}
		var page logging.Page
		decodeBody(t, w.Body.Bytes(), &page)
		return page
	}
	day := get("?level=debug&task=" + id + "&table=events&day=2026-01-02")
	if len(day.Events) != 1 || day.Events[0].Table != "events" || day.Events[0].Day != "2026-01-02" || day.Events[0].Message != "events day2 done" {
		t.Fatalf("table+day filter mismatch: %+v", day.Events)
	}
	table := get("?level=debug&task=" + id + "&table=events")
	if len(table.Events) != 2 {
		t.Fatalf("table filter expected 2 events, got %+v", table.Events)
	}
	onlyDay := get("?level=debug&task=" + id + "&day=2026-01-02")
	if len(onlyDay.Events) != 2 {
		t.Fatalf("day filter expected 2 events, got %+v", onlyDay.Events)
	}
	for _, ev := range onlyDay.Events {
		if ev.Day != "2026-01-02" {
			t.Fatalf("day filter leaked: %+v", ev)
		}
	}
}
