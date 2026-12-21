package app

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
)

func newTestApp(t *testing.T) *App {
	t.Helper()
	t.Setenv("APPDATA", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	a, err := New()
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestParallelTaskIDsAndVersionIsolation(t *testing.T) {
	a := newTestApp(t)
	ctx1, end1, err := a.beginTask(taskView{Kind: "backup", Source: "手动备份", Version: "backup-1", Scope: "db"})
	if err != nil {
		t.Fatal(err)
	}
	defer end1()
	ctx2, end2, err := a.beginTask(taskView{Kind: "backup", Source: "定时规则 · 夜间", Version: "backup-2", Scope: "db"})
	if err != nil {
		t.Fatal(err)
	}
	defer end2()
	// Same version (even different case) must not start a second instance.
	if _, _, err := a.beginTask(taskView{Kind: "backup", Source: "手动续接", Version: "BACKUP-1"}); err == nil || !strings.Contains(err.Error(), "已在运行") {
		t.Fatalf("duplicate version must be refused, got %v", err)
	}
	views := a.snapshots()
	if len(views) != 2 || views[0].ID == views[1].ID {
		t.Fatalf("each task needs its own execution ID: %+v", views)
	}
	// Stopping one task by ID must not cancel the other, and a wrong ID or
	// version must not stop anything.
	if stopped, _ := a.cancelTask(views[0].ID, "wrong-version"); stopped.Kind != "" {
		t.Fatal("wrong version must not stop a task")
	}
	if stopped, _ := a.cancelTask("some-other-id", views[0].Version); stopped.Kind != "" {
		t.Fatal("wrong id must not stop a task")
	}
	if ctx1.Err() != nil || ctx2.Err() != nil {
		t.Fatal("wrong id/version must not cancel any task")
	}
	stopped, first := a.cancelTask(views[0].ID, views[0].Version)
	if stopped.Kind == "" || !first || !errors.Is(context.Cause(ctx1), model.ErrManuallyStopped) || ctx2.Err() != nil {
		t.Fatalf("first cancel must hit only task 1: cause1=%v err2=%v", context.Cause(ctx1), ctx2.Err())
	}
	if _, again := a.cancelTask(views[0].ID, views[0].Version); again {
		t.Fatal("repeated cancel must be idempotent without re-journaling")
	}
	// Canceling the first task left the second live with its own cause.
	if _, first := a.cancelTask(views[1].ID, views[1].Version); !first || !errors.Is(context.Cause(ctx2), model.ErrManuallyStopped) {
		t.Fatal("second task must be canceled independently")
	}
}

func TestCancelAPIRoutesByIDVersionAndIgnoresUnknown(t *testing.T) {
	a := newTestApp(t)
	_, end1, err := a.beginTask(taskView{Kind: "backup", Source: "手动备份", Version: "backup-a"})
	if err != nil {
		t.Fatal(err)
	}
	defer end1()
	_, end2, err := a.beginTask(taskView{Kind: "restore", Source: "手动恢复", Version: "restore-b"})
	if err != nil {
		t.Fatal(err)
	}
	defer end2()
	views := a.snapshots()
	// Empty id with two tasks must never guess and stop one.
	post := func(body string) map[string]any {
		w := httptest.NewRecorder()
		a.api(w, httptest.NewRequest("POST", "/api/tasks/cancel", strings.NewReader(body)))
		if w.Code != 200 {
			t.Fatalf("cancel status=%d body=%s", w.Code, w.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if out := post(`{}`); out["stopped"] != false {
		t.Fatalf("empty id must stop nothing when multiple tasks run: %+v", out)
	}
	if len(a.journal.list()) != 0 {
		t.Fatalf("no-op cancel must not journal: %+v", a.journal.list())
	}
	out := post(`{"id":"` + views[1].ID + `","version":"restore-b"}`)
	if out["stopped"] != true || out["id"] != views[1].ID || out["kind"] != "restore" {
		t.Fatalf("expected restore task stopped by exact id: %+v", out)
	}
	// Wrong version for the remaining task must not stop it.
	if out := post(`{"id":"` + views[0].ID + `","version":"nope"}`); out["stopped"] != false {
		t.Fatalf("wrong version must not stop: %+v", out)
	}
	if out := post(`{"id":"` + views[0].ID + `","version":"backup-a"}`); out["stopped"] != true {
		t.Fatalf("exact id/version must stop: %+v", out)
	}
	entries := a.journal.list()
	if len(entries) != 2 {
		t.Fatalf("expected one journal entry for each task's first stop, got %+v", entries)
	}
}

func TestStatusListsParallelTasks(t *testing.T) {
	a := newTestApp(t)
	_, end1, _ := a.beginTask(taskView{Kind: "backup", Source: "手动备份", Version: "backup-1", Progress: "1/3 · events", Scope: "db"})
	defer end1()
	_, end2, _ := a.beginTask(taskView{Kind: "restore", Source: "手动恢复", Version: "restore-2", Progress: "预检中", Scope: "target"})
	defer end2()
	w := httptest.NewRecorder()
	a.api(w, httptest.NewRequest("GET", "/api/status", nil))
	if w.Code != 200 {
		t.Fatalf("status=%d %s", w.Code, w.Body.String())
	}
	var resp struct {
		Busy  bool       `json:"busy"`
		Tasks []taskView `json:"tasks"`
		Task  *taskView  `json:"task"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.Busy || len(resp.Tasks) != 2 || resp.Task == nil || resp.Task.ID != resp.Tasks[0].ID {
		t.Fatalf("status must expose every running task: %+v", resp)
	}
	if resp.Tasks[0].Version != "backup-1" || resp.Tasks[1].Version != "restore-2" {
		t.Fatalf("task versions missing from status: %+v", resp.Tasks)
	}
}

// /api/logs?task=ID isolates one execution's export/verify/retry/gap/stop
// timeline while the unfiltered endpoint remains the global view.
func TestLogsAPIFiltersByTaskID(t *testing.T) {
	a := newTestApp(t)
	_, end1, err := a.beginTask(taskView{Kind: "backup", Source: "手动备份", Version: "v-bk", Scope: "default"})
	if err != nil {
		t.Fatal(err)
	}
	defer end1()
	_, end2, err := a.beginTask(taskView{Kind: "restore", Source: "手动恢复", Version: "v-rs", Scope: "target"})
	if err != nil {
		t.Fatal(err)
	}
	defer end2()
	views := a.snapshots()
	var backupID, restoreID string
	for _, v := range views {
		switch v.Kind {
		case "backup":
			backupID = v.ID
		case "restore":
			restoreID = v.ID
		}
	}
	if backupID == "" || restoreID == "" || backupID == restoreID {
		t.Fatalf("expected two distinct task ids: %+v", views)
	}
	logging.Default().WithTask(backupID).Warnf("备份", "任务 %s · events 整表 · 2026-01-01 至 2026-01-04（不含） · unexpected EOF · 已尝试 1 次，等待 5s，下次重试 2026-01-01T00:00:05Z（第 1/3 次重试）", backupID)
	logging.Default().WithTask(restoreID).Errorf("恢复", "恢复失败（任务 %s）表 events：boom", restoreID)

	// Stop the backup task: its manual-stop journal entry must carry that task id too.
	w := httptest.NewRecorder()
	a.api(w, httptest.NewRequest("POST", "/api/tasks/cancel", strings.NewReader(`{"id":"`+backupID+`","version":"v-bk"}`)))
	if w.Code != 200 {
		t.Fatalf("cancel status=%d %s", w.Code, w.Body.String())
	}

	getLogs := func(query string) logging.Page {
		w := httptest.NewRecorder()
		a.api(w, httptest.NewRequest("GET", "/api/logs"+query, nil))
		if w.Code != 200 {
			t.Fatalf("logs%s status=%d %s", query, w.Code, w.Body.String())
		}
		var page logging.Page
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		return page
	}

	page := getLogs("?level=debug&task=" + backupID)
	if len(page.Events) == 0 {
		t.Fatal("task-filtered log page is empty")
	}
	var sawStart, sawRetry, sawStop bool
	for _, ev := range page.Events {
		if ev.Task != backupID {
			t.Fatalf("task filter leaked %q event: %+v", ev.Task, ev)
		}
		if strings.Contains(ev.Message, "手动备份") && strings.Contains(ev.Message, "#"+backupID) {
			sawStart = true
		}
		if strings.Contains(ev.Message, "整表 · 2026-01-01 至 2026-01-04（不含）") && strings.Contains(ev.Message, "第 1/3 次重试") {
			sawRetry = true
		}
		if strings.Contains(ev.Module, "备份 · 用户手动停止") {
			sawStop = true
		}
	}
	if !sawStart || !sawRetry || !sawStop {
		t.Fatalf("task log view missing entries: start=%v retry=%v stop=%v events=%+v", sawStart, sawRetry, sawStop, page.Events)
	}
	if again := getLogs("?level=debug&task=%23" + backupID); len(again.Events) != len(page.Events) {
		t.Fatalf("task filter must normalize leading #: %d vs %d", len(again.Events), len(page.Events))
	}

	restorePage := getLogs("?level=debug&task=" + restoreID)
	for _, ev := range restorePage.Events {
		if ev.Task != restoreID {
			t.Fatalf("restore task filter leaked %q event: %+v", ev.Task, ev)
		}
		if strings.Contains(ev.Message, "events 整表") {
			t.Fatalf("backup task event leaked into restore task view: %+v", ev)
		}
	}
	foundRestore := false
	for _, ev := range restorePage.Events {
		if strings.Contains(ev.Message, "boom") {
			foundRestore = true
		}
	}
	if !foundRestore {
		t.Fatalf("restore task log missing its error: %+v", restorePage.Events)
	}

	global := getLogs("?level=debug")
	var sawBackup, sawRestore bool
	for _, ev := range global.Events {
		if strings.Contains(ev.Message, "events 整表") {
			sawBackup = true
		}
		if strings.Contains(ev.Message, "boom") {
			sawRestore = true
		}
	}
	if !sawBackup || !sawRestore {
		t.Fatalf("global log view must keep all tasks: backup=%v restore=%v events=%+v", sawBackup, sawRestore, global.Events)
	}
}

func TestServicesShareOneTaskGuard(t *testing.T) {
	a := newTestApp(t)
	b, r, err := a.services()
	if err != nil {
		t.Fatal(err)
	}
	if b.Guard == nil || r.Guard == nil || b.Guard != r.Guard || b.Guard != &a.guard {
		t.Fatal("backup and restore services must share the app's table guard")
	}
}

func TestEmbeddedWebParallelTaskUIElements(t *testing.T) {
	html, err := pages.ReadFile("web/index.html")
	if err != nil {
		t.Fatal(err)
	}
	js, err := pages.ReadFile("web/dashboard.js")
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{`id="taskList"`, `并行任务与校验进度`} {
		if !strings.Contains(string(html), token) {
			t.Fatalf("index.html missing %q", token)
		}
	}
	for _, token := range []string{`renderTaskCard`, `仅停止 #`, `重试等待中`, `已有缺口 · 继续导出`, `已结束 · 有缺口`, `state.stopLock`, `api('tasks/cancel',{id:live.id,version:live.version})`} {
		if !strings.Contains(string(js), token) {
			t.Fatalf("dashboard.js missing %q", token)
		}
	}
}
