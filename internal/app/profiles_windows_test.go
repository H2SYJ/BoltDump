package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestProfilesAcrossRestart(t *testing.T) {
	t.Setenv("AppData", t.TempDir())
	t.Setenv("BOLTDUMP_PASSWORD", "")
	a, err := New()
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{}
	for _, db := range []string{"alpha", "beta"} {
		db := db
		pwd := "private-" + db
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			u, p, ok := r.BasicAuth()
			if !ok || u != "reader" || p != pwd {
				w.WriteHeader(401)
				return
			}
			if !strings.Contains(r.URL.Query().Get("query"), "'"+db+"'") {
				t.Error("wrong database")
			}
			fmt.Fprintf(w, `{"name":"%s_table"}`, db)
		}))
		defer srv.Close()
		cfg, err := a.changeProfile(a.config(), profileCommand{Action: "save", Name: db, Remember: db == "alpha", Connection: clickhouse.Config{URL: srv.URL, Username: "reader", Password: pwd, Database: db}})
		if err != nil {
			t.Fatal(err)
		}
		ids[db] = cfg.Active
		assertTables(t, a, db, true)
		if db == "alpha" {
			c := a.config()
			c.Schedules = []model.Schedule{{ID: "daily", Backup: model.BackupRequest{ProfileID: c.Active, Database: db}}}
			if err = a.save(c); err != nil {
				t.Fatal(err)
			}
		}
	}
	data, err := os.ReadFile(a.path)
	if err != nil || strings.Contains(string(data), "private-") || strings.Contains(string(data), "clickhouse://") {
		t.Fatal("unsafe configuration", err)
	}
	a, err = New()
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.Schedules[0].Backup.ProfileID != ids["alpha"] {
		t.Fatal("schedule changed source")
	}
	assertTables(t, a, "beta", false)
	if _, err = a.changeProfile(a.config(), profileCommand{Action: "select", ID: ids["alpha"]}); err != nil {
		t.Fatal(err)
	}
	assertTables(t, a, "alpha", true)
	if _, err = a.changeProfile(a.config(), profileCommand{Action: "delete", ID: ids["alpha"]}); err == nil {
		t.Fatal("deleted scheduled profile")
	}
}
func assertTables(t *testing.T, a *App, db string, ok bool) {
	t.Helper()
	cfg := a.cfg.sanitized(true)
	body, _ := json.Marshal(cfg.ClickHouse)
	req := httptest.NewRequest("POST", "/api/tables", strings.NewReader(string(body)))
	w := httptest.NewRecorder()
	a.api(w, req)
	if ok && (w.Code != 200 || !strings.Contains(w.Body.String(), db+"_table")) || !ok && w.Code == 200 {
		t.Fatal(w.Code, w.Body.String())
	}
}

// 操作日志改走分级日志文件：error 原文（含长信息）进入日志文件，但
// 密码 / token 等凭据必须被 SafeReason 脱敏，且 events.json 不再写入。
func TestJournalLogFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("APPDATA", dir)
	a, err := New()
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("x", 2048)
	a.journal.record("连接", errors.New(long+" clickhouse://test:private@localhost/db token=private"))
	a.journal.record("配置", nil)
	entries := a.journal.list()
	if len(entries) != 2 || entries[0].Category != "连接" || entries[1].Message != "成功" {
		t.Fatalf("journal entries: %+v", entries)
	}
	logsDir := filepath.Join(dir, "BoltDump", "logs")
	files, err := os.ReadDir(logsDir)
	if err != nil || len(files) != 1 || !strings.HasPrefix(files[0].Name(), "boltdump-") {
		t.Fatalf("log file: %v %v", files, err)
	}
	data, err := os.ReadFile(filepath.Join(logsDir, files[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	text := string(data)
	if !strings.Contains(text, long) || !strings.Contains(text, "error | 连接") {
		t.Fatal("lost error detail or wrong format")
	}
	if strings.Contains(text, "private") || strings.Contains(text, "private") {
		t.Fatal("credentials leaked into log file")
	}
	if _, err := os.Stat(filepath.Join(dir, "BoltDump", "events.json")); !os.IsNotExist(err) {
		t.Fatal("events.json must not be written anymore")
	}
	w := httptest.NewRecorder()
	a.api(w, httptest.NewRequest("GET", "/api/logs?level=info&limit=50", nil))
	if w.Code != 200 {
		t.Fatalf("logs api: %d %s", w.Code, w.Body.String())
	}
	var page struct {
		Events []struct {
			Level, Category, Message string
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Events) == 0 || page.Events[0].Level == "debug" {
		t.Fatalf("info page must not expose debug rows: %+v", page.Events)
	}
	found := false
	for _, e := range page.Events {
		if e.Message == "成功" {
			found = true
		}
	}
	if !found {
		t.Fatal("recorded info entry missing from logs api")
	}
}
func TestLegacyScheduleMigration(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("APPDATA", dir)
	before := Config{ClickHouse: clickhouse.Config{URL: "https://example.invalid:8443", Username: "reader", Database: "old_db"}, Destination: dir, Schedules: []model.Schedule{{ID: "s1", Backup: model.BackupRequest{Database: "old_db", Destination: dir}}}}
	if e := storage.AtomicWriteJSON(filepath.Join(dir, "BoltDump", "config.json"), before); e != nil {
		t.Fatal(e)
	}
	a, e := New()
	if e != nil {
		t.Fatal(e)
	}
	p, ok := a.cfg.profile(a.cfg.Active)
	if !ok || !reflect.DeepEqual(p.Connection, before.ClickHouse) || a.cfg.Destination != dir || a.cfg.Schedules[0].Backup.ProfileID != p.ID {
		t.Fatal("legacy settings not preserved")
	}
}
func TestExplicitTLSNoFallback(t *testing.T) {
	calls := 0
	s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls++ }))
	defer s.Close()
	cl, e := clickhouse.NewClient(clickhouse.Config{URL: strings.Replace(s.URL, "http:", "https:", 1)})
	if e != nil {
		t.Fatal(e)
	}
	_, e = cl.ListTables(context.Background(), "default")
	if e == nil || calls != 0 || !strings.Contains(e.Error(), "协议") {
		t.Fatal(calls, e)
	}
}
