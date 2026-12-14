//go:build e2e22

// Real ClickHouse 22.8 (22.8.5.29) end-to-end verification for APP-22.
//
// It drives the shipped app (app.New → HTTP API → backup/restore services)
// against the reported instance, so the downgrade is exercised by the exact
// code path the desktop UI uses. Run with:
//
//	go test ./internal/app -tags e2e22 -run TestE2E228 -v
//
// The credential comes from the local profile (DPAPI), never from the test.
package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/model"
)

const (
	e2eHost    = "cc-wz92o0vy1382ko7ob.public.clickhouse.ads.aliyuncs.com"
	e2eSource  = "aim"
	e2eTable   = "spider_network_send_msg_old"
	e2eScratch = "boltdump_app22_verify"
	e2eTarget  = "boltdump_app22_verify_r"
)

func TestE2E228DataTimezoneDowngrade(t *testing.T) {
	realConfigDir, err := os.UserConfigDir()
	if err != nil {
		t.Fatal(err)
	}
	realConfig, err := os.ReadFile(filepath.Join(realConfigDir, "BoltDump", "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	var stored Config
	if err := json.Unmarshal(realConfig, &stored); err != nil {
		t.Fatal(err)
	}
	var profile *Profile
	for i := range stored.Profiles {
		if strings.Contains(stored.Profiles[i].Connection.URL, e2eHost) {
			profile = &stored.Profiles[i]
		}
	}
	if profile == nil {
		t.Skip("no local profile for " + e2eHost)
	}
	pass, err := protect(profile.Sealed, true)
	if err != nil {
		t.Fatal(err)
	}
	ch := &chHTTP{url: profile.Connection.URL, user: profile.Connection.Username, password: string(pass)}

	work := t.TempDir()
	appdata := filepath.Join(work, "appdata")
	if err := os.MkdirAll(filepath.Join(appdata, "BoltDump"), 0o755); err != nil {
		t.Fatal(err)
	}
	// The app resolves its config from UserConfigDir; APPDATA isolates this run
	// from the user's live config while keeping the DPAPI-sealed credential.
	if err := os.WriteFile(filepath.Join(appdata, "BoltDump", "config.json"), realConfig, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("APPDATA", appdata)

	application, err := New()
	if err != nil {
		t.Fatal(err)
	}
	address, err := application.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := application.Stop(ctx); err != nil {
			t.Logf("stop: %v", err)
		}
	}()
	api := &apiClient{base: address}

	version, err := ch.scalar("SELECT version()")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("server version(): %s", version)

	for _, stmt := range []string{
		"DROP DATABASE IF EXISTS " + e2eScratch,
		"DROP DATABASE IF EXISTS " + e2eTarget,
		"CREATE DATABASE " + e2eScratch + " ENGINE = Atomic",
		"CREATE DATABASE " + e2eTarget + " ENGINE = Atomic",
		"CREATE TABLE " + e2eScratch + ".tz_probe (id UInt32, dt DateTime, dt64 DateTime64(3)) ENGINE = MergeTree ORDER BY (dt, id)",
		// Shanghai wall clock: 2023-12-13 00:00, 02:59:59, 03:00:00,
		// 23:59:59, and 2023-12-14 00:00 — expressed as exact instants.
		"INSERT INTO " + e2eScratch + ".tz_probe VALUES " +
			"(1, toDateTime(1702396800), toDateTime64(1702396800, 3))," +
			"(2, toDateTime(1702407599), toDateTime64(1702407599.999, 3))," +
			"(3, toDateTime(1702407600), toDateTime64(1702407600, 3))," +
			"(4, toDateTime(1702483199), toDateTime64(1702483199.001, 3))," +
			"(5, toDateTime(1702483200), toDateTime64(1702483200, 3))",
	} {
		if err := ch.exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	defer func() {
		for _, stmt := range []string{"DROP DATABASE IF EXISTS " + e2eScratch, "DROP DATABASE IF EXISTS " + e2eTarget} {
			if err := ch.exec(stmt); err != nil {
				t.Logf("cleanup %s: %v", stmt, err)
			}
		}
	}()

	var cfg struct {
		Profiles []Profile `json:"profiles"`
		Active   string    `json:"active"`
	}
	api.must(t, http.MethodGet, "config", nil, &cfg)
	var known string
	for _, p := range cfg.Profiles {
		if strings.Contains(p.Connection.URL, e2eHost) {
			known = p.ID
		}
	}
	if known == "" {
		t.Fatal("profile missing from the app config")
	}
	var saved struct {
		DataTimezone string `json:"dataTimezone"`
	}
	destination := filepath.Join(work, "backups")
	api.must(t, http.MethodPost, "config", map[string]any{
		"profileId": known,
		"clickhouse": map[string]any{
			"url":      profile.Connection.URL,
			"username": profile.Connection.Username,
			"database": e2eSource,
		},
		"destination":  destination,
		"dataTimezone": "Asia/Shanghai",
	}, &saved)
	t.Logf("dataTimezone=%q", saved.DataTimezone)
	var status struct {
		ResolvedDataTimezone string `json:"resolvedDataTimezone"`
	}
	api.must(t, http.MethodGet, "status", nil, &status)
	t.Logf("resolved data timezone=%q", status.ResolvedDataTimezone)
	if status.ResolvedDataTimezone != "Asia/Shanghai" {
		t.Fatalf("unexpected resolved data timezone: %q", status.ResolvedDataTimezone)
	}

	// --- acceptance 1: the reported failing table, split by day on 22.8 ---
	lo, err := ch.scalar("SELECT toUInt64(toUnixTimestamp(min(created_date))) FROM " + e2eSource + "." + e2eTable)
	if err != nil {
		t.Fatal(err)
	}
	var loEpoch int64
	if _, err := fmt.Sscan(lo, &loEpoch); err != nil {
		t.Fatal(err)
	}
	firstDay := time.Unix(loEpoch-8*3600, 0).UTC().Truncate(24 * time.Hour)
	from, to := firstDay, firstDay.Add(48*time.Hour)
	prod := model.BackupRequest{
		Database:  e2eSource,
		Tables:    []string{e2eTable},
		DateRange: &model.DateRange{Column: "created_date", From: from, To: to},
		Split:     &model.SplitConfig{Enabled: true},
	}
	prodManifest := backupVia(t, api, prod)
	days := 0
	for _, tbl := range prodManifest.Tables {
		if tbl.Status != model.TableCompleted {
			t.Fatalf("%s ended %s: %s", tbl.Name, tbl.Status, tbl.Error)
		}
		for _, slice := range tbl.Slices {
			for _, d := range slice.Days {
				days++
			next := d.Date
			if parsed, err := time.Parse("2006-01-02", d.Date); err == nil {
				next = parsed.AddDate(0, 0, 1).Format("2006-01-02")
			}
			server, err := ch.scalar("SELECT count() FROM " + e2eSource + "." + e2eTable + " WHERE created_date >= toDateTime('" + d.Date + " 00:00:00','Asia/Shanghai') AND created_date < toDateTime('" + next + " 00:00:00','Asia/Shanghai')")
			if err != nil {
				t.Fatal(err)
			}
			if want := fmt.Sprint(d.Rows); server != want {
				t.Fatalf("day %s: server=%s exported=%s", d.Date, server, want)
			}
			t.Logf("prod day %s: rows=%d matches the explicit Asia/Shanghai predicate", d.Date, d.Rows)
			}
		}
	}
	if days == 0 {
		t.Fatal("no day slices produced for the reported table")
	}
	var history struct {
		Backups []model.BackupManifest `json:"backups"`
	}
	api.must(t, http.MethodGet, "history", nil, &history)
	found := false
	for _, b := range history.Backups {
		if b.ID == prodManifest.ID && b.Status == model.BackupCompleted {
			found = true
		}
	}
	if !found {
		t.Fatalf("backup %s is not recorded as completed in history", prodManifest.ID)
	}
	t.Logf("history: backup %s completed (%d day files)", prodManifest.ID, days)

	// --- acceptance 2/3/4: unzoned DateTime day attribution + exact restore ---
	probe := model.BackupRequest{
		Database: e2eScratch,
		Tables:   []string{"tz_probe"},
		DateRange: &model.DateRange{
			Column: "dt",
			// Date labels are UTC midnights mapped into the column zone
			// (Shanghai 2023-12-13 00:00 .. 2023-12-15 00:00).
			From: time.Date(2023, 12, 13, 0, 0, 0, 0, time.UTC),
			To:   time.Date(2023, 12, 15, 0, 0, 0, 0, time.UTC),
		},
		Split: &model.SplitConfig{Enabled: true},
	}
	probeManifest := backupVia(t, api, probe)
	root := filepath.Join(destination, "backups", probeManifest.ID)
	wantIDs := map[string][]int{"2023-12-13": {1, 2, 3, 4}, "2023-12-14": {5}}
	for _, tbl := range probeManifest.Tables {
		for _, slice := range tbl.Slices {
			for _, d := range slice.Days {
			raw, err := os.ReadFile(filepath.Join(root, d.File))
			if err != nil {
				t.Fatal(err)
			}
			var ids []int
			var firstDate, firstDate64 any
			for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
				if line == "" {
					continue
				}
				var row map[string]any
				if err := json.Unmarshal([]byte(line), &row); err != nil {
					t.Fatal(err)
				}
				ids = append(ids, int(row["id"].(float64)))
				if firstDate == nil {
					firstDate, firstDate64 = row["dt"], row["dt64"]
				}
			}
			sort.Ints(ids)
			want, ok := wantIDs[d.Date]
			if !ok {
				t.Fatalf("unexpected day file %s with ids %v", d.Date, ids)
			}
			if fmt.Sprint(ids) != fmt.Sprint(want) {
				t.Fatalf("day %s holds ids %v, want %v", d.Date, ids, want)
			}
			if _, ok := firstDate.(float64); !ok {
				t.Fatalf("day %s DateTime is not epoch under mixed zone: %T", d.Date, firstDate)
			}
			t.Logf("probe day %s: ids=%v dt=%v dt64=%v", d.Date, ids, firstDate, firstDate64)
			}
		}
	}
	restoreTask := restoreVia(t, api, root, e2eTarget)
	if restoreTask.Status != model.RestoreCompleted {
		t.Fatalf("restore ended %s", restoreTask.Status)
	}
	mismatched, err := ch.scalar("SELECT count() FROM (SELECT id, toUnixTimestamp64Milli(dt64) AS a FROM " + e2eScratch + ".tz_probe) s FULL OUTER JOIN (SELECT id, toUnixTimestamp64Milli(dt64) AS b FROM " + e2eTarget + ".tz_probe) t USING id WHERE isNull(s.a) OR isNull(t.b) OR s.a != t.b")
	if err != nil {
		t.Fatal(err)
	}
	sourceRows, err := ch.scalar("SELECT count() FROM " + e2eScratch + ".tz_probe")
	if err != nil {
		t.Fatal(err)
	}
	targetRows, err := ch.scalar("SELECT count() FROM " + e2eTarget + ".tz_probe")
	if err != nil {
		t.Fatal(err)
	}
	if mismatched != "0" || sourceRows != targetRows {
		t.Fatalf("restored values differ: source=%s target=%s mismatched=%s", sourceRows, targetRows, mismatched)
	}
	t.Logf("restore exact: source=%s target=%s mismatched=%s (DateTime64 ms precision preserved)", sourceRows, targetRows, mismatched)

	// --- acceptance 5: one downgrade warning per connection, no spam ---
	var logLines []string
	entries, err := os.ReadDir(filepath.Join(appdata, "BoltDump", "logs"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(appdata, "BoltDump", "logs", e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		logLines = append(logLines, strings.Split(string(data), "\n")...)
	}
	warnings := 0
	for _, line := range logLines {
		if strings.Contains(line, "session_timezone") && strings.Contains(strings.ToLower(line), "warn") {
			warnings++
			t.Logf("LOG %s", line)
		}
	}
	if warnings == 0 {
		t.Fatal("no downgrade warning in the app log")
	}
	if warnings > 3 {
		t.Fatalf("downgrade warning repeated %d times across 3 tasks (%d day files)", warnings, days)
	}
	t.Logf("downgrade warnings: %d for 3 tasks (%d day files for the reported table)", warnings, days)
}

func backupVia(t *testing.T, api *apiClient, req model.BackupRequest) model.BackupManifest {
	t.Helper()
	var manifest model.BackupManifest
	api.must(t, http.MethodPost, "backups", req, &manifest)
	t.Logf("backup %s: status=%s tables=%d", manifest.ID, manifest.Status, len(manifest.Tables))
	return manifest
}

func restoreVia(t *testing.T, api *apiClient, path, target string) model.RestoreTask {
	t.Helper()
	var task model.RestoreTask
	api.must(t, http.MethodPost, "restores", model.RestoreRequest{BackupPath: path, TargetDB: target}, &task)
	t.Logf("restore %s: status=%s", task.ID, task.Status)
	return task
}

type apiClient struct{ base string }

func (a *apiClient) must(t *testing.T, method, route string, body, out any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, a.base+"/api/"+route, reader)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Origin", a.base)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode >= 400 {
		t.Fatalf("%s %s: %s", method, route, payload)
	}
	if out != nil && len(bytes.TrimSpace(payload)) > 0 {
		if err := json.Unmarshal(payload, out); err != nil {
			t.Fatalf("%s %s: %v: %s", method, route, err, payload)
		}
	}
}

type chHTTP struct{ url, user, password string }

func (c *chHTTP) exec(query string) error {
	_, err := c.scalar(query)
	return err
}

func (c *chHTTP) scalar(query string) (string, error) {
	req, err := http.NewRequest(http.MethodPost, c.url+"/", strings.NewReader(query))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	req.SetBasicAuth(c.user, c.password)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("ClickHouse %d: %s", resp.StatusCode, bytes.TrimSpace(payload))
	}
	return strings.TrimSpace(string(payload)), nil
}
