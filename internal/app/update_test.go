package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestVersionPolicyAndChecksumParsing(t *testing.T) {
	cases := []struct {
		current, latest string
		want            bool
	}{
		{"dev", "v0.1.0", true},
		{"v0.1.0", "v0.1.0", false},
		{"v0.1.0", "v0.1.1", true},
		{"v0.1.9", "v0.1.10", true},
		{"v0.2.0", "v0.1.9", false},
		{"v1.0.0", "v0.9.9", false},
		{"v0.1.0", "v0.1.0-rc.1", false},
		{"v0.1.0", "not-a-version", false},
	}
	for _, tc := range cases {
		if got := isNewerVersion(tc.current, tc.latest); got != tc.want {
			t.Errorf("isNewerVersion(%q,%q)=%v want %v", tc.current, tc.latest, got, tc.want)
		}
	}
	if isFormalVersion("dev") || !isFormalVersion("v0.1.0") {
		t.Fatal("formal version detection mismatch")
	}
	sum := strings.Repeat("a", 64)
	got, err := parseChecksum([]byte(sum+"  boltdump.exe\n"), "boltdump.exe")
	if err != nil || got != sum {
		t.Fatalf("parseChecksum standard = %q, %v", got, err)
	}
	got, err = parseChecksum([]byte(strings.ToUpper(sum)+" *boltdump.exe\r\n"), "boltdump.exe")
	if err != nil || got != sum {
		t.Fatalf("parseChecksum uppercase = %q, %v", got, err)
	}
	if _, err := parseChecksum([]byte("deadbeef  other.exe\n"), "boltdump.exe"); err == nil {
		t.Fatal("expected missing checksum error")
	}
}

type fakeReleaseServer struct {
	mu             sync.Mutex
	tag            string
	exe            []byte
	checksum       string
	advertisedSize int64
	releaseStatus  int
	releaseHits    int
	exeHits        int
	checksumHits   int
}

func newFakeReleaseServer(t *testing.T, tag string, exe []byte) (*fakeReleaseServer, *httptest.Server) {
	t.Helper()
	sum := sha256.Sum256(exe)
	f := &fakeReleaseServer{
		tag:            tag,
		exe:            exe,
		checksum:       hex.EncodeToString(sum[:]) + "  boltdump.exe\n",
		advertisedSize: int64(len(exe)),
		releaseStatus:  http.StatusOK,
	}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeReleaseServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	tag := f.tag
	exe := append([]byte(nil), f.exe...)
	checksum := f.checksum
	size := f.advertisedSize
	status := f.releaseStatus
	switch r.URL.Path {
	case "/repos/o/r/releases/latest":
		f.releaseHits++
	case "/downloads/boltdump.exe":
		f.exeHits++
	case "/downloads/SHA256SUMS":
		f.checksumHits++
	}
	f.mu.Unlock()

	switch r.URL.Path {
	case "/repos/o/r/releases/latest":
		if status != http.StatusOK {
			http.Error(w, "upstream failed", status)
			return
		}
		base := "http://" + r.Host
		body, _ := json.Marshal(githubRelease{
			TagName: tag,
			Body:    "release notes for " + tag,
			HTMLURL: "https://example.invalid/releases/" + tag,
			Assets: []githubAsset{
				{Name: "boltdump.exe", BrowserDownloadURL: base + "/downloads/boltdump.exe", Size: size},
				{Name: "SHA256SUMS", BrowserDownloadURL: base + "/downloads/SHA256SUMS", Size: int64(len(checksum))},
			},
		})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	case "/downloads/boltdump.exe":
		_, _ = w.Write(exe)
	case "/downloads/SHA256SUMS":
		_, _ = w.Write([]byte(checksum))
	default:
		http.NotFound(w, r)
	}
}

func (f *fakeReleaseServer) set(fn func(*fakeReleaseServer)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeReleaseServer) counts() (release, exe, checksum int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.releaseHits, f.exeHits, f.checksumHits
}

func waitUpdatePhase(t *testing.T, m *updateManager, want string) UpdateState {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := m.snapshot()
		if st.Phase == want {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("update phase = %q, want %q (state=%+v)", m.snapshot().Phase, want, m.snapshot())
	return UpdateState{}
}

func TestUpdateManualCheckAndDailySilentThrottle(t *testing.T) {
	f, srv := newFakeReleaseServer(t, "v0.1.2", []byte("new"))
	dir := t.TempDir()
	var now = time.Date(2026, 12, 21, 9, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	newManager := func() *updateManager {
		m := newUpdateManager(dir)
		m.setVersion("v0.1.0")
		m.setRepository("o/r")
		m.apiBase = srv.URL
		m.now = nowFn
		return m
	}
	m := newManager()
	ctx := context.Background()

	st, err := m.checkManual(ctx)
	if err != nil {
		t.Fatalf("manual check: %v", err)
	}
	if st.Phase != UpdatePhaseAvailable || !st.HasUpdate || st.LatestVersion != "v0.1.2" || st.LatestNotes == "" || st.LastChecked == "" {
		t.Fatalf("unexpected manual check state: %+v", st)
	}
	if rel, _, _ := f.counts(); rel != 1 {
		t.Fatalf("release hits = %d want 1", rel)
	}

	m.maybeAutoCheck(ctx)
	if rel, _, _ := f.counts(); rel != 1 {
		t.Fatalf("auto check inside 24h should be skipped, hits=%d", rel)
	}
	now = now.Add(23 * time.Hour)
	m.maybeAutoCheck(ctx)
	if rel, _, _ := f.counts(); rel != 1 {
		t.Fatalf("auto check at 23h should be skipped, hits=%d", rel)
	}
	now = now.Add(2 * time.Hour)
	f.set(func(s *fakeReleaseServer) { s.tag = "v0.1.0" })
	m.maybeAutoCheck(ctx)
	if rel, _, _ := f.counts(); rel != 2 {
		t.Fatalf("auto check after 24h should run, hits=%d", rel)
	}
	st = m.snapshot()
	if st.Phase != UpdatePhaseUpToDate || st.HasUpdate || st.Error != "" {
		t.Fatalf("unexpected up-to-date state: %+v", st)
	}

	// A fresh process on the same data directory must remember the timestamp.
	m2 := newManager()
	m2.maybeAutoCheck(ctx)
	if rel, _, _ := f.counts(); rel != 2 {
		t.Fatalf("persisted daily timestamp not honored, hits=%d", rel)
	}
	now = now.Add(25 * time.Hour)
	f.set(func(s *fakeReleaseServer) { s.releaseStatus = http.StatusInternalServerError })
	m2.maybeAutoCheck(ctx)
	if rel, _, _ := f.counts(); rel != 3 {
		t.Fatalf("auto check should retry after window, hits=%d", rel)
	}
	st = m2.snapshot()
	if st.Phase == UpdatePhaseError || st.Error != "" {
		t.Fatalf("automatic check failure must stay silent: %+v", st)
	}
	if _, err := m2.checkManual(ctx); err == nil || !strings.Contains(err.Error(), "检查更新失败") || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("manual failure should be explicit, err=%v", err)
	}
	st = m2.snapshot()
	if st.Phase != UpdatePhaseError || !strings.Contains(st.Error, "HTTP 500") {
		t.Fatalf("manual failure state = %+v", st)
	}
}

func TestUpdateDownloadVerifyProgressAndInstallReady(t *testing.T) {
	exe := []byte("new-boltdump-binary-content")
	f, srv := newFakeReleaseServer(t, "v0.1.1", exe)
	m := newUpdateManager(t.TempDir())
	m.setVersion("v0.1.0")
	m.setRepository("o/r")
	m.apiBase = srv.URL
	ctx := context.Background()
	if _, err := m.checkManual(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := m.startDownload(); err != nil {
		t.Fatal(err)
	}
	st := waitUpdatePhase(t, m, UpdatePhaseReady)
	if !st.Prepared || !st.HasUpdate || st.Progress == nil || st.Progress.Percent != 100 || st.Progress.Downloaded != int64(len(exe)) {
		t.Fatalf("unexpected ready state: %+v", st)
	}
	readyPath := filepath.Join(m.dataDir, "updates", "v0.1.1", "boltdump.exe")
	got, err := os.ReadFile(readyPath)
	if err != nil || string(got) != string(exe) {
		t.Fatalf("staged exe = %q, err=%v", got, err)
	}
	if _, err := os.Stat(readyPath + ".part"); !os.IsNotExist(err) {
		t.Fatalf("part file should be cleaned up, err=%v", err)
	}
	if rel, exeHits, sumHits := f.counts(); rel != 1 || exeHits != 1 || sumHits != 1 {
		t.Fatalf("download counts = %d/%d/%d", rel, exeHits, sumHits)
	}
	// Re-downloading an already prepared version is an idempotent no-op.
	if _, err := m.startDownload(); err != nil {
		t.Fatal(err)
	}
	if _, exeHits, _ := f.counts(); exeHits != 1 {
		t.Fatalf("prepared update should not download twice, hits=%d", exeHits)
	}
}

func TestUpdateDownloadRejectsChecksumMismatch(t *testing.T) {
	exe := []byte("tampered-update-binary")
	f, srv := newFakeReleaseServer(t, "v0.1.1", exe)
	f.set(func(s *fakeReleaseServer) { s.checksum = strings.Repeat("0", 64) + "  boltdump.exe\n" })
	m := newUpdateManager(t.TempDir())
	m.setVersion("v0.1.0")
	m.setRepository("o/r")
	m.apiBase = srv.URL
	ctx := context.Background()
	if _, err := m.checkManual(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := m.startDownload(); err != nil {
		t.Fatal(err)
	}
	st := waitUpdatePhase(t, m, UpdatePhaseError)
	if !strings.Contains(st.Error, "校验失败") || !strings.Contains(st.Error, "SHA-256") {
		t.Fatalf("mismatch error = %q", st.Error)
	}
	if st.Prepared || st.HasUpdate == false {
		t.Fatalf("mismatch state = %+v", st)
	}
	dir := filepath.Join(m.dataDir, "updates", "v0.1.1")
	for _, name := range []string{"boltdump.exe", "boltdump.exe.part"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("%s should not remain after checksum failure, err=%v", name, err)
		}
	}
}

func TestUpdateDownloadRejectsIncompletePackage(t *testing.T) {
	exe := []byte("truncated-update")
	f, srv := newFakeReleaseServer(t, "v0.1.1", exe)
	f.set(func(s *fakeReleaseServer) { s.advertisedSize = int64(len(exe) + 100) })
	m := newUpdateManager(t.TempDir())
	m.setVersion("v0.1.0")
	m.setRepository("o/r")
	m.apiBase = srv.URL
	if _, err := m.checkManual(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := m.startDownload(); err != nil {
		t.Fatal(err)
	}
	st := waitUpdatePhase(t, m, UpdatePhaseError)
	if !strings.Contains(st.Error, "不完整") {
		t.Fatalf("incomplete error = %q", st.Error)
	}
	if st.Prepared {
		t.Fatalf("incomplete package marked prepared: %+v", st)
	}
}

func prepareTestUpdate(t *testing.T, a *App, content string, badHash bool) string {
	t.Helper()
	dir := t.TempDir()
	staged := filepath.Join(dir, "boltdump.exe")
	if err := os.WriteFile(staged, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(content))
	hash := hex.EncodeToString(sum[:])
	if badHash {
		hash = strings.Repeat("0", 64)
	}
	m := a.updates
	m.mu.Lock()
	m.version = "v0.1.0"
	m.state = UpdateState{
		Phase:          UpdatePhaseReady,
		CurrentVersion: "v0.1.0",
		LatestVersion:  "v0.1.1",
		HasUpdate:      true,
		Prepared:       true,
	}
	m.latest = &updateRelease{Tag: "v0.1.1"}
	m.prepared = &preparedUpdate{Version: "v0.1.1", Path: staged, SHA256: hash}
	m.mu.Unlock()
	return staged
}

func TestUpdateInstallBlockedByRunningTask(t *testing.T) {
	a := &App{updates: newUpdateManager(t.TempDir())}
	staged := prepareTestUpdate(t, a, "new", false)
	calls := 0
	a.updates.exePath = func() (string, error) { return `C:\fake\boltdump.exe`, nil }
	a.updates.replace = func(string, string, int, func(string, int) error) error {
		calls++
		return nil
	}
	a.tasks = []*runningTask{{}}
	if _, err := a.installUpdate(); err == nil || !strings.Contains(err.Error(), "任务正在运行") {
		t.Fatalf("install should be blocked by task, err=%v", err)
	}
	if calls != 0 || a.replacing {
		t.Fatalf("replace called=%d replacing=%v", calls, a.replacing)
	}
	if st := a.updates.snapshot(); st.Phase != UpdatePhaseReady || !st.Prepared {
		t.Fatalf("blocked install must keep prepared state: %+v", st)
	}
	if _, err := os.Stat(staged); err != nil {
		t.Fatalf("staged file must be untouched: %v", err)
	}
}

func TestUpdateInstallRequiresPreparedAndValidHash(t *testing.T) {
	a := &App{updates: newUpdateManager(t.TempDir())}
	calls := 0
	a.updates.exePath = func() (string, error) { return `C:\fake\boltdump.exe`, nil }
	a.updates.replace = func(string, string, int, func(string, int) error) error {
		calls++
		return nil
	}
	if _, err := a.installUpdate(); err == nil || !strings.Contains(err.Error(), "没有已校验的更新") {
		t.Fatalf("expected missing prepared error, err=%v", err)
	}
	prepareTestUpdate(t, a, "new", true)
	if _, err := a.installUpdate(); err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("expected hash mismatch error, err=%v", err)
	}
	if calls != 0 || a.replacing {
		t.Fatalf("replace called=%d replacing=%v", calls, a.replacing)
	}
	if st := a.updates.snapshot(); st.Phase != UpdatePhaseError || st.Prepared {
		t.Fatalf("hash failure state = %+v", st)
	}
}

func TestUpdateInstallSuccessQuitsAndFencesNewTasks(t *testing.T) {
	a := &App{updates: newUpdateManager(t.TempDir())}
	staged := prepareTestUpdate(t, a, "new", false)
	var gotExe, gotStaged string
	a.updates.exePath = func() (string, error) { return `C:\fake\boltdump.exe`, nil }
	a.updates.processID = func() int { return 4242 }
	a.updates.replace = func(exePath, stagedPath string, oldPID int, spawn func(string, int) error) error {
		gotExe, gotStaged = exePath, stagedPath
		if oldPID != 4242 {
			return fmt.Errorf("oldPID=%d", oldPID)
		}
		if spawn == nil {
			return errors.New("missing spawn")
		}
		return nil
	}
	quit := make(chan struct{}, 1)
	a.SetQuit(func() { quit <- struct{}{} })
	st, err := a.installUpdate()
	if err != nil {
		t.Fatal(err)
	}
	if st.Phase != UpdatePhaseInstalling {
		t.Fatalf("phase = %q", st.Phase)
	}
	if gotExe != `C:\fake\boltdump.exe` || gotStaged != staged {
		t.Fatalf("replace args exe=%q staged=%q", gotExe, gotStaged)
	}
	if !a.replacing {
		t.Fatal("replacing flag should stay set until process exit")
	}
	if _, _, err := a.beginTask(taskView{Version: "v-new"}); err == nil || !strings.Contains(err.Error(), "正在安装更新") {
		t.Fatalf("new task should be fenced during install, err=%v", err)
	}
	select {
	case <-quit:
	case <-time.After(2 * time.Second):
		t.Fatal("install did not request app quit")
	}

	b := &App{updates: newUpdateManager(t.TempDir())}
	prepareTestUpdate(t, b, "new", false)
	b.updates.exePath = func() (string, error) { return `C:\fake\boltdump.exe`, nil }
	b.updates.replace = func(string, string, int, func(string, int) error) error {
		return errors.New("replace failed")
	}
	if _, err := b.installUpdate(); err == nil || !strings.Contains(err.Error(), "replace failed") {
		t.Fatalf("expected replace failure, err=%v", err)
	}
	if b.replacing {
		t.Fatal("failed install must clear replacing flag")
	}
	st = b.updates.snapshot()
	if st.Phase != UpdatePhaseError || !strings.Contains(st.Error, "replace failed") || !st.HasUpdate {
		t.Fatalf("failed install state = %+v", st)
	}
}
