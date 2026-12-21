package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/H2SYJ/BoltDump/internal/logging"
)

const (
	defaultUpdateRepository = "H2SYJ/BoltDump"
	defaultGitHubAPIBase    = "https://api.github.com"
	updateCheckInterval     = 24 * time.Hour
)

const (
	UpdatePhaseIdle        = "idle"
	UpdatePhaseChecking    = "checking"
	UpdatePhaseAvailable   = "available"
	UpdatePhaseDownloading = "downloading"
	UpdatePhaseVerifying   = "verifying"
	UpdatePhaseReady       = "ready"
	UpdatePhaseInstalling  = "installing"
	UpdatePhaseUpToDate    = "up-to-date"
	UpdatePhaseError       = "error"
)

// UpdateProgress is intentionally byte based: the dashboard can render a
// determinate bar while the response size is known and still show progress
// text when GitHub omits it.
type UpdateProgress struct {
	Downloaded int64 `json:"downloaded"`
	Total      int64 `json:"total"`
	Percent    int   `json:"percent"`
}

type UpdateState struct {
	Phase          string          `json:"phase"`
	CurrentVersion string          `json:"currentVersion"`
	Dev            bool            `json:"dev"`
	LatestVersion  string          `json:"latestVersion,omitempty"`
	LatestNotes    string          `json:"latestNotes,omitempty"`
	LatestURL      string          `json:"latestUrl,omitempty"`
	HasUpdate      bool            `json:"hasUpdate"`
	Prepared       bool            `json:"prepared"`
	Message        string          `json:"message,omitempty"`
	Error          string          `json:"error,omitempty"`
	Progress       *UpdateProgress `json:"progress,omitempty"`
	LastChecked    string          `json:"lastChecked,omitempty"`
}

type updateAsset struct {
	Name string
	URL  string
	Size int64
}

type updateRelease struct {
	Tag      string
	Notes    string
	URL      string
	Exe      updateAsset
	Checksum updateAsset
}

type preparedUpdate struct {
	Version string
	Path    string
	SHA256  string
}

type updateManager struct {
	mu      sync.Mutex
	checkMu sync.Mutex

	state       UpdateState
	latest      *updateRelease
	prepared    *preparedUpdate
	lastChecked time.Time

	version    string
	repository string
	apiBase    string
	client     *http.Client
	now        func() time.Time
	dataDir    string
	baseCtx    context.Context

	exePath   func() (string, error)
	processID func() int
	replace   func(exePath, stagedPath string, oldPID int, spawn func(string, int) error) error
	spawn     func(string, int) error
}

type githubRelease struct {
	TagName    string        `json:"tag_name"`
	Name       string        `json:"name"`
	Body       string        `json:"body"`
	HTMLURL    string        `json:"html_url"`
	Draft      bool          `json:"draft"`
	Prerelease bool          `json:"prerelease"`
	Assets     []githubAsset `json:"assets"`
}

type githubAsset struct {
	Name               string `json:"name"`
	BrowserDownloadURL string `json:"browser_download_url"`
	Size               int64  `json:"size"`
}

func newUpdateManager(dataDir string) *updateManager {
	m := &updateManager{
		state: UpdateState{
			Phase:          UpdatePhaseIdle,
			CurrentVersion: "dev",
			Dev:            true,
		},
		version:    "dev",
		repository: defaultUpdateRepository,
		apiBase:    defaultGitHubAPIBase,
		client:     &http.Client{Timeout: 30 * time.Second},
		now:        time.Now,
		dataDir:    dataDir,
		exePath:    defaultExecutablePath,
		processID:  os.Getpid,
		replace:    defaultReplaceExecutable,
		spawn:      defaultSpawnNewProcess,
	}
	m.loadLastChecked()
	return m
}

func (m *updateManager) setVersion(v string) {
	v = strings.TrimSpace(v)
	if v == "" {
		v = "dev"
	}
	m.mu.Lock()
	m.version = v
	m.state.CurrentVersion = v
	m.state.Dev = !isFormalVersion(v)
	m.mu.Unlock()
}

func (m *updateManager) setRepository(repo string) {
	repo = strings.Trim(strings.TrimSpace(repo), "/")
	if repo == "" {
		return
	}
	m.mu.Lock()
	m.repository = repo
	m.mu.Unlock()
}

func (m *updateManager) snapshot() UpdateState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLocked()
}

func (m *updateManager) snapshotLocked() UpdateState {
	s := m.state
	s.CurrentVersion = m.version
	s.Dev = !isFormalVersion(m.version)
	if m.state.Progress != nil {
		p := *m.state.Progress
		s.Progress = &p
	}
	if !m.lastChecked.IsZero() {
		s.LastChecked = m.lastChecked.Format(time.RFC3339)
	}
	return s
}

func (m *updateManager) checkTimeoutContext() (context.Context, context.CancelFunc) {
	base := m.baseCtx
	if base == nil {
		base = context.Background()
	}
	if err := base.Err(); err != nil {
		return context.WithCancel(base)
	}
	return context.WithTimeout(base, 30*time.Second)
}

func (m *updateManager) logf(level logging.Level, format string, args ...any) {
	logger := logging.Default()
	if logger == nil {
		return
	}
	message := fmt.Sprintf(format, args...)
	switch level {
	case logging.Warn:
		logger.Warnf("更新", "%s", message)
	case logging.Error:
		logger.Errorf("更新", "%s", message)
	default:
		logger.Infof("更新", "%s", message)
	}
}

// checkManual is the settings-page button: every network or validation error
// is surfaced to the caller.
func (m *updateManager) checkManual(ctx context.Context) (UpdateState, error) {
	return m.check(ctx, true)
}

// maybeAutoCheck performs at most one silent startup check in a rolling 24h
// window. The attempt timestamp is persisted even when the request fails so
// an offline machine does not retry GitHub on every launch.
func (m *updateManager) maybeAutoCheck(ctx context.Context) {
	now := m.now()
	m.mu.Lock()
	if !m.lastChecked.IsZero() && now.Before(m.lastChecked.Add(updateCheckInterval)) {
		m.mu.Unlock()
		return
	}
	phase := m.state.Phase
	if phase == UpdatePhaseChecking || phase == UpdatePhaseDownloading || phase == UpdatePhaseVerifying || phase == UpdatePhaseInstalling {
		m.mu.Unlock()
		return
	}
	m.mu.Unlock()
	_, _ = m.check(ctx, false)
}

func (m *updateManager) check(ctx context.Context, manual bool) (UpdateState, error) {
	m.checkMu.Lock()
	defer m.checkMu.Unlock()

	m.mu.Lock()
	phase := m.state.Phase
	if phase == UpdatePhaseDownloading || phase == UpdatePhaseVerifying || phase == UpdatePhaseInstalling {
		m.mu.Unlock()
		err := errors.New("更新正在处理中，请稍候")
		return m.snapshot(), err
	}
	if manual {
		m.state.Phase = UpdatePhaseChecking
		m.state.Error = ""
		m.state.Message = "正在检查更新"
	}
	m.mu.Unlock()

	m.recordCheckAttempt()
	release, err := m.fetchLatest(ctx)
	if err != nil {
		message := "检查更新失败：" + err.Error()
		if manual {
			m.mu.Lock()
			m.state.Phase = UpdatePhaseError
			m.state.Error = message
			m.state.Message = ""
			m.mu.Unlock()
			m.logf(logging.Warn, "%s", message)
			return m.snapshot(), errors.New(message)
		}
		// 自动检查离线或失败时完全静默：不写界面错误，也不额外写应用日志。
		return m.snapshot(), nil
	}
	if ctx != nil && ctx.Err() != nil {
		// 应用正在退出（或手动请求被取消）：不要把半成品结果写成可用更新。
		if manual {
			err := ctx.Err()
			m.mu.Lock()
			m.state.Phase = UpdatePhaseError
			m.state.Error = "检查更新失败：请求已取消"
			m.mu.Unlock()
			return m.snapshot(), err
		}
		return m.snapshot(), nil
	}

	m.mu.Lock()
	m.latest = release
	newer := isNewerVersion(m.version, release.Tag)
	m.state.LatestVersion = release.Tag
	m.state.LatestNotes = release.Notes
	m.state.LatestURL = release.URL
	m.state.Error = ""
	m.state.HasUpdate = newer
	if newer {
		if m.prepared != nil && m.prepared.Version == release.Tag {
			if _, err := os.Stat(m.prepared.Path); err == nil {
				m.state.Phase = UpdatePhaseReady
				m.state.Prepared = true
				m.state.Message = "校验通过，准备重启"
				m.mu.Unlock()
				return m.snapshot(), nil
			}
		}
		m.prepared = nil
		m.state.Prepared = false
		m.state.Progress = nil
		m.state.Phase = UpdatePhaseAvailable
		m.state.Message = "发现新版本 " + release.Tag
	} else {
		m.prepared = nil
		m.state.Prepared = false
		m.state.Progress = nil
		m.state.Phase = UpdatePhaseUpToDate
		m.state.Message = "当前已是最新版本"
	}
	m.mu.Unlock()
	return m.snapshot(), nil
}

func (m *updateManager) recordCheckAttempt() {
	now := m.now()
	m.mu.Lock()
	m.lastChecked = now
	m.state.LastChecked = now.Format(time.RFC3339)
	m.mu.Unlock()
	if m.dataDir == "" {
		return
	}
	dir := m.dataDir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	body, err := json.Marshal(struct {
		LastChecked time.Time `json:"lastChecked"`
	}{LastChecked: now})
	if err != nil {
		return
	}
	path := filepath.Join(dir, "update-check.json")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, body, 0o600); err != nil {
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
	}
}

func (m *updateManager) loadLastChecked() {
	if m.dataDir == "" {
		return
	}
	body, err := os.ReadFile(filepath.Join(m.dataDir, "update-check.json"))
	if err != nil {
		return
	}
	var marker struct {
		LastChecked time.Time `json:"lastChecked"`
	}
	if json.Unmarshal(body, &marker) != nil {
		return
	}
	if !marker.LastChecked.IsZero() {
		m.lastChecked = marker.LastChecked
		m.state.LastChecked = marker.LastChecked.Format(time.RFC3339)
	}
}

func (m *updateManager) fetchLatest(ctx context.Context) (*updateRelease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	apiBase := strings.TrimRight(m.apiBase, "/")
	repo := strings.Trim(m.repository, "/")
	client := m.client
	m.mu.Unlock()
	if apiBase == "" {
		apiBase = defaultGitHubAPIBase
	}
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	endpoint := apiBase + "/repos/" + repo + "/releases/latest"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "BoltDump-Updater")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GitHub 返回 HTTP %d", resp.StatusCode)
	}
	var raw githubRelease
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&raw); err != nil {
		return nil, fmt.Errorf("解析 Release 信息失败：%w", err)
	}
	if raw.Draft || raw.Prerelease {
		return nil, errors.New("最新 Release 不是正式版本")
	}
	if _, ok := parseVersion(raw.TagName); !ok {
		return nil, fmt.Errorf("最新 Release 版本号无效：%s", raw.TagName)
	}
	rel := &updateRelease{Tag: raw.TagName, Notes: raw.Body, URL: raw.HTMLURL}
	for _, a := range raw.Assets {
		name := strings.ToLower(strings.TrimSpace(a.Name))
		asset := updateAsset{Name: a.Name, URL: a.BrowserDownloadURL, Size: a.Size}
		switch {
		case name == "boltdump.exe":
			rel.Exe = asset
		case name == "sha256sums" || name == "boltdump.exe.sha256" || strings.HasSuffix(name, ".sha256"):
			if rel.Checksum.URL == "" {
				rel.Checksum = asset
			}
		}
	}
	if rel.Exe.URL == "" {
		return nil, errors.New("最新 Release 缺少 boltdump.exe 安装包")
	}
	if rel.Checksum.URL == "" {
		return nil, errors.New("最新 Release 缺少 SHA-256 校验文件")
	}
	return rel, nil
}

func (m *updateManager) startDownload() (UpdateState, error) {
	m.mu.Lock()
	switch m.state.Phase {
	case UpdatePhaseDownloading, UpdatePhaseVerifying, UpdatePhaseInstalling:
		m.mu.Unlock()
		return m.snapshot(), errors.New("更新正在处理中，请稍候")
	}
	if !m.state.HasUpdate || m.latest == nil {
		m.mu.Unlock()
		return m.snapshot(), errors.New("请先检查更新")
	}
	if m.state.Phase == UpdatePhaseReady && m.prepared != nil && m.prepared.Version == m.latest.Tag {
		if _, err := os.Stat(m.prepared.Path); err == nil {
			m.mu.Unlock()
			return m.snapshot(), nil
		}
	}
	rel := *m.latest
	m.state.Phase = UpdatePhaseDownloading
	m.state.Error = ""
	m.state.Prepared = false
	m.state.Message = "正在下载 " + rel.Tag
	m.state.Progress = &UpdateProgress{Total: rel.Exe.Size}
	m.mu.Unlock()

	go m.runDownload(rel)
	return m.snapshot(), nil
}

func (m *updateManager) runDownload(rel updateRelease) {
	ctxBase := m.baseCtx
	if ctxBase == nil {
		ctxBase = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctxBase, 10*time.Minute)
	defer cancel()
	if err := m.downloadAndVerify(ctx, rel); err != nil {
		m.mu.Lock()
		m.state.Phase = UpdatePhaseError
		m.state.Prepared = false
		m.state.Error = err.Error()
		m.state.Message = ""
		m.state.Progress = nil
		m.prepared = nil
		m.mu.Unlock()
		m.logf(logging.Warn, "%s", err.Error())
	}
}

func (m *updateManager) clientForDownload() *http.Client {
	m.mu.Lock()
	base := m.client
	m.mu.Unlock()
	if base == nil {
		base = &http.Client{}
	}
	// API metadata requests keep the short timeout; asset downloads may be
	// tens of MB and are bounded by the caller's context instead.
	client := *base
	if client.Timeout > 0 && client.Timeout < 10*time.Minute {
		client.Timeout = 10 * time.Minute
	}
	return &client
}

func (m *updateManager) downloadAndVerify(ctx context.Context, rel updateRelease) (err error) {
	dir := filepath.Join(m.dataDir, "updates", safeVersionDir(rel.Tag))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("无法创建更新目录：%w", err)
	}
	checksumBytes, err := m.fetchSmall(ctx, rel.Checksum.URL, 128<<10)
	if err != nil {
		return fmt.Errorf("下载校验文件失败：%w", err)
	}
	expected, err := parseChecksum(checksumBytes, "boltdump.exe")
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rel.Exe.URL, nil)
	if err != nil {
		return fmt.Errorf("下载更新包失败：%w", err)
	}
	req.Header.Set("User-Agent", "BoltDump-Updater")
	resp, err := m.clientForDownload().Do(req)
	if err != nil {
		return fmt.Errorf("下载更新包失败：%w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("下载更新包失败：HTTP %d", resp.StatusCode)
	}

	part := filepath.Join(dir, "boltdump.exe.part")
	final := filepath.Join(dir, "boltdump.exe")
	_ = os.Remove(part)
	success := false
	defer func() {
		if !success {
			_ = os.Remove(part)
		}
	}()

	expectedSize := rel.Exe.Size
	if expectedSize <= 0 && resp.ContentLength > 0 {
		expectedSize = resp.ContentLength
	}
	m.mu.Lock()
	m.state.Progress = &UpdateProgress{Total: expectedSize}
	m.mu.Unlock()

	out, err := os.Create(part)
	if err != nil {
		return fmt.Errorf("无法写入更新目录：%w", err)
	}
	written, copyErr := copyWithProgress(out, resp.Body, func(n int64) {
		m.mu.Lock()
		total := int64(0)
		if m.state.Progress != nil {
			total = m.state.Progress.Total
		}
		percent := 0
		if total > 0 {
			percent = int(n * 100 / total)
			if percent > 100 {
				percent = 100
			}
		}
		m.state.Progress = &UpdateProgress{Downloaded: n, Total: total, Percent: percent}
		m.mu.Unlock()
	})
	syncErr := out.Sync()
	closeErr := out.Close()
	if copyErr != nil {
		return fmt.Errorf("下载更新包不完整：%w", copyErr)
	}
	if syncErr != nil {
		return fmt.Errorf("写入更新包失败：%w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("写入更新包失败：%w", closeErr)
	}
	if resp.ContentLength > 0 && written != resp.ContentLength {
		return fmt.Errorf("下载更新包不完整：期望 %d 字节，实际 %d 字节", resp.ContentLength, written)
	}
	if expectedSize > 0 && written != expectedSize {
		return fmt.Errorf("下载更新包不完整：期望 %d 字节，实际 %d 字节", expectedSize, written)
	}

	m.mu.Lock()
	m.state.Phase = UpdatePhaseVerifying
	m.state.Message = "正在校验 SHA-256"
	m.state.Progress = &UpdateProgress{Downloaded: written, Total: written, Percent: 100}
	m.mu.Unlock()

	actual, err := fileSHA256(part)
	if err != nil {
		return fmt.Errorf("校验更新包失败：%w", err)
	}
	if !strings.EqualFold(actual, expected) {
		return errors.New("更新包校验失败：SHA-256 不匹配，已保留当前程序")
	}
	_ = os.Remove(final)
	if err := os.Rename(part, final); err != nil {
		return fmt.Errorf("保存已校验更新包失败：%w", err)
	}
	success = true

	m.mu.Lock()
	m.prepared = &preparedUpdate{Version: rel.Tag, Path: final, SHA256: strings.ToLower(actual)}
	m.state.Phase = UpdatePhaseReady
	m.state.Prepared = true
	m.state.HasUpdate = true
	m.state.Error = ""
	m.state.Message = "校验通过，准备重启"
	m.state.Progress = &UpdateProgress{Downloaded: written, Total: written, Percent: 100}
	m.mu.Unlock()
	m.logf(logging.Info, "更新 %s 下载并校验通过", rel.Tag)
	return nil
}

func (m *updateManager) fetchSmall(ctx context.Context, url string, limit int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "BoltDump-Updater")
	resp, err := m.clientForDownload().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errors.New("校验文件过大")
	}
	return data, nil
}

func copyWithProgress(dst io.Writer, src io.Reader, progress func(int64)) (int64, error) {
	buf := make([]byte, 32*1024)
	var written int64
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			for len(chunk) > 0 {
				w, writeErr := dst.Write(chunk)
				if w > 0 {
					written += int64(w)
					chunk = chunk[w:]
					progress(written)
				}
				if writeErr != nil {
					return written, writeErr
				}
				if w == 0 {
					return written, io.ErrShortWrite
				}
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				return written, nil
			}
			return written, readErr
		}
	}
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func parseChecksum(data []byte, exeName string) (string, error) {
	wantName := strings.ToLower(filepath.Base(exeName))
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(strings.TrimPrefix(raw, "\ufeff"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 1 && isSHA256Hex(fields[0]) {
			return strings.ToLower(fields[0]), nil
		}
		if len(fields) >= 2 && isSHA256Hex(fields[0]) {
			name := strings.TrimPrefix(fields[1], "*")
			name = strings.TrimPrefix(name, "./")
			if strings.ToLower(filepath.Base(name)) == wantName {
				return strings.ToLower(fields[0]), nil
			}
		}
	}
	return "", errors.New("校验文件中缺少 boltdump.exe 的 SHA-256")
}

func isSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}

var versionPattern = regexp.MustCompile(`^[vV]?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$`)

type appVersion struct {
	major, minor, patch int
	pre                 string
}

func parseVersion(s string) (appVersion, bool) {
	match := versionPattern.FindStringSubmatch(strings.TrimSpace(s))
	if match == nil {
		return appVersion{}, false
	}
	major, err1 := strconv.Atoi(match[1])
	minor, err2 := strconv.Atoi(match[2])
	patch, err3 := strconv.Atoi(match[3])
	if err1 != nil || err2 != nil || err3 != nil {
		return appVersion{}, false
	}
	return appVersion{major: major, minor: minor, patch: patch, pre: match[4]}, true
}

func isFormalVersion(s string) bool {
	v, ok := parseVersion(s)
	return ok && v.pre == ""
}

func isNewerVersion(current, latest string) bool {
	lv, ok := parseVersion(latest)
	if !ok {
		return false
	}
	cv, ok := parseVersion(current)
	if !ok {
		// 本地开发版（dev）不冒充任何正式版本，视为低于远端正式版本。
		return true
	}
	if lv.major != cv.major {
		return lv.major > cv.major
	}
	if lv.minor != cv.minor {
		return lv.minor > cv.minor
	}
	if lv.patch != cv.patch {
		return lv.patch > cv.patch
	}
	if lv.pre == cv.pre {
		return false
	}
	if lv.pre == "" {
		return true
	}
	if cv.pre == "" {
		return false
	}
	return lv.pre > cv.pre
}

// SetVersion is called by main before Start with the -ldflags injected value.
func (a *App) SetVersion(v string) {
	if a.updates != nil {
		a.updates.setVersion(v)
	}
}

func (a *App) SetUpdateRepository(repo string) {
	if a.updates != nil {
		a.updates.setRepository(repo)
	}
}

func (a *App) SetQuit(fn func()) {
	a.mu.Lock()
	a.quit = fn
	a.mu.Unlock()
}

func (a *App) autoCheckUpdates() {
	if a.ctx == nil || a.ctx.Err() != nil {
		return
	}
	a.updates.maybeAutoCheck(a.ctx)
}

// beginInstall and endInstall fence update installation against running tasks.
// The replacing flag stays set until the process exits; it is only cleared
// when an attempt fails before quitting.
func (a *App) beginInstall() error {
	a.taskMu.Lock()
	defer a.taskMu.Unlock()
	if a.replacing {
		return errors.New("正在安装更新，请稍候")
	}
	if len(a.tasks) > 0 {
		return errors.New("有备份或恢复任务正在运行，请等待任务结束后再安装更新")
	}
	a.replacing = true
	return nil
}

func (a *App) endInstall() {
	a.taskMu.Lock()
	a.replacing = false
	a.taskMu.Unlock()
}

func (m *updateManager) claimPreparedInstall() (preparedUpdate, UpdateState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.prepared == nil || !m.state.Prepared || m.state.Phase != UpdatePhaseReady {
		return preparedUpdate{}, m.snapshotLocked(), errors.New("没有已校验的更新，请先检查更新并下载")
	}
	p := *m.prepared
	m.state.Phase = UpdatePhaseInstalling
	m.state.Error = ""
	m.state.Message = "正在重启以完成更新"
	return p, m.snapshotLocked(), nil
}

func (m *updateManager) installFailed(err error) {
	m.mu.Lock()
	m.prepared = nil
	m.state.Phase = UpdatePhaseError
	m.state.Prepared = false
	m.state.Error = err.Error()
	m.state.Message = "安装更新失败，当前程序未更改"
	m.state.Progress = nil
	m.mu.Unlock()
	m.logf(logging.Warn, "%s", err.Error())
}

func (m *updateManager) currentExecutable() (string, error) {
	m.mu.Lock()
	fn := m.exePath
	m.mu.Unlock()
	if fn == nil {
		return "", errors.New("无法定位当前程序文件")
	}
	return fn()
}

func (m *updateManager) replacePrepared(exePath string, p preparedUpdate) error {
	m.mu.Lock()
	replace := m.replace
	spawn := m.spawn
	pidFn := m.processID
	m.mu.Unlock()
	if replace == nil {
		replace = defaultReplaceExecutable
	}
	if spawn == nil {
		spawn = defaultSpawnNewProcess
	}
	pid := os.Getpid()
	if pidFn != nil {
		pid = pidFn()
	}
	return replace(exePath, p.Path, pid, spawn)
}

func (a *App) installUpdate() (UpdateState, error) {
	if err := a.beginInstall(); err != nil {
		return a.updates.snapshot(), err
	}
	p, _, err := a.updates.claimPreparedInstall()
	if err != nil {
		a.endInstall()
		return a.updates.snapshot(), err
	}
	info, statErr := os.Stat(p.Path)
	if statErr != nil || info.IsDir() {
		err = errors.New("更新包文件不存在，请重新下载更新")
	} else {
		actual, hashErr := fileSHA256(p.Path)
		if hashErr != nil {
			err = fmt.Errorf("校验更新包失败：%w", hashErr)
		} else if !strings.EqualFold(actual, p.SHA256) {
			err = errors.New("更新包校验失败：SHA-256 不匹配，请重新下载")
		}
	}
	if err != nil {
		a.updates.installFailed(err)
		a.endInstall()
		return a.updates.snapshot(), err
	}
	exePath, err := a.updates.currentExecutable()
	if err != nil {
		a.updates.installFailed(err)
		a.endInstall()
		return a.updates.snapshot(), err
	}
	if err = a.updates.replacePrepared(exePath, p); err != nil {
		a.updates.installFailed(err)
		a.endInstall()
		return a.updates.snapshot(), err
	}
	a.updates.logf(logging.Info, "更新 %s 已替换程序，正在重启", p.Version)
	if quit := a.currentQuit(); quit != nil {
		go func() {
			time.Sleep(300 * time.Millisecond)
			quit()
		}()
	}
	return a.updates.snapshot(), nil
}

func (a *App) currentQuit() func() {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.quit
}

func safeVersionDir(tag string) string {
	var b strings.Builder
	for _, r := range tag {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "latest"
	}
	return b.String()
}
