package app

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/H2SYJ/BoltDump/internal/backup"
	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/restore"
	"github.com/H2SYJ/BoltDump/internal/scheduler"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

//go:embed web/*
var pages embed.FS

type Config struct {
	Profiles    []Profile         `json:"profiles"`
	Active      string            `json:"active"`
	ClickHouse  clickhouse.Config `json:"clickhouse"`
	Destination string            `json:"destination"`
	// DataTimezone 是应用级「数据时区」：空的表示跟随操作系统（启动时
	// 解析为 IANA 名），否则是 IANA 时区名。它作为 session_timezone 发送
	// 到每个 ClickHouse 请求，让按天切分与边界字面量共用同一时区。
	DataTimezone string              `json:"dataTimezone,omitempty"`
	Verify       *model.VerifyConfig `json:"verify,omitempty"`
	Schedules    []model.Schedule    `json:"schedules"`
}
type runningTask struct {
	kind, source string
	cancel       context.CancelCauseFunc
	canceled     bool
}

type App struct {
	journal   journal
	log       *logging.Logger
	cfg       Config
	path      string
	mu          sync.RWMutex
	operation   sync.Mutex
	progress    string
	verify      *backup.VerifySnapshot
	verifyError *backup.VerifyError
	sched       *scheduler.Service
	server    *http.Server
	ctx       context.Context
	cancel    context.CancelFunc
	taskMu    sync.Mutex
	task      *runningTask
}

// beginTask registers the current operation's cancelable context. The task
// context derives from the application context, so shutting the app down
// still interrupts a running task exactly as before.
func (a *App) beginTask(kind, source string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(a.ctx)
	a.taskMu.Lock()
	task := &runningTask{kind: kind, source: source, cancel: cancel}
	a.task = task
	a.taskMu.Unlock()
	return ctx, func() {
		a.taskMu.Lock()
		if a.task == task {
			a.task = nil
		}
		a.taskMu.Unlock()
		cancel(nil)
	}
}

// cancelTask stops the running backup or restore task, if any. It is
// idempotent: an absent or already-finished task reports success without
// touching anything. The bool reports whether this call is the first
// cancellation of the task, so only that one is journaled.
func (a *App) cancelTask() (runningTask, bool) {
	a.taskMu.Lock()
	t := a.task
	first := false
	if t != nil && !t.canceled {
		t.canceled = true
		first = true
	}
	var info runningTask
	if t != nil {
		info = *t
	}
	a.taskMu.Unlock()
	if !first {
		return info, false
	}
	t.cancel(model.ErrManuallyStopped)
	return info, true
}

func (a *App) currentTask() *runningTask {
	a.taskMu.Lock()
	defer a.taskMu.Unlock()
	if a.task == nil {
		return nil
	}
	info := *a.task
	return &info
}

func New() (*App, error) {
	dir, e := os.UserConfigDir()
	if e != nil {
		return nil, e
	}
	a := &App{path: filepath.Join(dir, "BoltDump", "config.json")}
	a.ctx, a.cancel = context.WithCancel(context.Background())
	data, e := os.ReadFile(a.path)
	if e == nil {
		if e = json.Unmarshal(data, &a.cfg); e != nil {
			return nil, e
		}
	} else if !os.IsNotExist(e) {
		return nil, e
	}
	if e = a.initProfiles(); e != nil {
		return nil, e
	}
	// 分级文件日志：与 config.json 同目录的 logs\boltdump-YYYYMMDD.log，
	// 按日滚动、保留 30 天。旧的 events.json 停止写入、原样保留；界面
	// 操作日志改读日志文件并按级别过滤。
	if logger, e := logging.Open(filepath.Join(filepath.Dir(a.path), "logs")); e == nil {
		a.log = logger
		logging.SetDefault(logger)
	} else {
		log.Printf("无法初始化日志目录: %v", e)
	}
	logging.Default().Infof("应用", "启动：配置 %s，日志目录 %s", a.path, filepath.Join(filepath.Dir(a.path), "logs"))
	a.sched = scheduler.New(func(ctx context.Context, schedule model.Schedule) (err error) {
		defer func() { a.journal.record("定时备份", err) }()
		if !a.operation.TryLock() {
			return errors.New("另一任务正在运行")
		}
		defer a.operation.Unlock()
		name := schedule.Name
		if name == "" {
			name = schedule.ID
		}
		ctx, end := a.beginTask("backup", "定时规则 · "+name)
		defer end()
		a.msg("定时备份正在启动")
		defer a.msg("")
		// 兼容旧规则：升级前持久化的规则可能带有时分秒。旧查询按列时区
		// 解释无时区字面量，因此归一化按最坏时区偏移外扩取整（见
		// model.NormalizeLegacy 的论证），保证旧规则升级后覆盖真实旧导出、
		// 不静默少导、也不整体校验失败。归一化已在加载时统一完成（见
		// New），此处是防御性兜底；新建的规则在保存接口已被零点对齐
		// 校验拦住，归一化对它们是无操作。
		if schedule.Backup.DateRange != nil {
			schedule.Backup.DateRange.NormalizeLegacy()
		}
		_, e := a.backup(ctx, schedule.Backup)
		return e
	})
	for i := range a.cfg.Schedules {
		// 加载即归一化旧规则（启用与禁用一视同仁）：保存接口对整个规则
		// 列表做零点对齐校验，只在定时任务触发时才归一化会让从未触发或
		// 已禁用的旧规则永久阻塞其他规则的新增与修改。归一化是幂等的，
		// 合法的新规则不受影响。
		if r := a.cfg.Schedules[i].Backup.DateRange; r != nil {
			r.NormalizeLegacy()
		}
	}
	for _, v := range a.cfg.Schedules {
		v.NextRun = time.Time{}
		a.sched.Add(v)
	}
	return a, nil
}
func (a *App) config() Config { a.mu.RLock(); defer a.mu.RUnlock(); return a.cfg }
func (a *App) msg(s string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.progress = s
	if s == "" {
		a.verify = nil
	}
}
func (a *App) setBackupProgress(p backup.Progress) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if p.Verify != nil {
		a.verify = p.Verify
		a.progress = fmt.Sprintf("%d/%d · %s %s", p.Verify.VerifiedFiles, p.Verify.TotalFiles, p.Table, p.Message)
		return
	}
	a.verify = nil
	a.progress = fmt.Sprintf("%d/%d · %s %s", p.Done, p.Total, p.Table, p.Message)
}
func (a *App) setVerifyError(ve *backup.VerifyError) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.verifyError = ve
}
func (a *App) services() (*backup.Service, *restore.Service, error) {
	return a.servicesFor(a.config().Active)
}
func (a *App) servicesFor(id string) (*backup.Service, *restore.Service, error) {
	c := a.config()
	p, ok := c.profile(id)
	if !ok {
		return nil, nil, errors.New("连接不存在")
	}
	cfg := p.Connection
	if cfg.Password == "" && id == "legacy" {
		cfg.Password = os.Getenv("BOLTDUMP_PASSWORD")
	}
	cfg.SessionTimezone = a.resolvedDataTimezone()
	if cfg.SessionTimezone == "" {
		warnUnresolvedDataTimezone()
	}
	client, e := clickhouse.NewClient(cfg)
	if e != nil {
		return nil, nil, e
	}
	b := backup.NewService(nil, client, client.BackupOrigin(id), a.setBackupProgress)
	b.Verify = model.ResolveVerify(a.config().Verify)
	r := restore.NewService(client, func(p restore.Progress) { a.msg(fmt.Sprintf("%d/%d · %s %s", p.Done, p.Total, p.Table, p.Message)) })
	return b, r, nil
}
func (a *App) backup(ctx context.Context, r model.BackupRequest) (model.BackupManifest, error) {
	b, _, e := a.servicesFor(r.ProfileID)
	if e != nil {
		return model.BackupManifest{}, e
	}
	return b.Start(ctx, r)
}
func (a *App) Start() (string, error) {
	l, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		return "", e
	}
	host := l.Addr().String()
	mux := http.NewServeMux()
	assets, _ := fs.Sub(pages, "web")
	mux.Handle("/", http.FileServer(http.FS(assets)))
	mux.HandleFunc("/api/", a.api)
	a.server = &http.Server{ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != host || (r.Method != "GET" && r.Header.Get("Origin") != "http://"+host) {
			http.Error(w, "forbidden", 403)
			return
		}
		mux.ServeHTTP(w, r)
	})}
	a.sched.Start(a.ctx)
	go a.server.Serve(l)
	return "http://" + host, nil
}
func (a *App) Stop(ctx context.Context) error {
	logging.Default().Infof("应用", "正在停止")
	a.cancel()
	a.sched.Stop()
	return a.server.Shutdown(ctx)
}
func (a *App) api(w http.ResponseWriter, r *http.Request) {
	out, e := a.route(w, r)
	if category := map[string]string{"/api/config": "配置", "/api/tables": "连接", "/api/backups": "备份", "/api/restores": "恢复", "/api/resume": "续接", "/api/schedules": "定时规则", "/api/profile": "连接设置"}[r.URL.Path]; category != "" && r.Method == "POST" {
		result := e
		if task, ok := out.(model.RestoreTask); ok && e == nil && task.Status == model.RestorePreflight {
			result = errors.New("存在同名表，已在写入前停止")
		}
		a.journal.record(category, result)
	}
	w.Header().Set("Content-Type", "application/json")
	if e != nil {
		w.WriteHeader(400)
		var ve *backup.VerifyError
		if errors.As(e, &ve) {
			out = map[string]any{"error": e.Error(), "verifyError": ve}
		} else {
			out = map[string]string{"error": e.Error()}
		}
	}
	json.NewEncoder(w).Encode(out)
}
func (a *App) route(w http.ResponseWriter, r *http.Request) (any, error) {
	cfg := a.config()
	if r.Method == "GET" {
		switch r.URL.Path {
		case "/api/config":
			return cfg.sanitized(true), nil
		case "/api/logs":
			q := r.URL.Query()
			limit, _ := strconv.Atoi(q.Get("limit"))
			before, _ := strconv.ParseInt(q.Get("before"), 10, 64)
			return a.log.Tail(limit, logging.ParseLevel(q.Get("level")), before), nil
		case "/api/status":
			a.mu.RLock()
			progress := a.progress
			verifySnap := a.verify
			verifyErr := a.verifyError
			schedules := a.sched.List()
			a.mu.RUnlock()
			out := map[string]any{
				"progress":             progress,
				"busy":                 progress != "",
				"schedules":            schedules,
				"destination":          cfg.Destination,
				"dataTimezone":         cfg.DataTimezone,
				"resolvedDataTimezone": a.resolvedDataTimezone(),
				"verify":               model.ResolveVerify(cfg.Verify),
				"historyVersion":       storage.HistoryVersion(),
				"logs":                 a.log.LatestSignature(),
			}
			if verifySnap != nil {
				out["verifyProgress"] = verifySnap
			}
			if verifyErr != nil {
				out["verifyError"] = verifyErr
			}
			if task := a.currentTask(); task != nil {
				out["task"] = map[string]any{"kind": task.kind, "source": task.source}
			}
			return out, nil
		case "/api/history":
			if cfg.Destination == "" {
				return nil, nil
			}
			s, e := storage.NewStore(cfg.Destination)
			if e != nil {
				return nil, e
			}
			b, e := s.ListManifests()
			if e != nil {
				return nil, e
			}
			t, e := s.ListRestoreTasks()
			// The scanned destination rides along so the dashboard can discard a
			// response that belongs to an older destination than the current
			// config — a slow share must never surface the previous directory.
			return map[string]any{"backups": b, "restores": t, "destination": cfg.Destination}, e
		}
		return nil, errors.New("unknown page")
	}
	if r.Method != "POST" {
		return nil, errors.New("POST required")
	}

	if r.URL.Path == "/api/validation" {
		var key string
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&key); err != nil {
			return nil, err
		}
		if msg, ok := validation[key]; ok {
			a.journal.record("操作提示", errors.New(msg))
			return true, nil
		}
		return nil, errors.New("未知提示")
	}
	if r.URL.Path == "/api/tasks/cancel" {
		// The cancel endpoint must answer while the operation lock is held by
		// the task it stops, so it never takes the lock itself.
		task, first := a.cancelTask()
		if task.kind == "" {
			return map[string]any{"stopped": false}, nil
		}
		if first {
			category := "备份"
			message := "成功"
			if task.kind == "restore" {
				category = "恢复"
				message = "成功；目标库可能残留 _boltdump_ 前缀临时表，不会自动删除，需要时可手动清理"
			}
			a.journal.recordMessage(category+" · 用户手动停止", message)
		}
		return map[string]any{"stopped": true, "kind": task.kind}, nil
	}
	if !a.operation.TryLock() {
		return nil, errors.New("另一任务正在运行")
	}
	defer a.operation.Unlock()
	cfg = a.config()
	decode := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode
	switch r.URL.Path {
	case "/api/profile":
		var cmd profileCommand
		if e := decode(&cmd); e != nil {
			return nil, e
		}
		return a.changeProfile(cfg, cmd)
	case "/api/config":
		var c struct {
			Config
			ProfileID  *string `json:"profileId"`
			VerifyOnly bool    `json:"verifyOnly"`
		}
		if e := decode(&c); e != nil {
			return nil, e
		}
		if c.Verify != nil {
			if err := c.Verify.Valid(); err != nil {
				return nil, err
			}
			v := *c.Verify
			cfg.Verify = &v
		}
		if c.VerifyOnly {
			if c.Verify == nil {
				return nil, errors.New("缺少核验配置")
			}
			if e := a.save(cfg); e != nil {
				return nil, e
			}
			return cfg.sanitized(true), nil
		}
		if !filepath.IsAbs(c.Destination) {
			return nil, errors.New("请选择绝对目录或 UNC 路径")
		}
		cfg.Destination = c.Destination
		if tz := strings.TrimSpace(c.DataTimezone); tz != "" {
			if _, err := time.LoadLocation(tz); err != nil {
				return nil, errors.New("数据时区无效：请输入 IANA 时区名（如 Asia/Shanghai），或留空跟随操作系统")
			}
			cfg.DataTimezone = tz
		} else {
			cfg.DataTimezone = ""
		}
		p, _ := cfg.profile(cfg.Active)
		if c.ProfileID != nil {
			selected, found := cfg.profile(*c.ProfileID)
			normalized, err := clickhouse.Normalize(c.ClickHouse)
			if err != nil {
				return nil, err
			}
			c.ClickHouse = normalized
			if *c.ProfileID != "" && !found {
				return nil, errors.New("连接不存在")
			}
			p = Profile{Name: "手工连接 · " + time.Now().Format("20060102-150405.000000")}
			if found && sameTarget(selected.Connection, normalized) {
				// The wizard never edits connection parameters (the key is absent);
				// keep the preset's parameters exactly like its stored password. An
				// explicit empty list is user intent and must not inherit.
				if c.ClickHouse.Params == nil {
					c.ClickHouse.Params = selected.Connection.Params
				}
				// Keep a preset (and schedules bound to it) unchanged if this run overrides its fields.
				if normalized.Database == selected.Connection.Database && normalized.Password == "" {
					p = selected
				} else if normalized.Password == "" {
					c.ClickHouse.Password = selected.Connection.Password
					if c.ClickHouse.Password == "" && selected.ID == "legacy" {
						c.ClickHouse.Password = os.Getenv("BOLTDUMP_PASSWORD")
					}
				}
			}
		}
		return a.changeProfile(cfg, profileCommand{Action: "save", ID: p.ID, Name: p.Name, Remember: p.Remember, Connection: c.ClickHouse})
	case "/api/schedules":
		var schedules []model.Schedule
		if e := decode(&schedules); e != nil {
			return nil, e
		}
		for i := range schedules {
			if schedules[i].Backup.ProfileID == "" {
				schedules[i].Backup.ProfileID = cfg.Active
			}
			if _, ok := cfg.profile(schedules[i].Backup.ProfileID); !ok {
				return nil, errors.New("规则连接不存在")
			}
		}
		for _, s := range schedules {
			if s.Hour < 0 || s.Hour > 23 || s.Minute < 0 || s.Minute > 59 || s.Backup.Database == "" || !filepath.IsAbs(s.Backup.Destination) {
				return nil, errors.New("计划配置无效")
			}
			if r := s.Backup.DateRange; r != nil {
				if err := r.Valid(); err != nil {
					return nil, fmt.Errorf("规则 %s 的日期范围无效：%s", s.ID, err)
				}
			}
		}
		cfg.Schedules = schedules
		if e := a.save(cfg); e != nil {
			return nil, e
		}
		for _, s := range a.sched.List() {
			a.sched.Remove(s.ID)
		}
		for _, s := range schedules {
			s.NextRun = time.Time{}
			a.sched.Add(s)
		}
		return true, nil
	case "/api/tables":
		var input struct {
			clickhouse.Config
			ProfileID *string `json:"profileId"`
		}
		if err := decode(&input); err != nil {
			return nil, err
		}
		c, err := clickhouse.Normalize(input.Config)
		if err != nil {
			return nil, err
		}
		id := cfg.Active
		if input.ProfileID != nil {
			id = *input.ProfileID
		}
		p, ok := cfg.profile(id)
		if ok && sameTarget(c, p.Connection) {
			// The backup wizard never edits connection parameters (the key is
			// absent); inherit them from the selected profile exactly like its
			// stored password. An explicit empty list is user intent — a
			// cleared editor must not inherit anything.
			if c.Params == nil {
				c.Params = p.Connection.Params
			}
			if c.Password == "" && c.Database == p.Connection.Database {
				c.Password = p.Connection.Password
				if c.Password == "" && id == "legacy" {
					c.Password = os.Getenv("BOLTDUMP_PASSWORD")
				}
			}
		}
		client, err := clickhouse.NewClient(c)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		return client.ListTables(ctx, c.Database)
	case "/api/backups":
		a.setVerifyError(nil)
		a.msg("正在启动备份")
		defer a.msg("")
		var req model.BackupRequest
		if e := decode(&req); e != nil {
			return nil, e
		}
		req.ProfileID = cfg.Active
		req.Destination = cfg.Destination
		ctx, end := a.beginTask("backup", "手动备份")
		defer end()
		return a.backup(ctx, req)
	case "/api/restores":
		a.setVerifyError(nil)
		a.msg("正在执行恢复预检")
		defer a.msg("")
		var req model.RestoreRequest
		if e := decode(&req); e != nil {
			return nil, e
		}
		_, service, e := a.services()
		if e != nil {
			return nil, e
		}
		ctx, end := a.beginTask("restore", "手动恢复")
		defer end()
		return service.Start(ctx, req)
	case "/api/resume":
		a.setVerifyError(nil)
		a.msg("正在核验断点")
		defer a.msg("")
		var req struct{ Kind, ID, Path string }
		if e := decode(&req); e != nil {
			return nil, e
		}
		b, t, e := a.services()
		if e != nil {
			return nil, e
		}
		kind := "restore"
		if req.Kind == "backup" {
			kind = "backup"
		}
		ctx, end := a.beginTask(kind, "手动续接")
		defer end()
		if req.Kind == "backup" {
			res, err := b.Resume(ctx, cfg.Destination, req.ID)
			if err != nil {
				var ve *backup.VerifyError
				if errors.As(err, &ve) {
					a.setVerifyError(ve)
				}
			}
			return res, err
		}
		return t.Resume(ctx, req.Path, req.ID)
	}
	return nil, errors.New("unknown action")
}
func (a *App) save(c Config) error {
	disk := c.sanitized(false)
	if e := storage.AtomicWriteJSON(a.path, disk); e != nil {
		return e
	}
	a.mu.Lock()
	a.cfg = c
	a.mu.Unlock()
	return nil
}
