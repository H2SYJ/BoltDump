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
	"github.com/H2SYJ/BoltDump/internal/taskguard"
)

//go:embed web/*
var pages embed.FS

type Config struct {
	model.ExportConfig
	Profiles    []Profile         `json:"profiles"`
	Active      string            `json:"active"`
	ClickHouse  clickhouse.Config `json:"clickhouse"`
	Destination string            `json:"destination"`
	// StagingDir is the configurable local staging directory used before
	// copying a backup to a network destination. Empty resolves to the
	// default directory next to config.json.
	StagingDir string `json:"stagingDir,omitempty"`
	// DataTimezone 是应用级「数据时区」：空的表示跟随操作系统（启动时
	// 解析为 IANA 名），否则是 IANA 时区名。它作为 session_timezone 发送
	// 到每个 ClickHouse 请求，让按天切分与边界字面量共用同一时区。
	DataTimezone string              `json:"dataTimezone,omitempty"`
	Verify       *model.VerifyConfig `json:"verify,omitempty"`
	Schedules    []model.Schedule    `json:"schedules"`
}
type App struct {
	journal     journal
	log         *logging.Logger
	cfg         Config
	path        string
	mu          sync.RWMutex
	operation   sync.Mutex
	guard       taskguard.Registry
	verifyError *backup.VerifyError
	sched       *scheduler.Service
	server      *http.Server
	ctx         context.Context
	cancel      context.CancelFunc
	taskMu      sync.Mutex
	tasks       []*runningTask
	updates     *updateManager
	quit        func()
	replacing   bool
}

func New() (*App, error) {
	dir, e := os.UserConfigDir()
	if e != nil {
		return nil, e
	}
	a := &App{path: filepath.Join(dir, "BoltDump", "config.json")}
	a.ctx, a.cancel = context.WithCancel(context.Background())
	a.updates = newUpdateManager(filepath.Dir(a.path))
	a.updates.baseCtx = a.ctx
	data, e := os.ReadFile(a.path)
	if e == nil {
		if e = json.Unmarshal(data, &a.cfg); e != nil {
			return nil, e
		}
		a.cfg.ExportConfig = a.cfg.ExportConfig.Resolve()
		if e = a.cfg.ExportConfig.Valid(); e != nil {
			return nil, e
		}
	} else if os.IsNotExist(e) {
		a.cfg.ExportConfig = model.ExportConfig{ExportFormat: model.FormatNative, Compression: model.CompressionZstd}
	} else {
		return nil, e
	}
	if strings.TrimSpace(a.cfg.StagingDir) == "" {
		a.cfg.StagingDir = a.defaultStagingDir()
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
		name := schedule.Name
		if name == "" {
			name = schedule.ID
		}
		// 兼容旧规则：升级前持久化的规则可能带有时分秒。旧查询按列时区
		// 解释无时区字面量，因此归一化按最坏时区偏移外扩取整（见
		// model.NormalizeLegacy 的论证），保证旧规则升级后覆盖真实旧导出、
		// 不静默少导、也不整体校验失败。归一化已在加载时统一完成（见
		// New），此处是防御性兜底；新建的规则在保存接口已被零点对齐
		// 校验拦住，归一化对它们是无操作。
		if schedule.Backup.DateRange != nil {
			dates := *schedule.Backup.DateRange
			dates.NormalizeLegacy()
			schedule.Backup.DateRange = &dates
		}
		_, e := a.startBackup(a.config(), schedule.Backup, "定时规则 · "+name)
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
func (a *App) setVerifyError(ve *backup.VerifyError) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.verifyError = ve
}
func (a *App) services() (*backup.Service, *restore.Service, error) {
	c := a.config()
	return a.servicesFor(c, c.Active)
}
func (a *App) servicesFor(c Config, id string) (*backup.Service, *restore.Service, error) {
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
	b.Export = c.ExportConfig
	b.Verify = model.ResolveVerify(c.Verify)
	b.StagingDir = a.stagingDirFor(c)
	b.LocalStateDir = filepath.Join(filepath.Dir(a.path), "tasks")
	r := restore.NewService(client, a.setRestoreProgress)
	b.Guard, r.Guard = &a.guard, &a.guard
	return b, r, nil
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
	go a.autoCheckUpdates()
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
	if category := map[string]string{"/api/config": "配置", "/api/tables": "连接", "/api/backups": "备份", "/api/restores": "恢复", "/api/resume": "续接", "/api/schedules": "定时规则", "/api/profile": "连接设置", "/api/update/check": "更新", "/api/update/download": "更新", "/api/update/install": "更新"}[r.URL.Path]; category != "" && r.Method == "POST" {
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
		} else if errors.Is(e, backup.ErrNativeConfirmation) {
			out = map[string]any{"error": e.Error(), "nativeConfirmationRequired": true}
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
		case "/api/update", "/api/update/status":
			return a.updates.snapshot(), nil
		case "/api/config":
			return cfg.sanitized(true), nil
		case "/api/logs":
			q := r.URL.Query()
			limit, _ := strconv.Atoi(q.Get("limit"))
			before, _ := strconv.ParseInt(q.Get("before"), 10, 64)
			task := q.Get("task")
			if task == "" {
				task = q.Get("taskId")
			}
			if task == "" {
				task = q.Get("taskID")
			}
			return a.log.TailFilter(limit, logging.ParseLevel(q.Get("level")), before, logging.Filter{
				Task:  task,
				Table: q.Get("table"),
				Day:   q.Get("day"),
			}), nil
		case "/api/status":
			a.mu.RLock()
			verifyErr := a.verifyError
			a.mu.RUnlock()
			tasks := a.snapshots()
			var progress string
			var verifySnap *backup.VerifySnapshot
			if len(tasks) > 0 {
				progress = tasks[0].Progress
				for _, t := range tasks {
					if t.Verify != nil {
						verifySnap = t.Verify
						break
					}
				}
			}
			schedules := a.sched.List()
			out := map[string]any{
				"progress": progress,
				"busy":     len(tasks) > 0, "tasks": tasks,
				"version":              a.updates.snapshot().CurrentVersion,
				"update":               a.updates.snapshot(),
				"schedules":            schedules,
				"destination":          cfg.Destination,
				"staging":              a.stagingStatus(cfg),
				"dataTimezone":         cfg.DataTimezone,
				"resolvedDataTimezone": a.resolvedDataTimezone(),
				"verify":               model.ResolveVerify(cfg.Verify),
				"exportFormat":         cfg.ExportFormat,
				"compression":          cfg.Compression,
				"historyVersion":       storage.HistoryVersion(),
				"logs":                 a.log.LatestSignature(),
			}
			if verifySnap != nil {
				out["verifyProgress"] = verifySnap
			}
			if verifyErr != nil {
				out["verifyError"] = verifyErr
			}
			if len(tasks) > 0 {
				out["task"] = tasks[0]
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

	switch r.URL.Path {
	case "/api/update/check":
		return a.updates.checkManual(r.Context())
	case "/api/update/download":
		return a.updates.startDownload()
	case "/api/update/install":
		return a.installUpdate()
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
		var req struct{ ID, Version string }
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			return nil, err
		}
		task, first := a.cancelTask(req.ID, req.Version)
		if task.Kind == "" {
			return map[string]any{"stopped": false}, nil
		}
		if first {
			category, message := "备份", "成功"
			if task.Kind == "restore" {
				category = "恢复"
				message = "成功；目标库可能残留 _boltdump_ 前缀临时表，不会自动删除，需要时可手动清理"
			}
			a.journal.recordTaskMessage(task.ID, category+" · 用户手动停止", message)
		}
		return map[string]any{"stopped": true, "kind": task.Kind, "id": task.ID}, nil
	}
	switch r.URL.Path {
	case "/api/config", "/api/profile", "/api/schedules":
		a.operation.Lock()
		defer a.operation.Unlock()
		cfg = a.config()
	}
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
			ProfileID       *string `json:"profileId"`
			VerifyOnly      bool    `json:"verifyOnly"`
			StagingOnly     bool    `json:"stagingOnly"`
			ExportOnly      bool    `json:"exportOnly"`
			NativeConfirmed bool    `json:"nativeConfirmed"`
		}
		if e := decode(&c); e != nil {
			return nil, e
		}
		// Only the settings action can change this pair. The wizard and profile
		// saves must not overwrite it with a stale configuration snapshot.
		if c.ExportOnly {
			if err := c.ExportConfig.Valid(); err != nil {
				return nil, err
			}
			if c.UncompressedNative() && !c.NativeConfirmed {
				return nil, backup.ErrNativeConfirmation
			}
			cfg.ExportConfig = c.ExportConfig
			if err := a.save(cfg); err != nil {
				return nil, err
			}
			return cfg.sanitized(true), nil
		}
		if c.StagingOnly {
			dir, err := validateLocalStagingDir(c.StagingDir)
			if err != nil {
				return nil, err
			}
			cfg.StagingDir = dir
			if e := a.save(cfg); e != nil {
				return nil, e
			}
			return cfg.sanitized(true), nil
		}
		if strings.TrimSpace(c.StagingDir) != "" {
			dir, err := validateLocalStagingDir(c.StagingDir)
			if err != nil {
				return nil, err
			}
			cfg.StagingDir = dir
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
		var input struct {
			model.BackupRequest
			NativeConfirmed bool `json:"nativeConfirmed"`
		}
		if e := decode(&input); e != nil {
			return nil, e
		}
		// The scheduler enters startBackup directly, using the global setting
		// confirmed at save time. Only interactive starts prompt again.
		if cfg.UncompressedNative() && !input.NativeConfirmed {
			return nil, backup.ErrNativeConfirmation
		}
		req := input.BackupRequest
		req.ProfileID = cfg.Active
		req.Destination = cfg.Destination
		return a.startBackup(cfg, req, "手动备份")
	case "/api/restores":
		a.setVerifyError(nil)
		var req model.RestoreRequest
		if e := decode(&req); e != nil {
			return nil, e
		}
		_, service, e := a.servicesFor(cfg, cfg.Active)
		if e != nil {
			return nil, e
		}
		service.NewVersion = restore.NewID()
		ctx, end, e := a.beginTask(taskView{Kind: "restore", Source: "手动恢复", Version: service.NewVersion, Scope: req.TargetDB, Progress: "正在执行恢复预检"})
		if e != nil {
			return nil, e
		}
		defer end()
		return service.Start(ctx, req)
	case "/api/manifest/preview":
		var req struct {
			Path string `json:"path"`
		}
		if e := decode(&req); e != nil {
			return nil, e
		}
		return a.previewManifest(cfg, req.Path)
	case "/api/resume":
		a.setVerifyError(nil)
		var req struct {
			Kind, ID, Path  string
			NativeConfirmed bool `json:"nativeConfirmed"`
		}
		if e := decode(&req); e != nil {
			return nil, e
		}
		var explicit *model.BackupManifest
		destination := cfg.Destination
		if req.Kind == "backup" && strings.TrimSpace(req.Path) != "" {
			store, manifest, _, e := storage.ReadManifestPath(req.Path)
			if e != nil {
				return nil, e
			}
			if req.ID != "" && req.ID != manifest.ID {
				return nil, errors.New("续接版本与清单 ID 不一致")
			}
			req.ID = manifest.ID
			destination = store.Root
			explicit = &manifest
		}
		b, t, e := a.servicesFor(cfg, cfg.Active)
		if e != nil {
			return nil, e
		}
		if explicit != nil {
			if err := b.CheckResume(*explicit); err != nil {
				return nil, err
			}
			if explicit.Status == model.BackupCompleted {
				return *explicit, nil
			}
			if !req.NativeConfirmed && explicit.UncompressedNative() {
				return nil, backup.ErrNativeConfirmation
			}
		}
		kind := "restore"
		if req.Kind == "backup" {
			b.RequireResumeConfirmation = !req.NativeConfirmed
			kind = "backup"
		}
		ctx, end, e := a.beginTask(taskView{Kind: kind, Source: "手动续接", Version: req.ID, Progress: "正在核验断点", StagingDir: a.stagingDirFor(cfg)})
		if e != nil {
			return nil, e
		}
		defer end()
		if req.Kind == "backup" {
			res, err := b.Resume(ctx, destination, req.ID)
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
