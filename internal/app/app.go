package app

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/H2SYJ/BoltDump/internal/backup"
	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/restore"
	"github.com/H2SYJ/BoltDump/internal/scheduler"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

//go:embed web/*
var pages embed.FS

type Config struct {
	ClickHouse  clickhouse.Config `json:"clickhouse"`
	Destination string            `json:"destination"`
	Schedules   []model.Schedule  `json:"schedules"`
}
type App struct {
	cfg       Config
	path      string
	mu        sync.RWMutex
	operation sync.Mutex
	progress  string
	sched     *scheduler.Service
	server    *http.Server
	ctx       context.Context
	cancel    context.CancelFunc
	Quit      chan struct{}
	once      sync.Once
}

func New() (*App, error) {
	dir, e := os.UserConfigDir()
	if e != nil {
		return nil, e
	}
	a := &App{path: filepath.Join(dir, "BoltDump", "config.json"), Quit: make(chan struct{})}
	a.ctx, a.cancel = context.WithCancel(context.Background())
	data, e := os.ReadFile(a.path)
	if e == nil {
		if e = json.Unmarshal(data, &a.cfg); e != nil {
			return nil, e
		}
	} else if !os.IsNotExist(e) {
		return nil, e
	}
	a.sched = scheduler.New(func(ctx context.Context, r model.BackupRequest) error {
		if !a.operation.TryLock() {
			return errors.New("另一任务正在运行")
		}
		defer a.operation.Unlock()
		a.msg("定时备份正在启动")
		defer a.msg("")
		_, e := a.backup(ctx, r)
		return e
	})
	for _, v := range a.cfg.Schedules {
		v.NextRun = time.Time{}
		a.sched.Add(v)
	}
	return a, nil
}
func (a *App) config() Config { a.mu.RLock(); defer a.mu.RUnlock(); return a.cfg }
func (a *App) msg(s string)   { a.mu.Lock(); defer a.mu.Unlock(); a.progress = s }
func (a *App) services() (*backup.Service, *restore.Service, error) {
	cfg := a.config().ClickHouse
	if cfg.Password == "" {
		cfg.Password = os.Getenv("BOLTDUMP_PASSWORD")
	}
	client, e := clickhouse.NewClient(cfg)
	if e != nil {
		return nil, nil, e
	}
	b := backup.NewService(nil, client, func(p backup.Progress) { a.msg(fmt.Sprintf("%d/%d · %s %s", p.Done, p.Total, p.Table, p.Message)) })
	r := restore.NewService(client, func(p restore.Progress) { a.msg(fmt.Sprintf("%d/%d · %s %s", p.Done, p.Total, p.Table, p.Message)) })
	return b, r, nil
}
func (a *App) backup(ctx context.Context, r model.BackupRequest) (model.BackupManifest, error) {
	b, _, e := a.services()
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
	a.cancel()
	a.sched.Stop()
	return a.server.Shutdown(ctx)
}
func (a *App) api(w http.ResponseWriter, r *http.Request) {
	out, e := a.route(w, r)
	w.Header().Set("Content-Type", "application/json")
	if e != nil {
		w.WriteHeader(400)
		out = map[string]string{"error": e.Error()}
	}
	json.NewEncoder(w).Encode(out)
}
func (a *App) route(w http.ResponseWriter, r *http.Request) (any, error) {
	cfg := a.config()
	if r.Method == "GET" {
		switch r.URL.Path {
		case "/api/config":
			cfg.ClickHouse.Password = ""
			return cfg, nil
		case "/api/status":
			a.mu.RLock()
			defer a.mu.RUnlock()
			return map[string]any{"progress": a.progress, "busy": a.progress != "", "schedules": a.sched.List()}, nil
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
			return map[string]any{"backups": b, "restores": t}, e
		}
		return nil, errors.New("unknown page")
	}
	if r.Method != "POST" {
		return nil, errors.New("POST required")
	}
	if r.URL.Path == "/api/quit" {
		a.once.Do(func() { close(a.Quit) })
		return true, nil
	}
	if !a.operation.TryLock() {
		return nil, errors.New("另一任务正在运行")
	}
	defer a.operation.Unlock()
	decode := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode
	switch r.URL.Path {
	case "/api/config":
		var c Config
		if e := decode(&c); e != nil {
			return nil, e
		}
		if _, e := clickhouse.NewClient(c.ClickHouse); e != nil {
			return nil, e
		}
		if !filepath.IsAbs(c.Destination) {
			return nil, errors.New("请选择绝对目录或 UNC 路径")
		}
		c.Schedules = cfg.Schedules
		if c.ClickHouse.Password == "" && c.ClickHouse.Username == cfg.ClickHouse.Username && c.ClickHouse.URL == cfg.ClickHouse.URL {
			c.ClickHouse.Password = cfg.ClickHouse.Password
		}
		return true, a.save(c)
	case "/api/schedules":
		var schedules []model.Schedule
		if e := decode(&schedules); e != nil {
			return nil, e
		}
		for _, s := range schedules {
			if s.Hour < 0 || s.Hour > 23 || s.Minute < 0 || s.Minute > 59 || s.Backup.Database == "" || !filepath.IsAbs(s.Backup.Destination) {
				return nil, errors.New("计划配置无效")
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
		var c clickhouse.Config
		if err := decode(&c); err != nil {
			return nil, err
		}
		if c.Password == "" && c.URL == cfg.ClickHouse.URL && c.Username == cfg.ClickHouse.Username {
			c.Password = cfg.ClickHouse.Password
		}
		if c.Password == "" {
			c.Password = os.Getenv("BOLTDUMP_PASSWORD")
		}
		client, err := clickhouse.NewClient(c)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		return client.ListTables(ctx, c.Database)
	case "/api/backups":
		a.msg("正在启动备份")
		defer a.msg("")
		var req model.BackupRequest
		if e := decode(&req); e != nil {
			return nil, e
		}
		req.Destination = cfg.Destination
		return a.backup(a.ctx, req)
	case "/api/restores":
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
		return service.Start(a.ctx, req)
	case "/api/resume":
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
		if req.Kind == "backup" {
			return b.Resume(a.ctx, cfg.Destination, req.ID)
		}
		return t.Resume(a.ctx, req.Path, req.ID)
	}
	return nil, errors.New("unknown action")
}
func (a *App) save(c Config) error {
	disk := c
	disk.ClickHouse.Password = ""
	if e := storage.AtomicWriteJSON(a.path, disk); e != nil {
		return e
	}
	a.mu.Lock()
	a.cfg = c
	a.mu.Unlock()
	return nil
}
