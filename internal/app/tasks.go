package app

import (
	"context"
	"errors"
	"fmt"
	"github.com/H2SYJ/BoltDump/internal/backup"
	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/restore"
	"slices"
	"strings"
)

// ID identifies this execution only; Version survives manual resume. Never
// route a cancellation by row position, version alone, or the sole active job.
type taskView struct {
	ID       string                 `json:"id"`
	Version  string                 `json:"version"`
	Source   string                 `json:"source"`
	Kind     string                 `json:"kind"`
	Scope    string                 `json:"scope"`
	Progress string                 `json:"progress"`
	Verify   *backup.VerifySnapshot `json:"verify,omitempty"`
	Retries  []backup.Retry         `json:"retries,omitempty"`
	Gaps     []model.ExportGap      `json:"gaps,omitempty"`
	Stopping bool                   `json:"stopping"`
	// Stage / StagingDir / Metrics expose the current stage, the configured
	// local staging directory and the per-unit performance breakdown.
	Stage      string             `json:"stage,omitempty"`
	StagingDir string             `json:"stagingDir,omitempty"`
	Metrics    *model.TaskMetrics `json:"metrics,omitempty"`
}
type runningTask struct {
	taskView
	cancel context.CancelCauseFunc
}

func (a *App) beginTask(v taskView) (context.Context, func(), error) {
	a.taskMu.Lock()
	defer a.taskMu.Unlock()
	if a.replacing {
		return nil, nil, errors.New("正在安装更新，请稍后再试")
	}
	if v.Version == "" {
		return nil, nil, errors.New("缺少任务版本")
	}
	for _, t := range a.tasks {
		if strings.EqualFold(t.Version, v.Version) {
			return nil, nil, fmt.Errorf("版本 %s 已在运行（#%s），未重复创建", v.Version, t.ID)
		}
	}
	ctx, cancel := context.WithCancelCause(a.ctx)
	v.ID = strings.TrimPrefix(backup.NewID(), "backup-")
	ctx = logging.WithTask(ctx, v.ID)
	t := &runningTask{taskView: v, cancel: cancel}
	a.tasks = append(a.tasks, t)
	logging.Default().WithTask(v.ID).Infof("任务", "#%s · %s · 版本 %s", v.ID, v.Source, v.Version)
	return ctx, func() {
		a.taskMu.Lock()
		a.tasks = slices.DeleteFunc(a.tasks, func(x *runningTask) bool { return x == t })
		a.taskMu.Unlock()
		cancel(nil)
	}, nil
}
func (a *App) snapshots() []taskView {
	a.taskMu.Lock()
	defer a.taskMu.Unlock()
	views := make([]taskView, 0, len(a.tasks))
	for _, t := range a.tasks {
		v := t.taskView
		v.Retries = slices.Clone(v.Retries)
		v.Gaps = slices.Clone(v.Gaps)
		if v.Metrics != nil {
			cp := *v.Metrics
			cp.Recent = slices.Clone(v.Metrics.Recent)
			v.Metrics = &cp
		}
		views = append(views, v)
	}
	return views
}
func (a *App) cancelTask(id, version string) (taskView, bool) {
	a.taskMu.Lock()
	defer a.taskMu.Unlock()
	for _, t := range a.tasks {
		if t.ID == id && t.Version == version {
			if t.Stopping {
				return t.taskView, false
			}
			t.Stopping = true
			t.cancel(model.ErrManuallyStopped)
			logging.Default().WithTask(id).Infof("任务", "#%s · 版本 %s · 手动停止", id, version)
			return t.taskView, true
		}
	}
	return taskView{}, false
}
func (a *App) setBackupProgress(p backup.Progress) {
	a.taskMu.Lock()
	defer a.taskMu.Unlock()
	for _, t := range a.tasks {
		if t.Version != p.ID {
			continue
		}
		if r := p.Retry; r != nil {
			t.Retries = slices.DeleteFunc(t.Retries, func(x backup.Retry) bool { return x.Table == r.Table && x.Day == r.Day })
			if !r.Next.IsZero() {
				t.Retries = append(t.Retries, *r)
			}
			return
		}
		if p.Gap != nil {
			t.Gaps = append(t.Gaps, *p.Gap)
			return
		}
		if p.StagingDir != "" {
			t.StagingDir = p.StagingDir
		}
		if p.Stage != "" {
			t.Stage = p.Stage
		}
		if p.Unit != nil {
			if t.Metrics == nil {
				t.Metrics = &model.TaskMetrics{}
			}
			addUnitMetrics(t.Metrics, p.Unit)
		}
		t.Verify = p.Verify
		if p.Verify != nil {
			p.Done, p.Total = p.Verify.VerifiedFiles, p.Verify.TotalFiles
		}
		if p.Unit == nil && p.Stage != "" && p.Done == 0 && p.Total == 0 && p.Verify == nil {
			// Stage-only progress updates do not carry completed counts; keep
			// the previous progress line meaningful and only surface the stage.
			return
		}
		t.Progress = fmt.Sprintf("%d/%d · %s %s", p.Done, p.Total, p.Table, p.Message)
	}
}
func (a *App) setRestoreProgress(p restore.Progress) {
	a.taskMu.Lock()
	defer a.taskMu.Unlock()
	for _, t := range a.tasks {
		if t.Version == p.ID {
			t.Progress = fmt.Sprintf("%d/%d · %s %s", p.Done, p.Total, p.Table, p.Message)
		}
	}
}

func (a *App) startBackup(c Config, req model.BackupRequest, source string) (model.BackupManifest, error) {
	scope := req.Database
	if req.DateRange.Enabled() {
		scope += " · " + req.DateRange.From.Format("2006-01-02") + " 至 " + req.DateRange.To.Format("2006-01-02") + "（不含）"
	}
	v := taskView{Kind: "backup", Source: source, Version: backup.NewID(), Scope: scope, Progress: "正在启动备份", StagingDir: a.stagingDirFor(c)}
	ctx, end, err := a.beginTask(v)
	if err != nil {
		return model.BackupManifest{}, err
	}
	defer end()
	b, _, err := a.servicesFor(c, req.ProfileID)
	if err != nil {
		return model.BackupManifest{}, err
	}
	b.NewVersion = v.Version
	return b.Start(ctx, req)
}
