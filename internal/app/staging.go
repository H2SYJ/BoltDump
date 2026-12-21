package app

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/H2SYJ/BoltDump/internal/backup"
	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

// defaultStagingDir is the local staging directory used when the user has not
// chosen one: next to config.json, on the user's local profile volume.
func (a *App) defaultStagingDir() string {
	return filepath.Join(filepath.Dir(a.path), "staging")
}

// stagingDirFor resolves the configured staging directory or the default.
func (a *App) stagingDirFor(c Config) string {
	if dir := strings.TrimSpace(c.StagingDir); dir != "" {
		return filepath.Clean(dir)
	}
	return a.defaultStagingDir()
}

// validateLocalStagingDir accepts only an absolute local disk directory.
// Network shares are rejected because staging must be a local volume.
func validateLocalStagingDir(raw string) (string, error) {
	dir := strings.TrimSpace(raw)
	if dir == "" {
		return "", errors.New("请填写本地中转目录")
	}
	if storage.IsNetworkPath(dir) {
		return "", errors.New("本地中转目录必须是本机磁盘目录，不能使用网络共享路径")
	}
	if !filepath.IsAbs(dir) {
		return "", errors.New("本地中转目录必须是绝对路径（例如 D:\\BoltDumpStaging）")
	}
	return filepath.Clean(dir), nil
}

// stagingStatus reports the resolved staging directory and free space so
// settings and task detail cards can show the current location and warn
// before a backup starts.
func (a *App) stagingStatus(c Config) map[string]any {
	dir := a.stagingDirFor(c)
	minFree := backup.DefaultMinStagingFree
	out := map[string]any{
		"dir":          dir,
		"minFreeBytes": minFree,
		"ok":           false,
	}
	if storage.IsNetworkPath(dir) {
		out["error"] = "本地中转目录必须是本机磁盘目录，不能使用网络共享路径"
		return out
	}
	if info, statErr := os.Stat(dir); statErr == nil {
		if !info.IsDir() {
			out["error"] = "本地中转目录不是文件夹：" + dir
			return out
		}
	} else if !os.IsNotExist(statErr) {
		out["error"] = "无法访问本地中转目录：" + statErr.Error()
		return out
	}
	free, err := storage.FreeSpace(dir)
	if err != nil {
		out["error"] = "无法检查本地中转目录可用空间：" + err.Error()
		return out
	}
	out["freeBytes"] = free
	out["ok"] = free >= minFree
	if free < minFree {
		out["warning"] = fmt.Sprintf("可用空间不足：当前 %d 字节，至少需要 %d 字节", free, minFree)
	}
	return out
}

// addUnitMetrics folds one completed/failed/gap unit into the task aggregate.
// Stage timings are cumulative; TotalMs is cumulative unit wall time across
// units (not task flow time). Recent keeps the last 8 units for the detail card.
func addUnitMetrics(tm *model.TaskMetrics, u *model.UnitMetrics) {
	if tm == nil || u == nil {
		return
	}
	tm.QueueWaitMs += u.QueueWaitMs
	tm.RetryWaitMs += u.RetryWaitMs
	tm.QueryMs += u.QueryMs
	tm.ReadMs += u.ReadMs
	tm.LocalWriteMs += u.LocalWriteMs
	tm.FlushSyncMs += u.FlushSyncMs
	tm.CopyMs += u.CopyMs
	tm.CommitMs += u.CommitMs
	tm.ManifestMs += u.ManifestMs
	tm.Retries += u.Retries
	tm.Units++
	tm.Rows += u.Rows
	tm.Bytes += u.Bytes
	tm.TotalMs += u.TotalMs
	if u.Hint != "" {
		tm.Hint = u.Hint
	}
	snapshot := *u
	snapshot.Error = clickhouse.SafeReason(snapshot.Error)
	tm.Recent = append(tm.Recent, snapshot)
	if len(tm.Recent) > 8 {
		tm.Recent = tm.Recent[len(tm.Recent)-8:]
	}
}
