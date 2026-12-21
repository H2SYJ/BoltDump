package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/H2SYJ/BoltDump/internal/model"
)

// NormalizeManifestPath removes optional surrounding quotes and validates that
// the caller supplied an absolute path to a manifest.json file.
func NormalizeManifestPath(raw string) (string, error) {
	path := strings.TrimSpace(raw)
	if len(path) >= 2 {
		first, last := path[0], path[len(path)-1]
		if (first == '"' && last == '"') || (first == '\'' && last == '\'') {
			path = strings.TrimSpace(path[1 : len(path)-1])
		}
	}
	if path == "" {
		return "", errors.New("清单路径不能为空")
	}
	if !filepath.IsAbs(path) {
		return "", errors.New("清单路径必须是绝对路径或 UNC 路径")
	}
	path = filepath.Clean(path)
	if !strings.EqualFold(filepath.Base(path), "manifest.json") {
		return "", errors.New("请选择名为 manifest.json 的清单文件")
	}
	return path, nil
}

// ReadManifestPath reads and validates one manifest without creating or
// changing any destination directory. The returned Store is rooted at the
// manifest's backup root and can be used for a one-shot resume.
func ReadManifestPath(raw string) (*Store, model.BackupManifest, string, error) {
	path, err := NormalizeManifestPath(raw)
	if err != nil {
		return nil, model.BackupManifest{}, "", err
	}
	manifestDir := filepath.Dir(path)
	backupsDir := filepath.Dir(manifestDir)
	if !strings.EqualFold(filepath.Base(backupsDir), "backups") {
		return nil, model.BackupManifest{}, "", errors.New("清单路径必须符合 <root>\\backups\\<id>\\manifest.json 结构")
	}
	root := filepath.Dir(backupsDir)
	id := filepath.Base(manifestDir)
	if id == "" || id == "." || id == string(filepath.Separator) {
		return nil, model.BackupManifest{}, "", errors.New("清单所在备份目录无效")
	}
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, model.BackupManifest{}, "", errors.New("清单文件不存在")
		}
		return nil, model.BackupManifest{}, "", fmt.Errorf("无法访问清单文件：%w", err)
	}
	if info.IsDir() {
		return nil, model.BackupManifest{}, "", errors.New("清单路径必须指向文件")
	}
	release := acquirePathLock(path, false)
	data, err := os.ReadFile(path)
	release()
	if err != nil {
		return nil, model.BackupManifest{}, "", fmt.Errorf("无法读取清单文件：%w", err)
	}
	var manifest model.BackupManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, model.BackupManifest{}, "", fmt.Errorf("清单 JSON 损坏：%w", err)
	}
	if err := ValidateResumeManifest(id, manifest); err != nil {
		return nil, model.BackupManifest{}, "", err
	}
	store := &Store{Root: filepath.Clean(root)}
	if canonicalPathKey(store.ManifestPath(id)) != canonicalPathKey(path) {
		return nil, model.BackupManifest{}, "", errors.New("清单路径与备份目录结构不一致")
	}
	return store, manifest, path, nil
}

// ValidateResumeManifest checks the persisted plan both on preview and after
// Resume reopens it. Pending tables need no SQL or data file yet.
func ValidateResumeManifest(id string, m model.BackupManifest) error {
	if strings.TrimSpace(m.ID) == "" {
		return errors.New("清单缺少备份 ID")
	}
	if m.ID != id {
		return fmt.Errorf("清单 ID 与目录名不一致：目录 %q，清单 %q", id, m.ID)
	}
	if SafePart(id) != id {
		return errors.New("备份 ID 含不支持的字符，无法在原目录读写清单")
	}
	if strings.TrimSpace(m.Database) == "" {
		return errors.New("清单缺少源数据库")
	}
	if strings.TrimSpace(m.Source) == "" {
		return errors.New("清单缺少源连接信息")
	}
	switch m.Status {
	case model.BackupRunning, model.BackupInterrupted, model.BackupFailed, model.BackupCompleted:
	default:
		return errors.New("清单缺少当前状态或状态无效")
	}
	if len(m.Tables) == 0 {
		return errors.New("清单缺少备份表信息")
	}
	seen := make(map[string]bool, len(m.Tables))
	for i, table := range m.Tables {
		if strings.TrimSpace(table.Name) == "" {
			return fmt.Errorf("清单第 %d 张表缺少表名", i+1)
		}
		key := strings.ToLower(SafePart(table.Name))
		if seen[key] {
			return fmt.Errorf("清单中表 %q 的文件名重复", table.Name)
		}
		seen[key] = true
		if !validUnitStatus(table.Status) {
			return fmt.Errorf("清单中表 %q 缺少状态或状态无效", table.Name)
		}
		days := make(map[string]bool, len(table.Slices))
		for _, slice := range table.Slices {
			if !validUnitStatus(slice.Status) {
				return fmt.Errorf("清单中表 %q 的切片状态无效", table.Name)
			}
			if _, err := time.Parse(time.DateOnly, slice.Day); err != nil || days[slice.Day] {
				return fmt.Errorf("清单中表 %q 的切片日期无效或重复", table.Name)
			}
			days[slice.Day] = true
			for _, file := range slice.Days {
				if file.Date != slice.Day || strings.TrimSpace(file.File) == "" {
					return fmt.Errorf("清单中表 %q 的切片文件与日期不符或缺少路径", table.Name)
				}
			}
		}
		for _, file := range table.DateFiles {
			if _, err := time.Parse(time.DateOnly, file.Date); err != nil || strings.TrimSpace(file.File) == "" {
				return fmt.Errorf("清单中表 %q 的日期文件缺少有效日期或路径", table.Name)
			}
		}
	}
	return nil
}

func validUnitStatus(status model.TableStatus) bool {
	switch status {
	case model.TablePending, model.TableInProgress, model.TableCompleted, model.TableFailed:
		return true
	}
	return false
}
