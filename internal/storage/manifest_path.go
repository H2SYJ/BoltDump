package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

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
	if manifest.ID == "" {
		return nil, model.BackupManifest{}, "", errors.New("清单缺少备份 ID")
	}
	if manifest.ID != id {
		return nil, model.BackupManifest{}, "", fmt.Errorf("清单 ID 与目录名不一致：目录 %q，清单 %q", id, manifest.ID)
	}
	if manifest.Database == "" {
		return nil, model.BackupManifest{}, "", errors.New("清单缺少源数据库")
	}
	if manifest.Source == "" {
		return nil, model.BackupManifest{}, "", errors.New("清单缺少源连接信息")
	}
	if manifest.Status == "" {
		return nil, model.BackupManifest{}, "", errors.New("清单缺少当前状态")
	}
	if len(manifest.Tables) == 0 {
		return nil, model.BackupManifest{}, "", errors.New("清单缺少备份表信息")
	}
	expected := filepath.Join(root, "backups", manifest.ID, "manifest.json")
	if !strings.EqualFold(filepath.Clean(expected), path) {
		return nil, model.BackupManifest{}, "", errors.New("清单路径与备份目录结构不一致")
	}
	return &Store{Root: filepath.Clean(root)}, manifest, path, nil
}
