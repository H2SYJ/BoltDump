//go:build !windows

package app

import (
	"errors"
	"os"
	"path/filepath"
)

func defaultExecutablePath() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	return filepath.Abs(exe)
}

func defaultSpawnNewProcess(string, int) error {
	return errors.New("自动安装更新仅支持 Windows 64 位版本")
}

func defaultReplaceExecutable(string, string, int, func(string, int) error) error {
	return errors.New("自动安装更新仅支持 Windows 64 位版本")
}
