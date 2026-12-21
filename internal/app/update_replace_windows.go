//go:build windows

package app

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

func defaultExecutablePath() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	abs, err := filepath.Abs(exe)
	if err != nil {
		return "", err
	}
	return abs, nil
}

// defaultSpawnNewProcess starts the freshly placed executable detached. The
// --wait-pid argument makes the new process wait until this old process has
// left the single-instance mutex before it tries to become primary.
func defaultSpawnNewProcess(exe string, oldPID int) error {
	cmd := exec.Command(exe, fmt.Sprintf("--wait-pid=%d", oldPID))
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: 0x00000200}
	if err := cmd.Start(); err != nil {
		return err
	}
	return cmd.Process.Release()
}

func defaultReplaceExecutable(exePath, stagedPath string, oldPID int, spawn func(string, int) error) error {
	return replaceAndLaunchExecutable(exePath, stagedPath, oldPID, spawn)
}

// replaceAndLaunchExecutable keeps the current program intact until the new
// copy is fully written next to it. On Windows a running executable cannot be
// overwritten, but it can be renamed within the same directory:
//
//	copy staged -> boltdump.exe.new
//	rename boltdump.exe -> boltdump.exe.old
//	rename boltdump.exe.new -> boltdump.exe
//	start boltdump.exe --wait-pid <old>
//
// A failure before the final rename restores the original name; a spawn
// failure also rolls the names back so the directory never ends up missing
// boltdump.exe.
func replaceAndLaunchExecutable(exePath, stagedPath string, oldPID int, spawn func(string, int) error) error {
	if stringsTrim(exePath) == "" || stringsTrim(stagedPath) == "" {
		return errors.New("缺少当前程序或更新包路径")
	}
	exePath, err := filepath.Abs(exePath)
	if err != nil {
		return fmt.Errorf("解析当前程序路径失败：%w", err)
	}
	info, err := os.Stat(exePath)
	if err != nil {
		return fmt.Errorf("找不到当前程序文件：%w", err)
	}
	if info.IsDir() {
		return errors.New("当前程序路径不是文件")
	}
	stagedInfo, err := os.Stat(stagedPath)
	if err != nil || stagedInfo.IsDir() {
		return errors.New("更新包文件不存在，请重新下载更新")
	}
	dir := filepath.Dir(exePath)
	if err := probeWritableDir(dir); err != nil {
		return fmt.Errorf("程序所在目录不可写，请将 boltdump.exe 移到可写目录或手动下载更新：%w", err)
	}
	if spawn == nil {
		spawn = defaultSpawnNewProcess
	}

	newPath := exePath + ".new"
	oldPath := exePath + ".old"
	if err := os.Remove(newPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("无法清理旧的临时更新文件：%w", err)
	}
	if err := copyFileSynced(stagedPath, newPath); err != nil {
		_ = os.Remove(newPath)
		return fmt.Errorf("无法准备新版本程序文件：%w", err)
	}
	if err := os.Remove(oldPath); err != nil && !os.IsNotExist(err) {
		_ = os.Remove(newPath)
		return fmt.Errorf("无法清理旧的程序备份：%w", err)
	}
	if err := os.Rename(exePath, oldPath); err != nil {
		_ = os.Remove(newPath)
		return fmt.Errorf("无法替换当前程序文件：%w", err)
	}
	if err := os.Rename(newPath, exePath); err != nil {
		if restoreErr := os.Rename(oldPath, exePath); restoreErr != nil {
			return fmt.Errorf("替换程序失败且恢复原程序失败：%v（原程序保留为 %s）", restoreErr, oldPath)
		}
		_ = os.Remove(newPath)
		return fmt.Errorf("替换程序失败，已恢复原程序：%w", err)
	}
	if err := spawn(exePath, oldPID); err != nil {
		if removeErr := os.Remove(exePath); removeErr != nil {
			return fmt.Errorf("启动新版本失败且无法还原：%v；原程序保留为 %s", removeErr, oldPath)
		}
		if restoreErr := os.Rename(oldPath, exePath); restoreErr != nil {
			return fmt.Errorf("启动新版本失败且恢复原程序失败：%v（原程序保留为 %s）", restoreErr, oldPath)
		}
		return fmt.Errorf("启动新版本失败，已恢复原程序：%w", err)
	}
	return nil
}

func probeWritableDir(dir string) error {
	f, err := os.CreateTemp(dir, ".boltdump-update-probe-*")
	if err != nil {
		return err
	}
	name := f.Name()
	closeErr := f.Close()
	removeErr := os.Remove(name)
	if closeErr != nil {
		return closeErr
	}
	if removeErr != nil {
		return removeErr
	}
	return nil
}

func copyFileSynced(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	syncErr := out.Sync()
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func stringsTrim(s string) string {
	start, end := 0, len(s)
	for start < end && (s[start] == ' ' || s[start] == '\t' || s[start] == '\r' || s[start] == '\n') {
		start++
	}
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t' || s[end-1] == '\r' || s[end-1] == '\n') {
		end--
	}
	return s[start:end]
}
