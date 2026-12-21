//go:build windows

package app

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
}

func readTestFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestReplaceAndLaunchExecutable(t *testing.T) {
	dir := t.TempDir()
	exePath := filepath.Join(dir, "boltdump.exe")
	stagedPath := filepath.Join(dir, "staged.exe")
	writeTestFile(t, exePath, "old-binary")
	writeTestFile(t, stagedPath, "new-binary")

	var spawnedExe string
	var spawnedPID int
	err := replaceAndLaunchExecutable(exePath, stagedPath, 987, func(path string, oldPID int) error {
		spawnedExe = path
		spawnedPID = oldPID
		if got := readTestFile(t, path); got != "new-binary" {
			return errors.New("spawned exe is not new binary")
		}
		if got := readTestFile(t, exePath+".old"); got != "old-binary" {
			return errors.New("old backup missing before spawn")
		}
		if _, err := os.Stat(exePath + ".new"); !os.IsNotExist(err) {
			return errors.New("new temp file should already be renamed")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("replace failed: %v", err)
	}
	if spawnedExe != exePath || spawnedPID != 987 {
		t.Fatalf("spawn args = %q/%d", spawnedExe, spawnedPID)
	}
	if got := readTestFile(t, exePath); got != "new-binary" {
		t.Fatalf("current exe = %q", got)
	}
	if got := readTestFile(t, exePath+".old"); got != "old-binary" {
		t.Fatalf("backup exe = %q", got)
	}
	if _, err := os.Stat(exePath + ".new"); !os.IsNotExist(err) {
		t.Fatalf(".new should be gone, err=%v", err)
	}
	if got := readTestFile(t, stagedPath); got != "new-binary" {
		t.Fatalf("staged file should remain untouched, got %q", got)
	}
}

func TestReplaceAndLaunchExecutableSpawnFailureRollsBack(t *testing.T) {
	dir := t.TempDir()
	exePath := filepath.Join(dir, "boltdump.exe")
	stagedPath := filepath.Join(dir, "staged.exe")
	writeTestFile(t, exePath, "old-binary")
	writeTestFile(t, stagedPath, "new-binary")

	err := replaceAndLaunchExecutable(exePath, stagedPath, 1, func(string, int) error {
		return errors.New("spawn boom")
	})
	if err == nil || !strings.Contains(err.Error(), "已恢复原程序") {
		t.Fatalf("expected rollback error, got %v", err)
	}
	if got := readTestFile(t, exePath); got != "old-binary" {
		t.Fatalf("current exe after rollback = %q", got)
	}
	for _, suffix := range []string{".old", ".new"} {
		if _, err := os.Stat(exePath + suffix); !os.IsNotExist(err) {
			t.Fatalf("%s should be absent after rollback, err=%v", suffix, err)
		}
	}
}

func TestReplaceAndLaunchExecutableMissingStagedLeavesCurrentUntouched(t *testing.T) {
	dir := t.TempDir()
	exePath := filepath.Join(dir, "boltdump.exe")
	writeTestFile(t, exePath, "old-binary")
	err := replaceAndLaunchExecutable(exePath, filepath.Join(dir, "missing.exe"), 1, func(string, int) error {
		t.Fatal("spawn must not run without staged file")
		return nil
	})
	if err == nil {
		t.Fatal("expected missing staged error")
	}
	if got := readTestFile(t, exePath); got != "old-binary" {
		t.Fatalf("current exe changed: %q", got)
	}
	for _, suffix := range []string{".old", ".new"} {
		if _, err := os.Stat(exePath + suffix); !os.IsNotExist(err) {
			t.Fatalf("%s should not exist, err=%v", suffix, err)
		}
	}
}
