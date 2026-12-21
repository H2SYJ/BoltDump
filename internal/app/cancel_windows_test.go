//go:build windows

package app

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/model"
)

// The cancel endpoint must be idempotent: with nothing running it answers
// success without touching anything, and a repeated cancel of one task is
// journaled exactly once.
func TestCancelTaskIsIdempotent(t *testing.T) {
	t.Setenv("APPDATA", t.TempDir())
	a, err := New()
	if err != nil {
		t.Fatal(err)
	}
	body := "{}"
	post := func() int {
		w := httptest.NewRecorder()
		a.api(w, httptest.NewRequest("POST", "/api/tasks/cancel", strings.NewReader(body)))
		if w.Code != 200 {
			t.Fatalf("cancel must never fail, got %d: %s", w.Code, w.Body.String())
		}
		return w.Code
	}
	post() // no task running: idempotent no-op
	if entries := a.journal.list(); len(entries) != 0 {
		t.Fatalf("no-op cancel must not journal, got %+v", entries)
	}
	ctx, end, err := a.beginTask(taskView{Kind: "backup", Source: "手动备份", Version: "b"})
	if err != nil {
		t.Fatal(err)
	}
	body = `{"id":"` + a.snapshots()[0].ID + `","version":"b"}`
	post() // first cancel: stops the task
	if !errors.Is(context.Cause(ctx), model.ErrManuallyStopped) {
		t.Fatalf("cancel cause missing: %v", context.Cause(ctx))
	}
	post() // repeated cancel of the same task: no extra journal entry
	entries := a.journal.list()
	if len(entries) != 1 || entries[0].Message != "成功" || entries[0].Category != "备份 · 用户手动停止" {
		t.Fatalf("expected one manual-stop entry, got %+v", entries)
	}
	end()
	post() // task already finished: no-op again
	if len(a.journal.list()) != 1 {
		t.Fatal("finished task must not journal another entry")
	}
}

// A restore task reports its kind so the log reads "恢复 · 用户手动停止".
func TestCancelRestoreTaskCategory(t *testing.T) {
	t.Setenv("APPDATA", t.TempDir())
	a, err := New()
	if err != nil {
		t.Fatal(err)
	}
	_, end, err := a.beginTask(taskView{Kind: "restore", Source: "手动恢复", Version: "r"})
	if err != nil {
		t.Fatal(err)
	}
	body := `{"id":"` + a.snapshots()[0].ID + `","version":"r"}`
	defer end()
	w := httptest.NewRecorder()
	a.api(w, httptest.NewRequest("POST", "/api/tasks/cancel", strings.NewReader(body)))
	if w.Code != 200 {
		t.Fatalf("cancel must never fail, got %d", w.Code)
	}
	entries := a.journal.list()
	if len(entries) != 1 || entries[0].Category != "恢复 · 用户手动停止" {
		t.Fatalf("wrong category: %+v", entries)
	}
	// Acceptance 3: the log must carry the leftover staging-table warning,
	// mirroring the confirm dialog.
	if !strings.Contains(entries[0].Message, "_boltdump_") || !strings.Contains(entries[0].Message, "残留") {
		t.Fatalf("restore stop log must warn about leftover _boltdump_ staging tables, got %q", entries[0].Message)
	}
}
