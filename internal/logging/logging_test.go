package logging

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The log file must be parsable back into events in the documented
// "时间 | 级别 | 模块 | 消息" format, and Tail must filter by level and page
// backwards through ByteOff cursors.
func TestTailLevelsAndPaging(t *testing.T) {
	l, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for i := 0; i < 5; i++ {
		l.Debugf("调试", "debug-%d", i)
		l.Infof("备份", "info-%d", i)
	}
	l.Warnf("恢复", "warn")
	l.Errorf("恢复", "fail")

	page := l.Tail(100, Info, 0)
	if len(page.Events) != 7 || page.More {
		t.Fatalf("info page: %+v", page.Events)
	}
	if page.Events[0].Level != "error" || page.Events[6].Level != "info" {
		t.Fatalf("newest-first ordering broken: %+v", page.Events)
	}
	for _, ev := range page.Events {
		if ev.Level == "debug" || ev.Message == "" || ev.Time.IsZero() {
			t.Fatalf("bad event: %+v", ev)
		}
	}

	warn := l.Tail(100, Warn, 0)
	if len(warn.Events) != 2 || warn.Events[0].Level != "error" || warn.Events[1].Level != "warn" {
		t.Fatalf("warn filter: %+v", warn.Events)
	}

	all := l.Tail(100, Debug, 0)
	if len(all.Events) != 12 {
		t.Fatalf("debug filter: %d", len(all.Events))
	}

	first := l.Tail(4, Debug, 0)
	if len(first.Events) != 4 || !first.More || first.Cursor == 0 {
		t.Fatalf("first page: %+v", first)
	}
	rest := l.Tail(4, Debug, first.Cursor)
	if len(rest.Events) != 4 || !rest.More {
		t.Fatalf("second page: %+v", rest)
	}
	if rest.Events[0].ByteOff >= first.Events[len(first.Events)-1].ByteOff {
		t.Fatal("cursor must page strictly backwards")
	}
	last := l.Tail(100, Debug, rest.Cursor)
	if len(last.Events) != 4 || last.More {
		t.Fatalf("last page: %+v more=%v", last.Events, last.More)
	}
	// No duplicate events across pages.
	seen := map[int64]bool{}
	for _, ev := range append(append(append([]Event{}, first.Events...), rest.Events...), last.Events...) {
		if seen[ev.ByteOff] {
			t.Fatalf("duplicate event across pages: %+v", ev)
		}
		seen[ev.ByteOff] = true
	}
}

// Newlines in a message must not corrupt the one-line-per-entry format.
func TestMessageNewlineEscape(t *testing.T) {
	l, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.Infof("测试", "a\nb\rc")
	page := l.Tail(10, Debug, 0)
	if len(page.Events) != 1 || !strings.Contains(page.Events[0].Message, "a") {
		t.Fatalf("%+v", page.Events)
	}
	entries, _ := os.ReadDir(l.Dir())
	data, _ := os.ReadFile(filepath.Join(l.Dir(), entries[0].Name()))
	if strings.Count(string(data), "\n") != 1 {
		t.Fatalf("one entry must stay one line: %q", data)
	}
}

// Crossing a local date boundary rolls the log into a new day file, and
// pruning drops files older than the 30-day retention window.
func TestRotationAndRetention(t *testing.T) {
	dir := t.TempDir()
	old := filepath.Join(dir, "boltdump-"+time.Now().AddDate(0, 0, -31).Format("20060102")+".log")
	if err := os.WriteFile(old, []byte("stale\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatal("stale file survived pruning")
	}
	l.Infof("测试", "today")
	files := l.dayFiles()
	if len(files) != 1 || !strings.HasPrefix(files[0], "boltdump-"+time.Now().Format("20060102")) {
		t.Fatalf("one file per real day: %v", files)
	}
	page := l.Tail(10, Debug, 0)
	if len(page.Events) != 1 {
		t.Fatalf("%+v", page.Events)
	}
}

// Tail over several day files pages oldest→newest across the boundary and
// caps one page's newest-file read at readChunk bytes.
func TestMultiDayPaging(t *testing.T) {
	dir := t.TempDir()
	yesterday := time.Now().AddDate(0, 0, -1)
	prev := filepath.Join(dir, "boltdump-"+yesterday.Format("20060102")+".log")
	var lines strings.Builder
	for i := 0; i < 10; i++ {
		lines.WriteString(fmt.Sprintf("%s | info | 备份 | day-old-%d\n", yesterday.Format("2006-01-02 15:04:05"), i))
	}
	if err := os.WriteFile(prev, []byte(lines.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for i := 0; i < 3; i++ {
		l.Infof("备份", "today-%d", i)
	}
	page := l.Tail(4, Info, 0)
	if len(page.Events) != 4 || !page.More {
		t.Fatalf("%+v more=%v", page.Events, page.More)
	}
	if !strings.HasPrefix(page.Events[3].Message, "day-old-") {
		t.Fatalf("page should reach into yesterday: %+v", page.Events[3])
	}
	next := l.Tail(100, Info, page.Cursor)
	if len(next.Events) != 9 || next.More {
		t.Fatalf("remaining rows: %d more=%v", len(next.Events), next.More)
	}
}

// Regression for the same-day "load earlier" defect: paging through a
// multi-hundred-KB day file must visit every row exactly once — reads are
// windowed (readChunk each), so correctness across window boundaries is
// what keeps the bounded reads honest.
func TestTailWindowedPagingLargeFile(t *testing.T) {
	dir := t.TempDir()
	today := time.Now()
	const total = 9000 // ~720 KB — spans three 256 KB read windows
	var b strings.Builder
	for i := 0; i < total; i++ {
		fmt.Fprintf(&b, "%s | info | 备份 | row-%06d\n", today.Format("2006-01-02 15:04:05"), i)
	}
	if err := os.WriteFile(filepath.Join(dir, "boltdump-"+today.Format("20060102")+".log"), []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	seen := map[int64]bool{}
	var before int64
	count, pages := 0, 0
	for {
		page := l.Tail(200, Info, before)
		pages++
		for _, ev := range page.Events {
			if before > 0 && ev.ByteOff >= before {
				t.Fatalf("event at/after cursor: %d >= %d", ev.ByteOff, before)
			}
			if seen[ev.ByteOff] {
				t.Fatalf("duplicate row across pages: %+v", ev)
			}
			seen[ev.ByteOff] = true
			count++
		}
		if !page.More {
			break
		}
		if page.Cursor == 0 || page.Cursor == before {
			t.Fatalf("cursor not progressing: before=%d cursor=%d", before, page.Cursor)
		}
		before = page.Cursor
		if pages > 300 {
			t.Fatal("paging did not terminate")
		}
	}
	if count != total {
		t.Fatalf("rows lost across windowed paging: %d/%d", count, total)
	}
}

// A sparse level filter must reach back through consecutive windows within
// the same call (bounded by maxScanBytes) instead of returning an empty
// page that leaves history unreachable.
func TestTailSparseFilterContinuation(t *testing.T) {
	dir := t.TempDir()
	today := time.Now()
	var b strings.Builder
	fmt.Fprintf(&b, "%s | error | 恢复 | needle\n", today.Format("2006-01-02 15:04:05"))
	for i := 0; i < 6000; i++ { // ~480 KB of newer info rows — two windows
		fmt.Fprintf(&b, "%s | info | 备份 | filler-%06d\n", today.Format("2006-01-02 15:04:05"), i)
	}
	if err := os.WriteFile(filepath.Join(dir, "boltdump-"+today.Format("20060102")+".log"), []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	page := l.Tail(10, Error, 0)
	if len(page.Events) != 1 || page.Events[0].Message != "needle" {
		t.Fatalf("sparse filter must reach earlier windows: %+v", page.Events)
	}
	if page.More {
		t.Fatal("file fully consumed — nothing left")
	}
}

// LatestSignature must change when a line is appended so the UI only reads
// the log when there is something new.
func TestSignatureChanges(t *testing.T) {
	l, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	empty := l.LatestSignature()
	if empty.File != "" {
		t.Fatalf("unexpected signature: %+v", empty)
	}
	l.Infof("测试", "one")
	first := l.LatestSignature()
	if first.File == "" || first.Size == 0 {
		t.Fatalf("%+v", first)
	}
	l.Infof("测试", "two")
	second := l.LatestSignature()
	if second == first || second.Size <= first.Size {
		t.Fatalf("signature must grow: %+v -> %+v", first, second)
	}
}

// A nil default logger (headless callers / tests) must be a safe no-op.
func TestNilDefaultSafe(t *testing.T) {
	l := Default()
	l.Infof("x", "y")
	l.Errorf("x", "y")
	l.Close()
	if p := l.Tail(1, Debug, 0); len(p.Events) != 0 || p.More {
		t.Fatalf("%+v", p)
	}
	if s := l.LatestSignature(); s != (Signature{}) {
		t.Fatalf("%+v", s)
	}
}
