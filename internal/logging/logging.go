// Package logging implements BoltDump's leveled file log: one file per day
// under <config>/BoltDump/logs/boltdump-YYYYMMDD.log, kept for 30 days, in
// the line format "时间 | 级别 | 模块 | 消息". Task-scoped entries carry a
// structured task field before the message ("... | 模块 | task=#ID | 消息").
// The UI reads info and above; the file keeps everything down to debug.
//
// All writers serialize on one mutex, so concurrent backup/restore
// goroutines cannot interleave a line. The day file is resolved per write
// from the local date, so a boundary crossed mid-task simply appends to the
// new day's file without losing the entry.
package logging

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Level orders severity; a numeric value lets readers filter with a simple
// comparison (UI default: Info and above).
type Level int

const (
	Debug Level = iota
	Info
	Warn
	Error
)

func (l Level) String() string {
	switch l {
	case Debug:
		return "debug"
	case Info:
		return "info"
	case Warn:
		return "warn"
	case Error:
		return "error"
	default:
		return fmt.Sprintf("level%d", int(l))
	}
}

// ParseLevel resolves a level name (case-insensitive). Unknown names yield
// Info, the UI's minimum visible level, never a silent debug flood.
func ParseLevel(name string) Level {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "debug":
		return Debug
	case "warn", "warning":
		return Warn
	case "error":
		return Error
	default:
		return Info
	}
}

const (
	filePrefix = "boltdump-"
	fileExt    = ".log"
	// retentionDays bounds disk usage; files whose filename date is older
	// are pruned when a Logger opens.
	retentionDays = 30
	// readChunk caps how far back a single read window reaches; the UI
	// page size is far smaller, so one page never pulls a whole day into
	// memory.
	readChunk = 256 * 1024
	// maxScanBytes caps the total bytes one Tail call scans (4 windows), so
	// a sparse level filter can pull matching rows from up to ~1 MB back in
	// one request while a single response never blocks on a huge day file.
	maxScanBytes = 4 * readChunk
	// maxLine keeps a single malformed or hostile line from exploding the
	// parsed-event memory.
	maxLine = 64 * 1024
)

var fileName = regexp.MustCompile(`^` + filePrefix + `(\d{8})` + fileExt + `$`)

// Event is one parsed log line. ByteOff is the entry's starting byte offset
// combined with the filename date; it doubles as a stable pagination cursor.
type Event struct {
	Time    time.Time `json:"Time"`
	Level   string    `json:"Level"`
	Module  string    `json:"Module"`
	Task    string    `json:"Task,omitempty"`
	Table   string    `json:"Table,omitempty"`
	Day     string    `json:"Day,omitempty"`
	Message string    `json:"Message"`
	ByteOff int64     `json:"byteOff"`
}

// TaskLogger writes entries carrying a structured task identifier so the UI
// and /api/logs?task= can isolate one task's export/verify/retry/gap/stop log
// timeline. An empty task writes the classic four-column line.
type TaskLogger struct {
	l     *Logger
	task  string
	table string
	day   string
}

type taskContextKey struct{}

func normalizeTask(task string) string {
	task = strings.TrimSpace(task)
	task = strings.TrimPrefix(task, "#")
	return strings.TrimSpace(task)
}

// WithTask attaches the execution task ID to log entries written through the
// returned logger; a nil logger remains a safe no-op.
func (l *Logger) WithTask(task string) *TaskLogger {
	return &TaskLogger{l: l, task: normalizeTask(task)}
}

// Unit scopes further entries to one table (and optional day label), without
// mutating the receiver, so sibling units can log from separate goroutines.
func (t *TaskLogger) Unit(table, day string) *TaskLogger {
	if t == nil {
		return nil
	}
	cp := *t
	cp.table = strings.TrimSpace(table)
	cp.day = strings.TrimSpace(day)
	return &cp
}

// WithTask stores the execution task ID on ctx so services can tag every log
// entry emitted while working on that task.
func WithTask(ctx context.Context, task string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, taskContextKey{}, normalizeTask(task))
}

// TaskFromContext returns the execution task ID attached to ctx, if any.
func TaskFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	task, _ := ctx.Value(taskContextKey{}).(string)
	return normalizeTask(task)
}

func (t *TaskLogger) Debugf(module, format string, args ...any) {
	if t == nil || t.l == nil {
		return
	}
	t.l.logScope(t.task, t.table, t.day, Debug, module, format, args...)
}
func (t *TaskLogger) Infof(module, format string, args ...any) {
	if t == nil || t.l == nil {
		return
	}
	t.l.logScope(t.task, t.table, t.day, Info, module, format, args...)
}
func (t *TaskLogger) Warnf(module, format string, args ...any) {
	if t == nil || t.l == nil {
		return
	}
	t.l.logScope(t.task, t.table, t.day, Warn, module, format, args...)
}
func (t *TaskLogger) Errorf(module, format string, args ...any) {
	if t == nil || t.l == nil {
		return
	}
	t.l.logScope(t.task, t.table, t.day, Error, module, format, args...)
}

// Page is one backward page of events, newest first. Cursor is the ByteOff
// of the oldest returned event; pass it as `before` for the next page.
// More reports whether entries may exist before it (it may read true when
// only lower-level entries remain — the next page then simply comes back
// empty with More=false).
type Page struct {
	Events []Event `json:"events"`
	Cursor int64   `json:"cursor"`
	More   bool    `json:"more"`
}

// default backs Default(): a no-op until SetDefault installs the app's
// file logger, so library code can log unconditionally without crashing
// tests or headless callers that never opened a log directory.
var defaultLogger atomic.Pointer[Logger]

func SetDefault(l *Logger) { defaultLogger.Store(l) }
func Default() *Logger     { return defaultLogger.Load() }

// Logger writes leveled entries to the daily log file. It never fails the
// caller: a filesystem error falls back to stderr so diagnostics survive a
// broken log directory.
//
// Each entry opens the day file in append mode, writes one line, and closes
// it. Log volume is low (one line per event or slice), so the syscall pair
// is cheap, and never holding a handle keeps the log directory removable on
// Windows even while a task is mid-write.
type Logger struct {
	mu     sync.Mutex
	dir    string
	failed bool
}

// Open creates dir if needed, prunes files older than the retention window,
// and returns a Logger ready to write today's file.
func Open(dir string) (*Logger, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l := &Logger{dir: dir}
	l.prune(time.Now())
	return l, nil
}

// Dir returns the log directory the Logger writes into.
func (l *Logger) Dir() string { return l.dir }

func (l *Logger) prune(now time.Time) {
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		return
	}
	cutoff := now.AddDate(0, 0, -retentionDays)
	for _, e := range entries {
		m := fileName.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		day, err := time.ParseInLocation("20060102", m[1], time.Local)
		if err != nil || day.Before(cutoff) {
			_ = os.Remove(filepath.Join(l.dir, e.Name()))
		}
	}
}

func (l *Logger) log(level Level, module, format string, args ...any) {
	l.logScope("", "", "", level, module, format, args...)
}

func (l *Logger) logScope(task, table, day string, level Level, module, format string, args ...any) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	msg := fmt.Sprintf(format, args...)
	// One entry, one line: embedded newlines would corrupt the line format
	// and the tail reader's cursor math.
	msg = strings.ReplaceAll(strings.ReplaceAll(msg, "\r\n", " ⏎ "), "\n", " ⏎ ")
	task = normalizeTask(task)
	table = strings.TrimSpace(table)
	day = strings.TrimSpace(day)
	line := fmt.Sprintf("%s | %s | %s | %s\n", now.Format("2006-01-02 15:04:05"), level, module, msg)
	if task != "" || table != "" || day != "" {
		var scopes []string
		if task != "" {
			scopes = append(scopes, "task=#"+task)
		}
		if table != "" {
			scopes = append(scopes, "table="+table)
		}
		if day != "" {
			scopes = append(scopes, "day="+day)
		}
		line = fmt.Sprintf("%s | %s | %s | %s | %s\n", now.Format("2006-01-02 15:04:05"), level, module, strings.Join(scopes, " | "), msg)
	}
	path := filepath.Join(l.dir, filePrefix+now.Format("20060102")+fileExt)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err == nil {
		_, err = f.WriteString(line)
		_ = f.Close()
	}
	if err != nil {
		if !l.failed {
			l.failed = true
			fmt.Fprintf(os.Stderr, "无法写入日志文件 %s: %v\n", path, err)
		}
		fmt.Fprint(os.Stderr, line)
		return
	}
	l.failed = false
}

func (l *Logger) Debugf(module, format string, args ...any) { l.log(Debug, module, format, args...) }
func (l *Logger) Infof(module, format string, args ...any)  { l.log(Info, module, format, args...) }
func (l *Logger) Warnf(module, format string, args ...any)  { l.log(Warn, module, format, args...) }
func (l *Logger) Errorf(module, format string, args ...any) { l.log(Error, module, format, args...) }

// Close is a no-op kept for API symmetry: each write opens and closes its
// own handle, so nothing is ever held open.
func (l *Logger) Close() {}

// Signature identifies the newest log file's observable state. A change
// means new entries may exist; stable means the tail is unchanged — the UI
// compares this per poll tick instead of reading the file.
type Signature struct {
	File  string `json:"file"`
	Size  int64  `json:"size"`
	Mtime int64  `json:"mtime"`
}

// LatestSignature returns the newest day file's signature, or the zero
// value when no log file exists yet.
func (l *Logger) LatestSignature() Signature {
	if l == nil {
		return Signature{}
	}
	files := l.dayFiles()
	for i := len(files) - 1; i >= 0; i-- {
		if sig := fileSignature(filepath.Join(l.dir, files[i])); sig.File != "" {
			return sig
		}
	}
	return Signature{}
}

func fileSignature(path string) Signature {
	info, err := os.Stat(path)
	if err != nil {
		return Signature{}
	}
	return Signature{File: filepath.Base(path), Size: info.Size(), Mtime: info.ModTime().UnixNano()}
}

// dayFiles lists boltdump-YYYYMMDD.log names, ascending by filename date.
func (l *Logger) dayFiles() []string {
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		return nil
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && fileName.MatchString(e.Name()) {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)
	return files
}

// nameDay extracts the YYYYMMDD number encoded in a day file's name; the
// caller only passes names already matched by fileName.
func nameDay(name string) int64 {
	day, _ := strconv.ParseInt(name[len(filePrefix):len(filePrefix)+8], 10, 64)
	return day
}

// byteOff combines a filename date and byte offset into one ordered cursor:
// the date ranks files, the offset ranks lines within a file.
func byteOff(name string, off int64) int64 {
	return nameDay(name)*(1<<32) + off
}

var (
	linePattern      = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) \| (\w+) \| (.*?) \| (.*)$`)
	taskTokenPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]+$`)
)

// parseLine parses one raw log line; unparseable lines return false. The
// optional leading "task=#ID | table=T | day=D | " scope segments carry
// structured identifiers without breaking legacy four-column lines.
func parseLine(line string) (Event, bool) {
	if len(line) > maxLine {
		line = line[:maxLine]
	}
	m := linePattern.FindStringSubmatch(strings.TrimRight(line, "\r"))
	if m == nil {
		return Event{}, false
	}
	t, err := time.ParseInLocation("2006-01-02 15:04:05", m[1], time.Local)
	if err != nil {
		return Event{}, false
	}
	ev := Event{Time: t, Level: m[2], Module: m[3], Message: m[4]}
	rest := ev.Message
	for {
		idx := strings.Index(rest, " | ")
		var seg string
		if idx < 0 {
			seg = rest
		} else {
			seg = rest[:idx]
		}
		matched := false
		switch {
		case strings.HasPrefix(seg, "task="):
			if task := normalizeTask(strings.TrimPrefix(seg, "task=")); task != "" && taskTokenPattern.MatchString(task) {
				ev.Task = task
				matched = true
			}
		case strings.HasPrefix(seg, "table="):
			if table := strings.TrimSpace(strings.TrimPrefix(seg, "table=")); table != "" && taskTokenPattern.MatchString(table) {
				ev.Table = table
				matched = true
			}
		case strings.HasPrefix(seg, "day="):
			if day := strings.TrimSpace(strings.TrimPrefix(seg, "day=")); day != "" && taskTokenPattern.MatchString(day) {
				ev.Day = day
				matched = true
			}
		}
		if !matched || idx < 0 {
			break
		}
		rest = rest[idx+len(" | "):]
	}
	if ev.Task != "" || ev.Table != "" || ev.Day != "" {
		ev.Message = rest
	}
	return ev, true
}

// fileEvents reads the [from, to) byte range of one day file (to<0 = EOF)
// and returns parsed events in file order with their ByteOff cursor values.
// A `from` landing mid-line skips the partial head line; a `to` cutting a
// line drops the partial tail — that line belongs to the previous page.
// head reports whether bytes before the first returned event may hold
// earlier entries — i.e. the read window was truncated at its start. A
// `to` bound below EOF is only the caller's cursor boundary, not evidence
// of earlier entries.
func fileEvents(path, name string, from, to int64) (events []Event, head bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, false, err
	}
	size := info.Size()
	if to < 0 || to > size {
		to = size
	}
	if from < 0 {
		from = 0
	}
	if from >= to {
		return nil, to > 0, nil
	}
	head = from > 0
	if _, err = f.Seek(from, io.SeekStart); err != nil {
		return nil, false, err
	}
	buf := make([]byte, to-from)
	n, err := io.ReadFull(f, buf)
	if err != nil && err != io.ErrUnexpectedEOF {
		return nil, false, err
	}
	buf = buf[:n]
	pos := from
	// Skip a partial first line when starting mid-file.
	if from > 0 {
		idx := bytes.IndexByte(buf, '\n')
		if idx < 0 {
			return nil, head, nil
		}
		pos += int64(idx) + 1
		buf = buf[idx+1:]
	}
	for len(buf) > 0 {
		// bytes.IndexByte scans in place — converting to string here would
		// copy the whole remainder per line and make parsing quadratic.
		idx := bytes.IndexByte(buf, '\n')
		var line []byte
		var next int64
		if idx < 0 {
			if pos+int64(len(buf)) != size {
				break // partial tail line cut by `to` — belongs to the previous page
			}
			line, next, buf = buf, pos+int64(len(buf)), nil
		} else {
			line, next, buf = buf[:idx], pos+int64(idx)+1, buf[idx+1:]
		}
		if ev, ok := parseLine(string(line)); ok {
			ev.ByteOff = byteOff(name, pos)
			events = append(events, ev)
		}
		pos = next
	}
	return events, head, nil
}

// Tail reads up to `limit` events at `minLevel` or above, newest first.
// `before` (a ByteOff cursor, 0 = newest) bounds how far back to look.
//
// Reads are strictly bounded: each scan window is at most readChunk bytes
// and one call scans at most maxScanBytes total. A cursor-bounded file
// (`before` inside it) is read backward window by window just like an
// unbounded one, so "load earlier" never slurps a whole day file; deeper
// history is reached through `before` cursors.
//
// The page cursor tracks the consumed byte frontier: the oldest returned
// event's offset when the page fills, else the earliest parsed line's
// offset (a skipped partial head is covered by the previous window whose
// `to` boundary aligned to that line's start).
func (l *Logger) Tail(limit int, minLevel Level, before int64) Page {
	return l.TailFiltered(limit, minLevel, before, "")
}

// Filter narrows a log page to one task, table and/or day label. Empty fields
// match everything; a filter with all fields empty returns the global timeline.
type Filter struct {
	Task  string
	Table string
	Day   string
}

// TailFiltered is Tail with an optional structured task filter. An empty
// task returns the global timeline unchanged.
func (l *Logger) TailFiltered(limit int, minLevel Level, before int64, task string) Page {
	return l.TailFilter(limit, minLevel, before, Filter{Task: task})
}

// TailFilter is TailFiltered with task/table/day filters combined by AND.
func (l *Logger) TailFilter(limit int, minLevel Level, before int64, filter Filter) Page {
	if l == nil {
		return Page{Events: []Event{}}
	}
	task := normalizeTask(filter.Task)
	table := strings.TrimSpace(filter.Table)
	dayFilter := strings.TrimSpace(filter.Day)
	if limit <= 0 {
		limit = 200
	}
	files := l.dayFiles()
	page := Page{Events: []Event{}}
	budget := int64(maxScanBytes)
	for i := len(files) - 1; i >= 0; i-- {
		name := files[i]
		day := nameDay(name)
		var to int64 = -1
		if before > 0 {
			beforeDay, beforeOff := before>>32, before&0xffffffff
			if day > beforeDay {
				continue // file entirely newer than the cursor
			}
			if day == beforeDay {
				to = beforeOff
				if to == 0 {
					break
				}
			}
			// day < beforeDay: whole file precedes the cursor.
		}
		path := filepath.Join(l.dir, name)
		sig := fileSignature(path)
		if sig.Size == 0 {
			continue
		}
		end := to
		if end < 0 || end > sig.Size {
			end = sig.Size
		}
		// Walk this file backward in readChunk windows until the page fills,
		// the file start is consumed, or the per-request budget runs out.
		head := false
		for end > 0 && budget > 0 {
			from := end - readChunk
			if from < 0 {
				from = 0
			}
			var events []Event
			var err error
			events, head, err = fileEvents(path, name, from, end)
			if err != nil {
				head = false
				break // an unreadable file must not break paging
			}
			budget -= end - from
			for j := len(events) - 1; j >= 0; j-- {
				ev := events[j]
				if ParseLevel(ev.Level) < minLevel {
					continue
				}
				if task != "" && !strings.EqualFold(ev.Task, task) {
					continue
				}
				if table != "" && !strings.EqualFold(ev.Table, table) {
					continue
				}
				if dayFilter != "" && !strings.EqualFold(ev.Day, dayFilter) {
					continue
				}
				page.Events = append(page.Events, ev)
				if len(page.Events) >= limit {
					page.Cursor = ev.ByteOff
					page.More = head || j > 0 || i > 0
					return page
				}
			}
			// Consume the window: the frontier is the oldest parsed line's raw
			// file offset (unpack the day out of ByteOff), or the window start
			// when nothing parsed.
			winEnd := from
			if len(events) > 0 {
				winEnd = events[0].ByteOff & 0xffffffff
			}
			page.Cursor = byteOff(name, winEnd)
			end = winEnd
			if !head {
				break // file start consumed
			}
		}
		if budget <= 0 {
			page.More = head || i > 0
			return page
		}
		if head || i > 0 {
			page.More = true
		}
		// Page not yet full: keep walking to earlier day files.
	}
	return page
}
