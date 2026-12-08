package backup

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

// This file implements the "days" write layout for sliced exports: instead
// of one file per slice which the old assemble step later concatenated into
// a single table file, every exported row is routed by its date-column value
// into a per-day file (tables/<table>/<YYYY-MM-DD>.sliceNNNN.jsonl). The day
// uses DateColumn.Zone, so a Shanghai DateTime column files 2026-01-01
// 16:30 UTC under 2026-01-02.
//
// Why per-(day,slice) files and not one append per day: several slices write
// concurrently, a resume must be able to discard exactly one slice's rows,
// and a digest is verifiable per committed file. The .sliceNNNN suffix makes
// "rows written by slice N" a file-level fact — deleting a pending slice's
// files on resume is a name match, never a content scan.

// dayFile is one open per-day file of one slice while it streams.
type dayFile struct {
	rel     string
	part    string
	final   string
	f       *os.File
	h       hash.Hash
	rows    int64
	written int64
}

// dayWriter is an io.Writer fed by ExportTable. It buffers a partial line,
// splits the stream on '\n', and forwards each complete JSONEachRow line to
// the .part file of its day (lazily created). finish() renames every .part
// to its final name and returns the committed entries in day order.
type dayWriter struct {
	store   *storage.Store
	id      string
	table   string
	index   int
	column  string
	dc      *clickhouse.DateColumn
	pending []byte
	lastDay string
	files   map[string]*dayFile
	order   []string
}

func newDayWriter(store *storage.Store, id, table string, index int, column string, dc *clickhouse.DateColumn) *dayWriter {
	return &dayWriter{store: store, id: id, table: table, index: index, column: column, dc: dc, files: map[string]*dayFile{}}
}

func (w *dayWriter) Write(p []byte) (int, error) {
	w.pending = append(w.pending, p...)
	for {
		nl := bytes.IndexByte(w.pending, '\n')
		if nl < 0 {
			return len(p), nil
		}
		line := w.pending[:nl+1]
		w.pending = w.pending[nl+1:]
		if err := w.writeLine(line); err != nil {
			return 0, err
		}
	}
}

func (w *dayWriter) writeLine(line []byte) error {
	day, err := w.dayOf(line)
	if err != nil {
		return err
	}
	f, err := w.file(day)
	if err != nil {
		return err
	}
	if _, err := f.f.Write(line); err != nil {
		return err
	}
	_, _ = f.h.Write(line)
	f.rows++
	f.written += int64(len(line))
	w.lastDay = day
	return nil
}

// file lazily opens the .part file for one day. Several days may be open at
// once when a slice spans day boundaries (sort-key bands do), which is why
// files stay open until finish rather than being re-opened per line.
func (w *dayWriter) file(day string) (*dayFile, error) {
	if f, ok := w.files[day]; ok {
		return f, nil
	}
	part := w.store.DaySlicePartPath(w.id, w.table, day, w.index)
	if err := os.MkdirAll(filepath.Dir(part), 0o755); err != nil {
		return nil, err
	}
	handle, err := os.OpenFile(part, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open day file %s: %w", filepath.Base(part), err)
	}
	f := &dayFile{
		rel:   storage.DaySliceRel(w.table, day, w.index),
		part:  part,
		final: w.store.DaySlicePath(w.id, w.table, day, w.index),
		f:     handle,
		h:     sha256.New(),
	}
	w.files[day] = f
	w.order = append(w.order, day)
	return f, nil
}

// finish flushes a trailing unterminated line (ClickHouse appends an error
// line after a newline on stream failure; on success every row ends in
// '\n'), syncs and closes every open file, then commits them under their
// final names. Committed files are never touched again by this slice.
func (w *dayWriter) finish() ([]model.DateFile, error) {
	if len(w.pending) > 0 {
		// A trailing unterminated payload is exported bytes, not a row —
		// write it to the last day file without counting a row so byte
		// totals still reconcile with what the source streamed.
		if f, ok := w.files[w.lastDay]; ok {
			if _, err := f.f.Write(w.pending); err != nil {
				w.abort()
				return nil, err
			}
			_, _ = f.h.Write(w.pending)
			f.written += int64(len(w.pending))
		}
		w.pending = nil
	}
	sort.Strings(w.order)
	entries := make([]model.DateFile, 0, len(w.order))
	for _, day := range w.order {
		f := w.files[day]
		if err := f.f.Sync(); err != nil {
			f.f.Close()
			w.abort()
			return nil, err
		}
		if err := f.f.Close(); err != nil {
			w.abort()
			return nil, err
		}
		// Remove first: os.Rename on Windows refuses to replace an existing
		// file, and a re-exported slice may legitimately recreate the same
		// (day, index) name after the earlier copy was discarded.
		if err := os.Remove(f.final); err != nil && !os.IsNotExist(err) {
			w.abort()
			return nil, err
		}
		if err := os.Rename(f.part, f.final); err != nil {
			w.abort()
			return nil, fmt.Errorf("commit day file %s: %w", filepath.Base(f.final), err)
		}
		entries = append(entries, model.DateFile{
			Date:   day,
			File:   f.rel,
			Digest: hex.EncodeToString(f.h.Sum(nil)),
			Rows:   f.rows,
			Bytes:  f.written,
		})
	}
	return entries, nil
}

// abort closes every open file and removes every .part file this writer
// created. Committed files are left alone: on resume they are recognized by
// their .sliceNNNN name and re-verified or discarded as a unit.
func (w *dayWriter) abort() {
	for _, f := range w.files {
		_ = f.f.Close()
		_ = os.Remove(f.part)
	}
	w.files = map[string]*dayFile{}
	w.order = nil
	w.pending = nil
}

// dayOf extracts a day label without modifying the backed-up row. Normally
// the JSON date prefix gives that label. For mixed-zone exports, ClickHouse
// sends integer epoch ticks instead, so the day is evaluated in the session
// zone without mistaking the server's wall clock for the session's.
func (w *dayWriter) dayOf(line []byte) (string, error) {
	value, ok := jsonField(line, w.column)
	if !ok {
		return "", fmt.Errorf("day routing: row has no %q field: %.80s", w.column, line)
	}
	if len(value) == 0 || bytes.Equal(value, []byte("null")) {
		return "", fmt.Errorf("day routing: column %q is null; nullable date columns are unsupported", w.column)
	}
	quoted := value[0] == '"'
	if quoted {
		if len(value) < 2 || value[len(value)-1] != '"' {
			return "", fmt.Errorf("day routing: malformed string in column %q", w.column)
		}
		value = value[1 : len(value)-1]
	}
	s := string(value)
	if ticksPerSecond := w.dc.EpochTicksPerSecond; ticksPerSecond != 0 {
		ticks, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return "", fmt.Errorf("day routing: cannot parse %q value %q: %w", w.column, value, err)
		}
		sec := ticks / ticksPerSecond
		if ticks%ticksPerSecond < 0 {
			sec-- // Floor negative fractional seconds to avoid crossing into the next day.
		}
		return time.Unix(sec, 0).In(w.dc.Zone).Format("2006-01-02"), nil
	}
	if quoted {
		if len(s) >= 10 {
			if _, err := time.Parse("2006-01-02", s[:10]); err == nil {
				return s[:10], nil
			}
		}
		if t, err := time.ParseInLocation("2006-01-02 15:04:05.999999999", s, w.dc.Zone); err == nil {
			return t.Format("2006-01-02"), nil
		}
		if t, err := time.ParseInLocation("2006-01-02", s, w.dc.Zone); err == nil {
			return t.Format("2006-01-02"), nil
		}
		return "", fmt.Errorf("day routing: cannot parse %q value %q", w.column, s)
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return "", fmt.Errorf("day routing: cannot parse %q value %q", w.column, value)
	}
	if w.dc.Base == "Date" || w.dc.Base == "Date32" {
		return time.Unix(n*86400, 0).UTC().Format("2006-01-02"), nil
	}
	return time.Unix(n, 0).In(w.dc.Zone).Format("2006-01-02"), nil
}

// jsonField returns the raw (still quoted/typed) JSON value of a top-level
// member of a JSON object line. It is a small depth-aware scanner rather
// than encoding/json so the demux adds no per-row allocation: string keys
// are compared verbatim, which is safe because column names are validated
// identifiers ([a-zA-Z_][a-zA-Z0-9_]*) and cannot contain JSON escapes.
func jsonField(line []byte, key string) ([]byte, bool) {
	i, n := 0, len(line)
	ws := func() {
		for i < n && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r' || line[i] == '\n') {
			i++
		}
	}
	ws()
	if i >= n || line[i] != '{' {
		return nil, false
	}
	i++
	for {
		ws()
		if i >= n || line[i] == '}' {
			return nil, false
		}
		if line[i] != '"' {
			return nil, false
		}
		name, ok := scanJSONString(line, &i)
		if !ok {
			return nil, false
		}
		ws()
		if i >= n || line[i] != ':' {
			return nil, false
		}
		i++
		ws()
		start := i
		if !skipJSONValue(line, &i) {
			return nil, false
		}
		if name == key {
			return bytes.TrimSpace(line[start:i]), true
		}
		ws()
		if i >= n || line[i] != ',' {
			return nil, false
		}
		i++
	}
}

// scanJSONString consumes a JSON string starting at line[i]=='"'; on success
// it advances i past the closing quote and returns the inner raw bytes
// (escapes preserved — only compared against escape-free identifiers).
func scanJSONString(line []byte, i *int) (string, bool) {
	start := *i + 1
	for j := start; j < len(line); j++ {
		switch line[j] {
		case '\\':
			j++
		case '"':
			*i = j + 1
			return string(line[start:j]), true
		}
	}
	return "", false
}

// skipJSONValue advances i past one JSON value (string, number, literal,
// object or array) starting at line[i]. Returns false on truncation.
func skipJSONValue(line []byte, i *int) bool {
	n := len(line)
	for *i < n {
		switch line[*i] {
		case '"':
			if _, ok := scanJSONString(line, i); !ok {
				return false
			}
			return true
		case '{', '[':
			open, close := line[*i], byte('}')
			if open == '[' {
				close = ']'
			}
			depth := 0
			for j := *i; j < n; j++ {
				switch line[j] {
				case '"':
					jj := j
					if _, ok := scanJSONString(line, &jj); !ok {
						return false
					}
					j = jj - 1
				case open:
					depth++
				case close:
					depth--
					if depth == 0 {
						*i = j + 1
						return true
					}
				}
			}
			return false
		default:
			for *i < n && line[*i] != ',' && line[*i] != '}' && line[*i] != ']' {
				*i++
			}
			return true
		}
	}
	return false
}

// removeDaySliceFiles deletes every committed or partial file one slice
// index produced inside a table's day directory. A resume calls it for each
// slice it re-exports, and once at table start for stray .part files; the
// .sliceNNNN name makes the match exact — other slices' files are untouchable.
func removeDaySliceFiles(store *storage.Store, id, table string, index int) error {
	dir := store.TableDayDir(id, table)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	suffix := fmt.Sprintf(".slice%04d.jsonl", index)
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, suffix) || strings.HasSuffix(name, suffix+".part") {
			if err := os.Remove(filepath.Join(dir, name)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// removeDayPartFiles deletes every leftover .part file in a table's day
// directory (left by a crash mid-slice) without touching committed files.
func removeDayPartFiles(store *storage.Store, id, table string) error {
	dir := store.TableDayDir(id, table)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".jsonl.part") {
			if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// dayDigestOK hashes one committed day file and compares it with the digest
// the manifest recorded when the slice committed it.
func dayDigestOK(store *storage.Store, id string, df model.DateFile) bool {
	f, err := store.OpenDataFile(id, df.File)
	if err != nil {
		return false
	}
	h := sha256.New()
	_, err = io.Copy(h, f)
	f.Close()
	return err == nil && hex.EncodeToString(h.Sum(nil)) == df.Digest
}

// sliceDayDigestsOK re-verifies every per-day file of a completed
// days-layout slice; any missing file or checksum mismatch re-exports the
// whole slice (its other days' files are removed by removeDaySliceFiles).
func sliceDayDigestsOK(store *storage.Store, id string, slice *model.SliceManifest) bool {
	for _, df := range slice.Days {
		if !dayDigestOK(store, id, df) {
			return false
		}
	}
	return true
}

// tableDayDigestsOK re-verifies every per-day file of a completed
// days-layout table. A table is only completed after all its slices are, so
// DateFiles is the authoritative list of what restore will read.
func tableDayDigestsOK(store *storage.Store, id string, table *model.TableManifest) bool {
	for _, df := range table.DateFiles {
		if !dayDigestOK(store, id, df) {
			logging.Default().Warnf(module, "按天文件校验失败 %s：%s", table.Name, df.File)
			return false
		}
	}
	return true
}
