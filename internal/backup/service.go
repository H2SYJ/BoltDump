package backup

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

// module tags every backup-related log line so the UI's module filter can
// scope a task's timeline without depending on message wording.
const module = "备份"

type Progress struct {
	ID      string
	Status  model.BackupStatus
	Table   string
	Done    int
	Total   int
	Message string
}

type ProgressFunc func(Progress)

type Service struct {
	Store    *storage.Store
	Source   clickhouse.Source
	origin   string
	progress ProgressFunc
	mu       sync.Mutex
	manifest sync.Mutex
}

func NewService(store *storage.Store, source clickhouse.Source, origin string, progress ProgressFunc) *Service {
	return &Service{Store: store, Source: source, origin: origin, progress: progress}
}

func newID(prefix string) string {
	var bytes [8]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return prefix + "-" + hex.EncodeToString(bytes[:])
}

func (s *Service) emit(progress Progress) {
	if s.progress != nil {
		s.progress(progress)
	}
}

func (s *Service) Start(ctx context.Context, request model.BackupRequest) (model.BackupManifest, error) {
	if r := request.DateRange; r != nil {
		if err := r.Valid(); err != nil {
			return model.BackupManifest{}, err
		}
	}
	if request.Database == "" {
		return model.BackupManifest{}, errors.New("database is required")
	}
	if request.Destination == "" {
		return model.BackupManifest{}, errors.New("destination is required")
	}
	store, err := storage.NewStore(request.Destination)
	if err != nil {
		return model.BackupManifest{}, err
	}
	s.TablesLock()
	defer s.TablesUnlock()
	request.ID = newID("backup")
	if len(request.Tables) == 0 {
		request.Tables, err = s.Source.ListTables(ctx, request.Database)
		if err != nil {
			return model.BackupManifest{}, fmt.Errorf("list ClickHouse tables: %w", err)
		}
	}
	if len(request.Tables) == 0 {
		return model.BackupManifest{}, errors.New("no tables selected")
	}
	split := model.ResolveSplit(request.Split, request.DateRange)
	if request.Split != nil || request.DateRange.Enabled() {
		if err := split.Valid(); err != nil {
			return model.BackupManifest{}, err
		}
	}
	logging.Default().Infof(module, "开始备份 %s：%d 张表 -> %s（任务 %s）", request.Database, len(request.Tables), request.Destination, request.ID)
	manifest := model.BackupManifest{
		Version: 1, ID: request.ID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: request.Database, Source: s.Source.Name(), Origin: s.origin, Destination: request.Destination,
		DateRange: request.DateRange, Status: model.BackupRunning,
		Tables: make([]model.TableManifest, 0, len(request.Tables)),
	}
	if request.DateRange.Enabled() {
		manifest.Split = &split
	}
	seen := map[string]bool{}
	for _, table := range request.Tables {
		key := strings.ToLower(storage.SafePart(table))
		if seen[key] {
			return manifest, errors.New("duplicate table filename")
		}
		seen[key] = true
		manifest.Tables = append(manifest.Tables, model.TableManifest{Name: table, Status: model.TablePending})
	}
	if err := store.CreateBackup(manifest.ID); err != nil {
		return manifest, err
	}
	if err := store.SaveManifest(manifest); err != nil {
		return manifest, err
	}
	return s.run(ctx, store, manifest)
}

// Resume intentionally reuses the persisted destination and source metadata.
// It never marks a partial unit complete: slice-level backups verify each
// completed slice's digest and re-export only the slices still pending, while
// a whole-table backup discards its .part file and exports again. Already
// verified tables are left untouched.
func (s *Service) Resume(ctx context.Context, destination, id string) (model.BackupManifest, error) {
	store, err := storage.NewStore(destination)
	if err != nil {
		return model.BackupManifest{}, err
	}
	manifest, err := store.LoadManifest(id)
	if err != nil {
		return manifest, err
	}
	if manifest.Origin == "" {
		return manifest, errors.New("清单缺少原连接身份，不能续接；请新建备份")
	}
	if manifest.Origin != s.origin || manifest.Source != s.Source.Name() {
		return manifest, errors.New("当前连接不是备份的原连接；请切回原连接后续接")
	}
	if manifest.Status == model.BackupCompleted {
		return manifest, nil
	}
	s.TablesLock()
	defer s.TablesUnlock()
	logging.Default().Infof(module, "续接备份 %s：%d 张表 -> %s", manifest.Database, len(manifest.Tables), manifest.Destination)
	manifest.Status = model.BackupRunning
	manifest.Error = ""
	manifest.UpdatedAt = time.Now().UTC()
	if err := store.SaveManifest(manifest); err != nil {
		return manifest, err
	}
	return s.run(ctx, store, manifest)
}

func (s *Service) run(ctx context.Context, store *storage.Store, manifest model.BackupManifest) (model.BackupManifest, error) {
	split := manifest.Split != nil && manifest.Split.Enabled && manifest.DateRange.Enabled()
	runStarted := time.Now()
	done := 0
	for index := range manifest.Tables {
		table := &manifest.Tables[index]
		if table.Status != model.TableCompleted {
			continue
		}
		if table.Layout == model.DayLayout {
			if !tableDayDigestsOK(store, manifest.ID, table) {
				return manifest, errors.New("completed backup file failed checksum: " + table.Name)
			}
			done++
			continue
		}
		f, err := os.Open(store.TablePath(manifest.ID, table.Name))
		if err != nil {
			return manifest, err
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		f.Close()
		if err != nil || hex.EncodeToString(h.Sum(nil)) != table.Digest {
			return manifest, errors.New("completed backup file failed checksum: " + table.Name)
		}
		done++
	}
	// Progress units: a completed table counts once; with slicing enabled a
	// table contributes one unit per slice, so the UI shows slice-level
	// progress. Verified slices already done count in total as well, so
	// 「N/M」 never starts at a skewed ratio (2 completed of 5 slices reads
	// 2/5, not 2/3). Slice plans are materialized here (idempotently) and
	// persisted, so a resume reuses the exact same windows.
	total := len(manifest.Tables)
	if split {
		total = done
		for index := range manifest.Tables {
			table := &manifest.Tables[index]
			if table.Status == model.TableCompleted {
				continue
			}
			if err := s.planSlices(ctx, manifest, table); err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
					return s.interrupted(ctx, store, manifest, err)
				}
				return s.failed(store, manifest, table, fmt.Errorf("plan slices for %s: %w", table.Name, err))
			}
			// A days-layout table discards partial slices by name before
			// exporting: leftover .part files and committed files of slices
			// about to be re-exported are garbage, never data.
			if table.Layout == model.DayLayout {
				if err := removeDayPartFiles(store, manifest.ID, table.Name); err != nil {
					return s.failed(store, manifest, table, fmt.Errorf("clean partial day files for %s: %w", table.Name, err))
				}
			}
			for i := range table.Slices {
				slice := &table.Slices[i]
				total++
				logging.Default().Debugf(module, "切片计划 %s 分片 %d %s", table.Name, slice.Index+1, sliceRangeLabel(slice))
				if slice.Status == model.TableCompleted && s.sliceDigestOK(store, manifest.ID, table, slice) {
					done++
					continue
				}
				slice.Status = model.TablePending
				slice.Digest = ""
				slice.Days = nil
				if table.Layout == model.DayLayout {
					if err := removeDaySliceFiles(store, manifest.ID, table.Name, slice.Index); err != nil {
						return s.failed(store, manifest, table, fmt.Errorf("clean day files for %s slice %d: %w", table.Name, slice.Index, err))
					}
				}
			}
		}
		manifest.UpdatedAt = time.Now().UTC()
		if err := store.SaveManifest(manifest); err != nil {
			return s.interrupted(ctx, store, manifest, fmt.Errorf("persist slice plan: %w", err))
		}
	}
	for index := range manifest.Tables {
		table := &manifest.Tables[index]
		if table.Status == model.TableCompleted {
			s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Table: table.Name, Done: done, Total: total, Message: "已校验"})
			continue
		}
		if err := ctx.Err(); err != nil {
			return s.interrupted(ctx, store, manifest, err)
		}
		table.Status = model.TableInProgress
		table.StartedAt = time.Now().UTC()
		table.Error = ""
		manifest.UpdatedAt = time.Now().UTC()
		if err := store.SaveManifest(manifest); err != nil {
			return s.interrupted(ctx, store, manifest, fmt.Errorf("persist table state for %s: %w", table.Name, err))
		}
		s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Table: table.Name, Done: done, Total: total, Message: "正在读取 ClickHouse"})

		createSQL, err := s.Source.CreateStatement(ctx, manifest.Database, table.Name)
		if err != nil {
			return s.failed(store, manifest, table, fmt.Errorf("get schema for %s: %w", table.Name, err))
		}
		table.CreateSQL = createSQL

		var exportErr error
		if split {
			exportErr = s.exportSliced(ctx, store, &manifest, table, &done, total)
		} else {
			exportErr = s.exportWhole(ctx, store, &manifest, table)
			if exportErr == nil {
				done++
			}
		}
		if exportErr != nil {
			if errors.Is(exportErr, context.Canceled) || errors.Is(exportErr, context.DeadlineExceeded) || ctx.Err() != nil {
				return s.interrupted(ctx, store, manifest, exportErr)
			}
			return s.failed(store, manifest, table, exportErr)
		}
		s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Table: table.Name, Done: done, Total: total, Message: "已校验并保存"})
	}
	manifest.Status = model.BackupCompleted
	manifest.UpdatedAt = time.Now().UTC()
	manifest.Error = ""
	if err := store.SaveManifest(manifest); err != nil {
		return manifest, err
	}
	s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Done: done, Total: total, Message: "备份完成"})
	var totalRows, totalBytes int64
	for _, t := range manifest.Tables {
		totalRows += t.Rows
		totalBytes += t.Bytes
	}
	logging.Default().Infof(module, "备份完成（任务 %s）：%d 张表，%d 行 / %s，总耗时 %s", manifest.ID, len(manifest.Tables), totalRows, humanBytes(totalBytes), time.Since(runStarted).Round(time.Second))
	return manifest, nil
}

// planSlices materializes a table's slice plan once. A resume finds the
// plan already persisted and keeps it, so every resume exports the identical
// bands — no boundary can shift between attempts.
//
// The slice dimension is the table's first sorting-key column whenever
// Source.SliceBounds reports one: the source returns N+1 boundary literals
// over the user's date range and each slice is the half-open key band
// [Bounds[i], Bounds[i+1]) with the WHOLE date range kept as a residual
// filter — the date window must not be sub-sliced per band. A key band and
// a date window are independent predicates: unless the key column is
// perfectly correlated with the date column, pairing window i with band i
// would silently skip every row in the off-diagonal cells. (The window
// count still sizes the plan — parts == len(windows) — so SliceHours keeps
// controlling slice granularity.) Tables without a usable sorting key get
// nil bounds and fall back to the original date-window slicing (KeyColumn
// left empty, bands = the hour-aligned date windows).
//
// New plans are days-layout (model.DayLayout): every slice demultiplexes
// its rows into per-day files at write time and no merge step runs at the
// end. The column's resolved timezone (DateColumn) aligns the windows, the
// residual bounds and the per-row day assignment to the same natural day.
// Manifests persisted before this layout keep Slices populated and Layout
// empty, so this function returns early for them and the legacy write path
// stays untouched.
func (s *Service) planSlices(ctx context.Context, manifest model.BackupManifest, table *model.TableManifest) error {
	if len(table.Slices) != 0 {
		return nil
	}
	dc, err := s.Source.DateColumn(ctx, manifest.Database, table.Name, manifest.DateRange.Column)
	if err != nil {
		return fmt.Errorf("resolve date column for %s: %w", table.Name, err)
	}
	table.Layout = model.DayLayout
	rng := toClickHouseRange(manifest.DateRange, dc)
	windows, err := model.SliceWindows(ctx, manifest.DateRange.From, manifest.DateRange.To, manifest.Split.SliceHours, dc.Zone)
	if err != nil {
		return fmt.Errorf("plan slices for %s: %w", table.Name, err)
	}
	sortKey, err := s.Source.SliceBounds(ctx, manifest.Database, table.Name, rng, len(windows))
	if err != nil {
		return err
	}
	table.Slices = make([]model.SliceManifest, 0, len(windows))
	if sortKey != nil && len(sortKey.Bounds) == len(windows)+1 {
		for i := range windows {
			table.Slices = append(table.Slices, model.SliceManifest{
				// Every key band pairs with the full user date range as the
				// residual filter, never with windows[i] — key and date are
				// not assumed correlated. From/To are the column-zone midnight
				// instants matching rng's interpretation.
				Index: i, From: rng.From, To: rng.To, Status: model.TablePending,
				KeyColumn: sortKey.Column, KeyFrom: sortKey.Bounds[i], KeyTo: sortKey.Bounds[i+1],
				// The top band's upper bound is the column maximum: close it
				// inclusively so rows keyed exactly at the max are exported.
				KeyEndInclusive: i == len(sortKey.Bounds)-2,
			})
		}
		logging.Default().Infof(module, "表 %s 使用排序键 %s 分片（%d 片）", table.Name, sortKey.Column, len(windows))
		return nil
	}
	for i, w := range windows {
		table.Slices = append(table.Slices, model.SliceManifest{
			Index: i, From: w[0], To: w[1], Status: model.TablePending,
		})
	}
	return nil
}

// sliceDigestOK re-verifies a persisted completed slice. A missing file or a
// checksum mismatch marks the slice pending again so it is re-exported rather
// than trusted. Days-layout slices verify every committed day file instead
// of a single per-slice file.
func (s *Service) sliceDigestOK(store *storage.Store, id string, table *model.TableManifest, slice *model.SliceManifest) bool {
	if table.Layout == model.DayLayout {
		return sliceDayDigestsOK(store, id, slice)
	}
	f, err := os.Open(store.SlicePath(id, table.Name, slice.Index))
	if err != nil {
		return false
	}
	h := sha256.New()
	_, err = io.Copy(h, f)
	f.Close()
	return err == nil && hex.EncodeToString(h.Sum(nil)) == slice.Digest
}

// exportWhole is the unsplit path: one query streams the whole range into a
// single .part file which is committed under the table's final name.
func (s *Service) exportWhole(ctx context.Context, store *storage.Store, manifest *model.BackupManifest, table *model.TableManifest) error {
	partPath := store.TablePartPath(manifest.ID, table.Name)
	if err := os.Remove(partPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	part, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("open partial table file: %w", err)
	}
	var dateRange *clickhouse.DateRange
	if manifest.DateRange.Enabled() {
		// Even the unsplit path interprets the day bounds in the column's own
		// timezone (declared zone, else the server's) — the range semantics
		// are the same whether the data lands in one file or per-day files.
		dc, dcErr := s.Source.DateColumn(ctx, manifest.Database, table.Name, manifest.DateRange.Column)
		if dcErr != nil {
			_ = os.Remove(partPath)
			return fmt.Errorf("resolve date column for %s: %w", table.Name, dcErr)
		}
		dateRange = toClickHouseRange(manifest.DateRange, dc)
	}
	h := sha256.New()
	rows, bytes, exportErr := s.Source.ExportTable(ctx, manifest.Database, table.Name, dateRange, io.MultiWriter(part, h))
	if exportErr == nil {
		exportErr = part.Sync()
	}
	closeErr := part.Close()
	if exportErr == nil {
		exportErr = closeErr
	}
	if exportErr != nil {
		_ = os.Remove(partPath)
		return fmt.Errorf("export %s: %w", table.Name, exportErr)
	}
	finalPath := store.TablePath(manifest.ID, table.Name)
	if err := os.Rename(partPath, finalPath); err != nil {
		return fmt.Errorf("commit table %s: %w", table.Name, err)
	}
	table.DataFile = filepath.ToSlash(filepath.Join("tables", storage.SafePart(table.Name)+".jsonl"))
	table.Digest = hex.EncodeToString(h.Sum(nil))
	table.Rows, table.Bytes = rows, bytes
	table.Status = model.TableCompleted
	table.CompletedAt = time.Now().UTC()
	manifest.UpdatedAt = time.Now().UTC()
	logging.Default().Debugf(module, "整表导出完成 %s：%d 行 / %s，耗时 %s", table.Name, rows, humanBytes(bytes), table.CompletedAt.Sub(table.StartedAt).Round(time.Millisecond))
	return store.SaveManifest(*manifest)
}

// exportSliced runs a table's pending slices concurrently (bounded by
// Split.Concurrency), then commits the table. A legacy (slices-only)
// manifest still assembles its slice files into one table file; a
// days-layout manifest already wrote the final per-day files while
// streaming and only records them here. Completed slices persist their
// digest in the manifest after every commit, so an interruption loses at
// most the slices still in flight.
func (s *Service) exportSliced(ctx context.Context, store *storage.Store, manifest *model.BackupManifest, table *model.TableManifest, done *int, total int) error {
	var dc *clickhouse.DateColumn
	if table.Layout == model.DayLayout {
		resolved, err := s.Source.DateColumn(ctx, manifest.Database, table.Name, manifest.DateRange.Column)
		if err != nil {
			return fmt.Errorf("resolve date column for %s: %w", table.Name, err)
		}
		dc = resolved
	}
	sem := make(chan struct{}, manifest.Split.Concurrency)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	setErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}
	for idx := range table.Slices {
		slice := &table.Slices[idx]
		if slice.Status == model.TableCompleted {
			continue
		}
		if err := ctx.Err(); err != nil {
			setErr(err)
			break
		}
		errMu.Lock()
		stopped := firstErr != nil
		errMu.Unlock()
		if stopped {
			break
		}
		// Acquire the slot before launching, then re-check cancellation: a
		// stop that landed while this loop was blocked on the semaphore must
		// not export one more slice.
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			setErr(ctx.Err())
			stopped = true
		}
		if stopped {
			break
		}
		if err := ctx.Err(); err != nil {
			<-sem
			setErr(err)
			break
		}
		errMu.Lock()
		stopped = firstErr != nil
		errMu.Unlock()
		if stopped {
			<-sem
			break
		}
		s.manifest.Lock()
		slice.Status = model.TableInProgress
		slice.StartedAt = time.Now().UTC()
		manifest.UpdatedAt = time.Now().UTC()
		saveErr := store.SaveManifest(*manifest)
		s.manifest.Unlock()
		if saveErr != nil {
			<-sem
			s.manifest.Lock()
			slice.Status = model.TablePending
			s.manifest.Unlock()
			setErr(fmt.Errorf("persist slice %d state: %w", slice.Index, saveErr))
			break
		}
		wg.Add(1)
		go func(slice *model.SliceManifest) {
			defer wg.Done()
			defer func() { <-sem }()
			res, err := s.exportSlice(ctx, store, manifest, table.Name, *slice, dc)
			s.manifest.Lock()
			defer s.manifest.Unlock()
			if err != nil {
				slice.Status = model.TablePending
				setErr(err)
				return
			}
			slice.Rows, slice.Bytes, slice.Digest = res.rows, res.bytes, res.digest
			slice.Days = res.days
			slice.Status = model.TableCompleted
			slice.CompletedAt = time.Now().UTC()
			manifest.UpdatedAt = time.Now().UTC()
			if err := store.SaveManifest(*manifest); err != nil {
				// The slice file is committed but its completion state is not,
				// so resume re-exports this slice rather than trusting it.
				slice.Status = model.TablePending
				setErr(fmt.Errorf("persist slice %d state: %w", slice.Index, err))
				return
			}
			*done++
			logging.Default().Debugf(module, "分片完成 %s 分片 %d/%d [%s, %s)：%d 行 / %s，耗时 %s",
				table.Name, slice.Index+1, len(table.Slices), sliceBoundLabel(slice.From), sliceBoundLabel(slice.To), res.rows, humanBytes(res.bytes), slice.CompletedAt.Sub(slice.StartedAt).Round(time.Millisecond))
			s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Table: table.Name, Done: *done, Total: total,
				Message: fmt.Sprintf("分片 %d/%d 已导出 %s", slice.Index+1, len(table.Slices), sliceRangeLabel(slice))})
		}(slice)
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if table.Layout == model.DayLayout {
		return s.finalizeDayTable(store, manifest, table)
	}
	return s.assembleTable(ctx, store, manifest, table)
}

// sliceExport is one slice's export outcome. days is set only for the
// days layout and carries one entry per committed day file; digest is set
// only for the legacy slices layout (one sha256 over the whole slice file).
type sliceExport struct {
	rows   int64
	bytes  int64
	digest string
	days   []model.DateFile
}

// exportSlice streams one slice through the source. A legacy (dc == nil)
// slice lands in its own .part file committed under the slice name; a
// days-layout slice demultiplexes rows into per-day files — each committed
// day file is final output, no merge step follows.
func (s *Service) exportSlice(ctx context.Context, store *storage.Store, manifest *model.BackupManifest, table string, slice model.SliceManifest, dc *clickhouse.DateColumn) (*sliceExport, error) {
	rng := &clickhouse.DateRange{Column: manifest.DateRange.Column, From: slice.From, To: slice.To}
	if slice.KeyColumn != "" {
		rng.Key = &clickhouse.KeyRange{Column: slice.KeyColumn, From: slice.KeyFrom, To: slice.KeyTo, EndInclusive: slice.KeyEndInclusive}
	}
	if dc != nil {
		// The slice bounds are already instants; Date/Date32 still need
		// the day zone to turn them into calendar labels.
		rng.Zone = dc.Zone
		rng.EpochDateColumn = dc.EpochTicksPerSecond != 0
		w := newDayWriter(store, manifest.ID, table, slice.Index, manifest.DateRange.Column, dc)
		rows, bytes, exportErr := s.Source.ExportTable(ctx, manifest.Database, table, rng, w)
		var days []model.DateFile
		if exportErr == nil {
			days, exportErr = w.finish()
		}
		if exportErr != nil {
			w.abort()
			return nil, fmt.Errorf("export %s slice %s: %w", table, sliceRangeLabel(&slice), exportErr)
		}
		return &sliceExport{rows: rows, bytes: bytes, days: days}, nil
	}
	partPath := store.SlicePartPath(manifest.ID, table, slice.Index)
	if err := os.Remove(partPath); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	part, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open partial slice file: %w", err)
	}
	h := sha256.New()
	rows, bytes, exportErr := s.Source.ExportTable(ctx, manifest.Database, table, rng, io.MultiWriter(part, h))
	if exportErr == nil {
		exportErr = part.Sync()
	}
	closeErr := part.Close()
	if exportErr == nil {
		exportErr = closeErr
	}
	if exportErr != nil {
		_ = os.Remove(partPath)
		return nil, fmt.Errorf("export %s slice %s: %w", table, sliceRangeLabel(&slice), exportErr)
	}
	if err := os.Rename(partPath, store.SlicePath(manifest.ID, table, slice.Index)); err != nil {
		return nil, fmt.Errorf("commit %s slice %d: %w", table, slice.Index, err)
	}
	return &sliceExport{rows: rows, bytes: bytes, digest: hex.EncodeToString(h.Sum(nil))}, nil
}

// finalizeDayTable commits a days-layout table: the per-day slice files are
// already final output, so this only flattens every slice's committed day
// entries into table.DateFiles (one row per file, sorted by day) and marks
// the table complete. Nothing is deleted — the slices' files are the
// product. DataFile points at the table's day directory so Restorable()
// keeps working for tools that only check its presence.
func (s *Service) finalizeDayTable(store *storage.Store, manifest *model.BackupManifest, table *model.TableManifest) error {
	var files []model.DateFile
	var rows, bytes int64
	for idx := range table.Slices {
		slice := &table.Slices[idx]
		if slice.Status != model.TableCompleted {
			continue
		}
		rows += slice.Rows
		bytes += slice.Bytes
		files = append(files, slice.Days...)
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].Date != files[j].Date {
			return files[i].Date < files[j].Date
		}
		return files[i].File < files[j].File
	})
	table.Layout = model.DayLayout
	table.DateFiles = files
	table.DataFile = filepath.ToSlash(filepath.Join("tables", storage.SafePart(table.Name)))
	table.Digest = ""
	table.Rows, table.Bytes = rows, bytes
	table.Status = model.TableCompleted
	table.CompletedAt = time.Now().UTC()
	manifest.UpdatedAt = time.Now().UTC()
	logging.Default().Debugf(module, "按天导出完成 %s：%d 个日期文件 / %d 行 / %s，耗时 %s",
		table.Name, len(files), rows, humanBytes(bytes), table.CompletedAt.Sub(table.StartedAt).Round(time.Millisecond))
	if err := store.SaveManifest(*manifest); err != nil {
		return fmt.Errorf("persist completed table %s: %w", table.Name, err)
	}
	return nil
}

// assembleTable concatenates a table's committed slices in index order into
// the final table file. It stays cancelable: a stop arriving during the
// copy discards the partial file and reports interruption instead of
// letting the task commit and claim a completed table. The completed state
// is persisted before slice files are removed — an orphaned slice file is
// harmless (a completed table is never re-read), whereas removing them
// first would strand a manifest that still points at slices which no
// longer exist.
func (s *Service) assembleTable(ctx context.Context, store *storage.Store, manifest *model.BackupManifest, table *model.TableManifest) error {
	partPath := store.TablePartPath(manifest.ID, table.Name)
	if err := os.Remove(partPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	out, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("open partial table file: %w", err)
	}
	discard := func() {
		out.Close()
		_ = os.Remove(partPath)
	}
	h := sha256.New()
	var rows, bytes int64
	for _, slice := range table.Slices {
		if err := ctx.Err(); err != nil {
			discard()
			return err
		}
		f, err := os.Open(store.SlicePath(manifest.ID, table.Name, slice.Index))
		if err != nil {
			discard()
			return fmt.Errorf("open %s slice %d: %w", table.Name, slice.Index, err)
		}
		_, copyErr := io.Copy(io.MultiWriter(out, h), f)
		f.Close()
		if copyErr != nil {
			discard()
			return fmt.Errorf("assemble %s slice %d: %w", table.Name, slice.Index, copyErr)
		}
		rows += slice.Rows
		bytes += slice.Bytes
	}
	if err := out.Sync(); err != nil {
		discard()
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(partPath)
		return err
	}
	// Last cancellation gate: after the rename the table is committed and
	// cannot be reported as interrupted, so a pending stop must win here.
	if err := ctx.Err(); err != nil {
		_ = os.Remove(partPath)
		return err
	}
	finalPath := store.TablePath(manifest.ID, table.Name)
	if err := os.Rename(partPath, finalPath); err != nil {
		_ = os.Remove(partPath)
		return fmt.Errorf("commit table %s: %w", table.Name, err)
	}
	table.DataFile = filepath.ToSlash(filepath.Join("tables", storage.SafePart(table.Name)+".jsonl"))
	table.Digest = hex.EncodeToString(h.Sum(nil))
	table.Rows, table.Bytes = rows, bytes
	table.Status = model.TableCompleted
	table.CompletedAt = time.Now().UTC()
	manifest.UpdatedAt = time.Now().UTC()
	logging.Default().Debugf(module, "分片合并完成 %s：%d 行 / %s，耗时 %s", table.Name, rows, humanBytes(bytes), table.CompletedAt.Sub(table.StartedAt).Round(time.Millisecond))
	if err := store.SaveManifest(*manifest); err != nil {
		return fmt.Errorf("persist completed table %s: %w", table.Name, err)
	}
	for _, slice := range table.Slices {
		_ = os.Remove(store.SlicePath(manifest.ID, table.Name, slice.Index))
		_ = os.Remove(store.SlicePartPath(manifest.ID, table.Name, slice.Index))
	}
	return nil
}

// sliceRangeLabel renders a slice's extent for progress and error messages:
// the sorting-key band when the plan uses one (`key:[a, b)` plus the date
// residual window), otherwise the plain date window. The top band is
// closed — [a, b] — because its upper bound is the column maximum.
func sliceRangeLabel(s *model.SliceManifest) string {
	window := "[" + sliceBoundLabel(s.From) + ", " + sliceBoundLabel(s.To) + ")"
	if s.KeyColumn == "" {
		return window
	}
	close_ := ")"
	if s.KeyEndInclusive {
		close_ = "]"
	}
	return fmt.Sprintf("%s∈[%s, %s%s %s", s.KeyColumn, s.KeyFrom, s.KeyTo, close_, window)
}

// sliceBoundLabel renders a window bound for progress and error messages.
// Midnight-aligned instants (whole-day boundaries) show as a plain date;
// intra-day slice boundaries keep their time-of-day so sub-day granularity
// progress is distinguishable.
// humanBytes renders a byte count for log lines (the UI has its own
// formatting; this one is compact and stable for the file log).
func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGT"[exp])
}

func sliceBoundLabel(t time.Time) string {
	u := t.UTC()
	if u.Hour() == 0 && u.Minute() == 0 && u.Second() == 0 && u.Nanosecond() == 0 {
		return u.Format("2006-01-02")
	}
	return u.Format("2006-01-02 15:04:05")
}

// toClickHouseRange converts a manifest date range into the source predicate.
// The UI's From/To are day labels (UTC midnights), so the instants actually
// sent are that day's midnight in the date column's own timezone: a column
// declared DateTime('Asia/Shanghai') selects Shanghai's 2026-01-01, not
// UTC's. dc may be nil (no column info) and then the labels are taken as
// UTC instants, the historical behaviour.
func toClickHouseRange(value *model.DateRange, dc *clickhouse.DateColumn) *clickhouse.DateRange {
	if value == nil || !value.Enabled() {
		return nil
	}
	rng := &clickhouse.DateRange{Column: value.Column}
	if dc == nil {
		rng.From, rng.To = value.From, value.To
		return rng
	}
	rng.From, rng.To = value.LocalBounds(dc.Zone)
	rng.Zone = dc.Zone
	rng.EpochDateColumn = dc.EpochTicksPerSecond != 0
	return rng
}

func (s *Service) interrupted(ctx context.Context, store *storage.Store, manifest model.BackupManifest, err error) (model.BackupManifest, error) {
	manifest.Status = model.BackupInterrupted
	if errors.Is(context.Cause(ctx), model.ErrManuallyStopped) {
		manifest.Error = "任务已手动停止，可续接"
		err = fmt.Errorf("%s: %w", manifest.Error, err)
	} else {
		manifest.Error = "任务中断，可续接：" + err.Error()
	}
	manifest.UpdatedAt = time.Now().UTC()
	_ = store.SaveManifest(manifest)
	s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Message: manifest.Error})
	logging.Default().Warnf(module, "备份中断（任务 %s）：%s", manifest.ID, clickhouse.SafeReason(manifest.Error))
	return manifest, err
}

func (s *Service) failed(store *storage.Store, manifest model.BackupManifest, table *model.TableManifest, err error) (model.BackupManifest, error) {
	table.Status = model.TableFailed
	table.Error = err.Error()
	manifest.Status = model.BackupFailed
	manifest.Error = err.Error()
	manifest.UpdatedAt = time.Now().UTC()
	_ = store.SaveManifest(manifest)
	s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Table: table.Name, Message: err.Error()})
	logging.Default().Errorf(module, "备份失败（任务 %s）表 %s：%s", manifest.ID, table.Name, clickhouse.SafeReason(err.Error()))
	return manifest, err
}

// TablesLock serializes writes to one destination. The source and scheduler
// remain independent; only concurrent mutations of a backup store are guarded.
func (s *Service) TablesLock()   { s.mu.Lock() }
func (s *Service) TablesUnlock() { s.mu.Unlock() }

// Ensure io remains part of the public service contract for callers that wrap
// progress/export streams.
var _ io.Writer = io.Discard
