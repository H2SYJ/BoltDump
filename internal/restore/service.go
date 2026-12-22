package restore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/payload"
	"github.com/H2SYJ/BoltDump/internal/storage"
	"github.com/H2SYJ/BoltDump/internal/taskguard"
)

// module tags every restore-related log line so the UI's module filter can
// scope a task's timeline without depending on message wording.
const module = "恢复"

type Progress struct {
	ID      string
	Status  model.RestoreStatus
	Table   string
	Done    int
	Total   int
	Message string
}

type ProgressFunc func(Progress)

type RestoreSource interface {
	clickhouse.Source
	RequireAtomicDatabase(context.Context, string) error
	CountRows(context.Context, string, string) (int64, error)
}

type Service struct {
	Source     RestoreSource
	progress   ProgressFunc
	Guard      *taskguard.Registry
	NewVersion string
	TaskID     string
}

func (s *Service) taskLog() *logging.TaskLogger {
	return logging.Default().WithTask(s.TaskID)
}

func NewService(source RestoreSource, progress ProgressFunc) *Service {
	return &Service{Source: source, progress: progress}
}

func (s *Service) emit(p Progress) {
	if s.progress != nil {
		s.progress(p)
	}
}

func NewID() string {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return fmt.Sprintf("restore-%d", time.Now().UnixNano())
	}
	return "restore-" + hex.EncodeToString(nonce[:])
}

func (s *Service) Start(ctx context.Context, request model.RestoreRequest) (model.RestoreTask, error) {
	if task := logging.TaskFromContext(ctx); task != "" {
		s.TaskID = task
	}
	if request.BackupPath == "" || request.TargetDB == "" {
		return model.RestoreTask{}, errors.New("backup path and target database are required")
	}
	if request.Policy == "" {
		request.Policy = model.ConflictStop
	}
	if request.Policy != model.ConflictStop && request.Policy != model.ConflictSkip {
		return model.RestoreTask{}, errors.New("restore conflict policy must be stop or skip")
	}
	if err := request.Dates.Valid(); err != nil {
		return model.RestoreTask{}, err
	}
	store, manifest, err := openBackup(request.BackupPath)
	if err != nil {
		return model.RestoreTask{}, err
	}
	if !manifest.Restorable() {
		return model.RestoreTask{}, errors.New("backup is incomplete and cannot be restored")
	}
	if _, err := store.LoadManifest(manifest.ID); err != nil {
		return model.RestoreTask{}, err
	}
	id := s.NewVersion
	if id == "" {
		id = NewID()
	}
	names := make([]string, 0, len(manifest.Tables))
	for _, table := range manifest.Tables {
		if table.Layout != model.DayLayout || len(planDayFiles(table, request.Dates).files) > 0 {
			names = append(names, table.Name)
		}
	}
	release, err := s.Guard.Acquire(id, s.Source.Name(), request.TargetDB, names, true)
	if err != nil {
		return model.RestoreTask{}, err
	}
	defer release()
	if err := s.Source.RequireAtomicDatabase(ctx, request.TargetDB); err != nil {
		return model.RestoreTask{}, err
	}
	existing, err := s.Source.ExistingTables(ctx, request.TargetDB)
	if err != nil {
		return model.RestoreTask{}, fmt.Errorf("inspect target database: %w", err)
	}
	task := model.RestoreTask{
		Endpoint: s.Source.Name(), Version: 1, ID: id, CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(), BackupPath: request.BackupPath, TargetDB: request.TargetDB,
		Policy: request.Policy, Status: model.RestorePreflight,
		Dates:  request.Dates,
		Tables: make([]model.RestoreTable, 0, len(manifest.Tables)),
	}
	for _, table := range manifest.Tables {
		rows := table.Rows
		// A date selection makes the preflight compare against only the
		// selected day files, and surfaces days that have no file before
		// anything is written.
		var plannedSkipped []string
		if table.Layout == model.DayLayout && request.Dates.Enabled() {
			plan := planDayFiles(table, request.Dates)
			rows = 0
			for _, entry := range plan.files {
				rows += entry.Rows
			}
			plannedSkipped = plan.skipped
		}
		state := model.RestoreTable{Name: table.Name, Status: model.TablePending, BackupRows: &rows, SkippedDates: plannedSkipped}
		if existing[table.Name] {
			s.observeRows(ctx, request.TargetDB, &state)
			task.Conflicts = append(task.Conflicts, table.Name)
			if request.Policy == model.ConflictSkip {
				state.Status = model.TableCompleted
				state.Skipped = true
				task.Skipped = append(task.Skipped, table.Name)
			}
		}
		task.Tables = append(task.Tables, state)
	}
	if err := store.SaveRestoreTask(task); err != nil {
		return task, err
	}
	s.taskLog().Infof(module, "预检完成（任务 %s）：%d 张表 -> %s.%s，冲突 %d，跳过 %d（策略 %s）",
		task.ID, len(task.Tables), request.BackupPath, request.TargetDB, len(task.Conflicts), len(task.Skipped), request.Policy)
	if len(task.Conflicts) > 0 && request.Policy == model.ConflictStop {
		return task, nil
	}
	return s.run(ctx, store, manifest, task)
}

func (s *Service) Resume(ctx context.Context, backupPath, id string) (model.RestoreTask, error) {
	if task := logging.TaskFromContext(ctx); task != "" {
		s.TaskID = task
	}
	store, manifest, err := openBackup(backupPath)
	if err != nil {
		return model.RestoreTask{}, err
	}
	task, err := store.LoadRestoreTask(id)
	if err != nil {
		return task, err
	}
	if task.Endpoint != s.Source.Name() {
		return task, errors.New("restore endpoint changed")
	}
	if task.BackupPath != backupPath {
		return task, errors.New("backup path mismatch")
	}
	if task.Status == model.RestoreCompleted {
		return task, nil
	}
	if !manifest.Restorable() {
		return task, errors.New("backup is incomplete and cannot be restored")
	}
	if len(task.Conflicts) > 0 && task.Policy == model.ConflictStop {
		return task, errors.New("restore is stopped by same-name table conflicts; choose skip explicitly")
	}
	var names []string
	for _, table := range task.Tables {
		if table.Status != model.TableCompleted {
			names = append(names, table.Name)
		}
	}
	release, err := s.Guard.Acquire(task.ID, s.Source.Name(), task.TargetDB, names, true)
	if err != nil {
		return task, err
	}
	defer release()
	s.taskLog().Infof(module, "续接恢复（任务 %s）-> %s", task.ID, task.TargetDB)
	if err := s.Source.RequireAtomicDatabase(ctx, task.TargetDB); err != nil {
		return task, err
	}
	return s.run(ctx, store, manifest, task)
}

func openBackup(path string) (*storage.Store, model.BackupManifest, error) {
	path = filepath.Clean(path)

	store, err := storage.NewStore(filepath.Dir(filepath.Dir(path)))
	if err != nil {
		return nil, model.BackupManifest{}, err
	}
	// The directory name is the persisted id; never trust a caller-provided
	// manifest file outside the backup root.
	id := filepath.Base(path)
	if filepath.Clean(store.BackupDir(id)) != path {
		return nil, model.BackupManifest{}, errors.New("invalid backup path")
	}
	manifest, err := store.LoadManifest(id)
	if err != nil {
		return nil, manifest, fmt.Errorf("read backup manifest: %w", err)
	}

	return store, manifest, nil
}

func (s *Service) run(ctx context.Context, store *storage.Store, manifest model.BackupManifest, task model.RestoreTask) (model.RestoreTask, error) {
	runStarted := time.Now()
	task.Status = model.RestoreRunning
	task.Error = ""
	task.UpdatedAt = time.Now().UTC()
	if err := store.SaveRestoreTask(task); err != nil {
		return task, err
	}
	done := 0
	for _, table := range task.Tables {
		if table.Status == model.TableCompleted {
			done++
		}
	}
	for index := range task.Tables {
		state := &task.Tables[index]
		if state.Status == model.TableCompleted {
			if !state.Skipped {
				id, e := s.uuid(ctx, task.TargetDB, state.Name)
				if e != nil || id != state.UUID {
					return task, errors.New("completed target changed: " + state.Name)
				}
			}
			continue
		}
		if err := ctx.Err(); err != nil {
			return s.paused(ctx, store, task, err)
		}
		state.Status = model.TableInProgress
		state.StartedAt = time.Now().UTC()
		task.UpdatedAt = time.Now().UTC()
		_ = store.SaveRestoreTask(task)
		s.emit(Progress{ID: task.ID, Status: task.Status, Table: state.Name, Done: done, Total: len(task.Tables), Message: "正在写入临时表"})

		existing, err := s.Source.ExistingTables(ctx, task.TargetDB)
		if err != nil {
			return s.failed(store, task, state, err)
		}
		// Rename is atomic. If the process stopped just after rename and before
		// checkpointing, the target is ours and can safely be checkpointed now.
		if existing[state.Name] {
			id, e := s.uuid(ctx, task.TargetDB, state.Name)
			if e != nil || state.UUID == "" || id != state.UUID {
				return s.failed(store, task, state, errors.New("target table conflict: "+state.Name))
			}
			state.Status = model.TableCompleted
			state.CompletedAt = time.Now().UTC()
			state.Error = ""
			done++
			task.Restored = append(task.Restored, state.Name)
			if err := store.SaveRestoreTask(task); err != nil {
				return task, err
			}
			continue
		}
		manifestTable := findManifestTable(manifest, state.Name)
		if manifestTable == nil {
			return s.failed(store, task, state, errors.New("table is missing from backup manifest"))
		}
		// A days-layout table is read file by file, so the date selection
		// decides which files to insert. When nothing selected exists, no
		// staging table is created at all: the table is reported skipped
		// together with the requested days that had no data.
		plan := planDayFiles(*manifestTable, task.Dates)
		if manifestTable.Layout == model.DayLayout && len(plan.files) == 0 {
			state.Status = model.TableCompleted
			state.Skipped = true
			state.CompletedAt = time.Now().UTC()
			state.SkippedDates = plan.skipped
			done++
			task.Skipped = append(task.Skipped, state.Name)
			task.UpdatedAt = time.Now().UTC()
			if err := store.SaveRestoreTask(task); err != nil {
				return task, err
			}
			s.taskLog().Warnf(module, "任务 %s · 恢复跳过 %s：所选日期无备份数据（%s）", task.ID, state.Name, strings.Join(plan.skipped, ", "))
			s.emit(Progress{ID: task.ID, Status: task.Status, Table: state.Name, Done: done, Total: len(task.Tables), Message: "所选日期无数据，已跳过"})
			continue
		}
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return task, err
		}
		stage := "_boltdump_" + hex.EncodeToString(nonce[:])
		createSQL := replaceQualifiedTable(manifestTable.CreateSQL, manifest.Database, state.Name, task.TargetDB, stage)
		if createSQL == "" {
			return s.failed(store, task, state, errors.New("unsupported CREATE TABLE header"))
		}
		if err := s.Source.Execute(ctx, createSQL); err != nil {
			return s.failed(store, task, state, fmt.Errorf("create staging table: %w", err))
		}
		var restoredDates, skippedDates []string
		var inserted int64
		if manifestTable.Layout == model.DayLayout {
			restoredDates, skippedDates, inserted, err = s.insertDayFiles(ctx, store, manifest, *manifestTable, plan, task.TargetDB, stage)
		} else {
			inserted, err = s.insertWholeTable(ctx, store, manifest, *manifestTable, task.TargetDB, stage)
		}
		if err != nil {
			return s.pausedOrFailed(ctx, store, task, state, err)
		}
		state.UUID, err = s.uuid(ctx, task.TargetDB, stage)
		if err != nil {
			return s.failed(store, task, state, err)
		}
		// The actual restore outcome is checkpointed together with the stage
		// UUID, BEFORE the atomic rename: when the rename lands on the server
		// but its reply (or this process) is lost, resume sees our own target
		// by UUID and completes — and this checkpoint already carries the same
		// restored/skipped dates and row count an uninterrupted run records.
		state.RestoredDates, state.SkippedDates = restoredDates, skippedDates
		if manifestTable.Layout == model.DayLayout {
			rows := inserted
			state.BackupRows = &rows
		}
		if err := store.SaveRestoreTask(task); err != nil {
			return task, err
		}
		if err := s.Source.Execute(ctx, "RENAME TABLE "+qualified(task.TargetDB, stage)+" TO "+qualified(task.TargetDB, state.Name)); err != nil {
			return s.failed(store, task, state, fmt.Errorf("commit restored table: %w", err))
		}
		state.Status = model.TableCompleted
		state.CompletedAt = time.Now().UTC()
		done++
		task.Restored = append(task.Restored, state.Name)
		task.UpdatedAt = time.Now().UTC()
		if err := store.SaveRestoreTask(task); err != nil {
			return task, err
		}
		var rows int64
		if state.BackupRows != nil {
			rows = *state.BackupRows
		}
		if len(skippedDates) > 0 {
			s.taskLog().Warnf(module, "任务 %s · 表已部分恢复 %s -> %s：%d 行，跳过日期 %s", task.ID, state.Name, task.TargetDB, rows, strings.Join(skippedDates, ", "))
		}
		s.taskLog().Debugf(module, "任务 %s · 表已恢复 %s -> %s：%d 行，耗时 %s", task.ID, state.Name, task.TargetDB, rows, state.CompletedAt.Sub(state.StartedAt).Round(time.Millisecond))
		s.emit(Progress{ID: task.ID, Status: task.Status, Table: state.Name, Done: done, Total: len(task.Tables), Message: "已恢复"})
	}
	// Reconcile committed targets after normal execution and checkpoint recovery.
	for i := range task.Tables {
		row := &task.Tables[i]
		if m := findManifestTable(manifest, row.Name); m != nil && m.Layout != model.DayLayout {
			// A days-layout table already recorded the rows it actually
			// inserted (a date-filtered restore is a subset of m.Rows).
			row.BackupRows = &m.Rows
		}
		if !row.Skipped {
			s.observeRows(ctx, task.TargetDB, row)
		}
	}
	task.Status = model.RestoreCompleted
	task.UpdatedAt = time.Now().UTC()
	if err := store.SaveRestoreTask(task); err != nil {
		return task, err
	}
	s.emit(Progress{ID: task.ID, Status: task.Status, Done: done, Total: len(task.Tables), Message: "恢复完成"})
	s.taskLog().Infof(module, "恢复完成（任务 %s）：%d/%d 张表 -> %s，跳过 %d，总耗时 %s",
		task.ID, done, len(task.Tables), task.TargetDB, len(task.Skipped), time.Since(runStarted).Round(time.Second))
	return task, nil
}

// A failed read is not a failed write: retain the restore checkpoint and report unknown.
func (s *Service) observeRows(ctx context.Context, db string, row *model.RestoreTable) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	row.TargetRows, row.CountError = nil, ""
	n, err := s.Source.CountRows(ctx, db, row.Name)
	if err != nil {
		row.CountError = err.Error()
		return
	}
	row.TargetRows = &n
}

func (s *Service) paused(ctx context.Context, store *storage.Store, task model.RestoreTask, err error) (model.RestoreTask, error) {
	task.Status = model.RestorePaused
	if errors.Is(context.Cause(ctx), model.ErrManuallyStopped) {
		task.Error = "任务已手动停止，可续接"
		err = fmt.Errorf("%s: %w", task.Error, err)
	} else {
		task.Error = "任务中断，可续接：" + err.Error()
	}
	task.UpdatedAt = time.Now().UTC()
	_ = store.SaveRestoreTask(task)
	s.emit(Progress{ID: task.ID, Status: task.Status, Message: task.Error})
	s.taskLog().Warnf(module, "恢复暂停（任务 %s）：%s", task.ID, clickhouse.SafeReason(task.Error))
	return task, err
}

func (s *Service) pausedOrFailed(ctx context.Context, store *storage.Store, task model.RestoreTask, table *model.RestoreTable, err error) (model.RestoreTask, error) {
	if ctx.Err() != nil {
		return s.paused(ctx, store, task, err)
	}
	return s.failed(store, task, table, err)
}

func (s *Service) failed(store *storage.Store, task model.RestoreTask, table *model.RestoreTable, err error) (model.RestoreTask, error) {
	table.Status = model.TableFailed
	table.Error = err.Error()
	task.Status = model.RestoreFailed
	task.Error = err.Error()
	task.UpdatedAt = time.Now().UTC()
	_ = store.SaveRestoreTask(task)
	s.emit(Progress{ID: task.ID, Status: task.Status, Table: table.Name, Message: err.Error()})
	s.taskLog().Errorf(module, "恢复失败（任务 %s）表 %s：%s", task.ID, table.Name, clickhouse.SafeReason(err.Error()))
	return task, err
}

// dayFilePlan is one days-layout table's read plan: the committed day
// files selected by the restore's date range, plus the selected days that
// have no file in the backup at all.
type dayFilePlan struct {
	files   []model.DateFile
	skipped []string
}

// planDayFiles selects which committed day files a restore reads. A nil
// dates range selects every file (the documented "no filter" case).
// Selected days with no file are listed as skipped — a missing day in a
// days-layout backup is a normal gap in the data, not an error.
func planDayFiles(table model.TableManifest, dates *model.DayRange) dayFilePlan {
	var plan dayFilePlan
	covered := map[string]bool{}
	for _, entry := range table.DateFiles {
		if dates != nil && !dates.CoversDay(entry.Date) {
			continue
		}
		plan.files = append(plan.files, entry)
		covered[entry.Date] = true
	}
	if dates != nil {
		for _, day := range dates.Days() {
			if !covered[day] {
				plan.skipped = append(plan.skipped, day)
			}
		}
	}
	return plan
}

// insertWholeTable streams a legacy single-file backup into the staging
// table, verifying the whole-file sha256 while reading. Returns the rows
// the backup recorded for the table.
func (s *Service) insertWholeTable(ctx context.Context, store *storage.Store, manifest model.BackupManifest, table model.TableManifest, targetDB, stage string) (int64, error) {
	if !manifest.Restorable() || table.Digest == "" {
		return 0, errors.New("backup is incomplete or missing checksum")
	}
	entry := model.DateFile{File: table.DataFile, Rows: table.Rows, Bytes: table.Bytes, Digest: table.Digest}
	if err := s.insertFile(ctx, store, manifest, entry, targetDB, stage); err != nil {
		return 0, err
	}
	return table.Rows, nil
}

type nativeInserter interface {
	InsertNative(context.Context, string, string, io.Reader) error
}

func (s *Service) insertFile(ctx context.Context, store *storage.Store, manifest model.BackupManifest, entry model.DateFile, db, stage string) error {
	insert := s.Source.InsertJSONEachRow
	if manifest.ExportFormat == model.FormatNative {
		native, ok := s.Source.(nativeInserter)
		if !ok {
			return errors.New("当前连接不支持 Native 恢复")
		}
		insert = native.InsertNative
	}
	unit := payload.File{ExportConfig: manifest.ExportConfig, Rows: entry.Rows, Bytes: entry.Bytes, Digest: entry.Digest}
	file, err := store.OpenDataFile(manifest.ID, entry.File)
	if err != nil {
		return fmt.Errorf("backup file missing: %s: %w", entry.File, err)
	}
	// Reject broken frames/blocks before sending anything to ClickHouse. A
	// second on-disk digest during INSERT guards against a concurrent change.
	if unit.NeedsStreamCheck() {
		err = unit.Verify(ctx, file, nil)
		closeErr := file.Close()
		if err != nil {
			return fmt.Errorf("verify %s: %w", entry.File, err)
		}
		if closeErr != nil {
			return closeErr
		}
		file, err = store.OpenDataFile(manifest.ID, entry.File)
		if err != nil {
			return err
		}
	}
	err = unit.Consume(ctx, file, nil, func(r io.Reader) error { return insert(ctx, db, stage, r) })
	closeErr := file.Close()
	if err != nil {
		return fmt.Errorf("insert %s: %w", entry.File, err)
	}
	return closeErr
}

// insertDayFiles streams a days-layout backup into the staging table: each
// committed day file is verified against its own sha256. Every file the
// manifest registered must exist on disk and must digest-match — a missing
// or corrupt file is an integrity failure that fails the table instead of
// silently publishing a partial restore. Returns the days actually
// restored, the selected days skipped (days the manifest never covered),
// and the row count the inserted files recorded.
func (s *Service) insertDayFiles(ctx context.Context, store *storage.Store, manifest model.BackupManifest, table model.TableManifest, plan dayFilePlan, targetDB, stage string) ([]string, []string, int64, error) {
	skippedSet := map[string]bool{}
	for _, day := range plan.skipped {
		skippedSet[day] = true
	}
	restoredSet := map[string]bool{}
	var rows int64
	for _, entry := range plan.files {
		if err := s.insertFile(ctx, store, manifest, entry, targetDB, stage); err != nil {
			return nil, nil, rows, err
		}
		rows += entry.Rows
		restoredSet[entry.Date] = true
	}
	restored := make([]string, 0, len(restoredSet))
	for day := range restoredSet {
		restored = append(restored, day)
	}
	sort.Strings(restored)
	var skipped []string
	if len(skippedSet) > 0 {
		skipped = make([]string, 0, len(skippedSet))
		for day := range skippedSet {
			skipped = append(skipped, day)
		}
		sort.Strings(skipped)
	}
	return restored, skipped, rows, nil
}

func findManifestTable(manifest model.BackupManifest, name string) *model.TableManifest {
	for index := range manifest.Tables {
		if manifest.Tables[index].Name == name {
			return &manifest.Tables[index]
		}
	}
	return nil
}

func qualified(database, table string) string {
	return "`" + strings.ReplaceAll(database, "`", "``") + "`.`" + strings.ReplaceAll(table, "`", "``") + "`"
}

func replaceQualifiedTable(sql, fromDB, fromTable, toDB, toTable string) string {
	pattern := `(?i)^CREATE\s+TABLE\s+` + "`?" + regexp.QuoteMeta(fromDB) + "`?\\.`?" + regexp.QuoteMeta(fromTable) + "`?" + `\s*\(`
	re := regexp.MustCompile(pattern)
	loc := re.FindStringIndex(sql)
	if loc == nil {
		return ""
	}
	return "CREATE TABLE " + qualified(toDB, toTable) + " (" + sql[loc[1]:]
}
func (s *Service) uuid(ctx context.Context, db, table string) (string, error) {
	lookup, ok := s.Source.(interface {
		TableUUID(context.Context, string, string) (string, error)
	})
	if !ok {
		return "", errors.New("source lacks stable table identity")
	}
	return lookup.TableUUID(ctx, db, table)
}
