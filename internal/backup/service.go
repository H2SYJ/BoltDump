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
	"github.com/H2SYJ/BoltDump/internal/taskguard"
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
	Verify  *VerifySnapshot
	Retry   *Retry // zero Next removes the unit from the waiting list
	Gap     *model.ExportGap
	// Stage/StagingDir describe where the unit currently is when a local
	// staging directory is in use (查询到本地 / 复制到 NAS / 写入本地目标).
	Stage      string
	StagingDir string
	// Unit carries a finished unit's stage metrics for live aggregation.
	Unit *model.UnitMetrics
}

type ProgressFunc func(Progress)

type Service struct {
	Guard       *taskguard.Registry
	NewVersion  string
	TaskID      string
	wait        func(context.Context, time.Duration) error
	RetryDelays []time.Duration
	Store       *storage.Store
	Source      clickhouse.Source
	Verify      model.VerifyConfig
	VerifyIO    VerifyIO
	origin      string
	progress    ProgressFunc
	mu          sync.Mutex
	manifest    sync.Mutex
	verifyMu    sync.Mutex
	lastVerify  *VerifyStats

	// Staging settings. A network share destination routes each unit through
	// a local staging file (query -> local .part -> copy -> verify -> commit)
	// so slow NAS writes never hold ClickHouse streaming, and a copy failure
	// retries/continues from the staged file without re-querying.
	StagingDir     string
	BufferSize     int64
	LocalStateDir  string
	ForceStaging   bool
	MinStagingFree uint64
	FreeSpace      func(string) (uint64, error)
	OpenFile       func(string, int, os.FileMode) (ExportFile, error)
	NetworkCheck   func(string) bool
	ManifestHook   func(model.BackupManifest) error
	staged         bool
	manifestMu     sync.Mutex
	manifestWrites int
}

func NewService(store *storage.Store, source clickhouse.Source, origin string, progress ProgressFunc) *Service {
	return &Service{wait: waitRetry, Store: store, Source: source, origin: origin, progress: progress, Verify: model.ResolveVerify(nil)}
}

func NewID() string { return newID("backup") }

func (s *Service) taskLog() *logging.TaskLogger {
	return logging.Default().WithTask(s.TaskID)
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
	if task := logging.TaskFromContext(ctx); task != "" {
		s.TaskID = task
	}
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
	staged := s.isStagedDest(request.Destination)
	if staged {
		if _, err := s.preflightStaging(); err != nil {
			return model.BackupManifest{}, err
		}
	}
	s.staged = staged
	s.TablesLock()
	defer s.TablesUnlock()
	request.ID = s.NewVersion
	if request.ID == "" {
		request.ID = NewID()
	}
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
	release, err := s.Guard.Acquire(request.ID, s.Source.Name(), request.Database, request.Tables, false)
	if err != nil {
		return model.BackupManifest{}, err
	}
	defer release()
	stageNote := "写入本地目标"
	if staged {
		stageNote = "经本地中转目录 " + s.stagingRoot() + " 复制到目标"
	}
	s.taskLog().Infof(module, "开始备份 %s：%d 张表 -> %s（任务 %s，%s）", request.Database, len(request.Tables), request.Destination, request.ID, stageNote)
	s.emit(Progress{ID: request.ID, Status: model.BackupRunning, Stage: StagePrepare, StagingDir: s.progressStagingDir(), Message: "准备备份"})
	manifest := model.BackupManifest{
		Version: 1, ID: request.ID, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Database: request.Database, Source: s.Source.Name(), Origin: s.origin, Destination: request.Destination,
		DateRange: request.DateRange, Status: model.BackupRunning, Staged: staged,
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
	if _, err := s.persistManifest(store, manifest); err != nil {
		return manifest, err
	}
	return s.run(ctx, store, manifest, nil)
}

// Resume intentionally reuses the persisted destination and source metadata.
// It never marks a partial unit complete: completed tables and slices are
// verified according to Service.Verify (fast mode by default: existence +
// byte size without reading file payloads; full mode: SHA-256). Any anomaly on
// an already-completed table aborts before mutating the manifest or re-exporting,
// while incomplete split tables only re-export failed or pending dates.
func (s *Service) Resume(ctx context.Context, destination, id string) (model.BackupManifest, error) {
	if task := logging.TaskFromContext(ctx); task != "" {
		s.TaskID = task
	}
	store, err := storage.NewStore(destination)
	if err != nil {
		return model.BackupManifest{}, err
	}
	manifest, err := store.LoadManifest(id)
	if err != nil {
		return manifest, err
	}
	if manifest.Staged {
		if _, err := s.preflightStaging(); err != nil {
			return manifest, err
		}
	}
	s.staged = manifest.Staged
	if manifest.Origin == "" {
		return manifest, errors.New("清单缺少原连接身份，不能续接；请新建备份")
	}
	if manifest.Origin != s.origin || manifest.Source != s.Source.Name() {
		return manifest, errors.New("当前连接不是备份的原连接；请切回原连接后续接")
	}
	if manifest.Status == model.BackupCompleted {
		return manifest, nil
	}
	verifyCfg, err := s.effectiveVerifyConfig()
	if err != nil {
		return manifest, err
	}
	s.TablesLock()
	defer s.TablesUnlock()
	split := manifest.Split != nil && manifest.Split.Enabled && manifest.DateRange.Enabled()
	var names []string
	for _, table := range manifest.Tables {
		if table.Status != model.TableCompleted {
			names = append(names, table.Name)
		}
	}
	release, err := s.Guard.Acquire(id, s.Source.Name(), manifest.Database, names, false)
	if err != nil {
		return manifest, err
	}
	defer release()
	verifyRes, err := s.verifyResumeFiles(ctx, store, &manifest, split, verifyCfg)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return s.interrupted(ctx, store, manifest, err)
		}
		return manifest, err
	}
	s.taskLog().Infof(module, "任务 %s · 续接备份 %s：%d 张表 -> %s%s", manifest.ID, manifest.Database, len(manifest.Tables), manifest.Destination, stagedNote(manifest.Staged))
	s.emit(Progress{ID: manifest.ID, Status: model.BackupRunning, Stage: StagePrepare, StagingDir: s.progressStagingDir(), Message: "续接备份"})
	manifest.Status = model.BackupRunning
	manifest.Error = ""
	manifest.UpdatedAt = time.Now().UTC()
	if _, err := s.persistManifest(store, manifest); err != nil {
		return manifest, err
	}
	return s.run(ctx, store, manifest, verifyRes)
}

func (s *Service) run(ctx context.Context, store *storage.Store, manifest model.BackupManifest, verifyRes *verifyPhaseResult) (model.BackupManifest, error) {
	split := manifest.Split != nil && manifest.Split.Enabled && manifest.DateRange.Enabled()
	runStarted := time.Now()
	done := 0
	for index := range manifest.Tables {
		table := &manifest.Tables[index]
		if table.Status != model.TableCompleted {
			continue
		}
		if verifyRes != nil {
			done++
			continue
		}
		if table.Layout == model.DayLayout {
			if !tableDayDigestsOK(s.taskLog(), store, manifest.ID, table) {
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
			if err := s.planDaySlices(ctx, manifest, table); err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
					return s.interrupted(ctx, store, manifest, err)
				}
				return s.failed(store, manifest, table, fmt.Errorf("plan day slices for %s: %w", table.Name, err))
			}
			// A days-layout table discards leftovers by day before exporting:
			// stale .part files and the committed file of every day about to be
			// re-exported are garbage, never data — the resumption unit is the
			// whole day.
			if table.Layout == model.DayLayout {
				if err := removeDayPartFiles(store, manifest.ID, table.Name); err != nil {
					return s.failed(store, manifest, table, fmt.Errorf("clean partial day files for %s: %w", table.Name, err))
				}
			}
			for i := range table.Slices {
				slice := &table.Slices[i]
				total++
				s.taskLog().Debugf(module, "任务 %s · 按天计划 %s 第 %d/%d 天 %s", manifest.ID, table.Name, slice.Index+1, len(table.Slices), slice.Day)
				if verifyRes != nil {
					if slice.Status == model.TableCompleted && len(slice.Days) > 0 && !verifyRes.failedSlices[[2]int{index, i}] {
						done++
						continue
					}
				} else if slice.Status == model.TableCompleted && s.sliceDigestOK(store, manifest.ID, table, slice) {
					done++
					continue
				}
				if s.staged && slice.Stage == model.StageStaged && s.stagingArtifactOK(manifest.ID, table.Name, slice.Day, slice.StagingPath, slice.StagingBytes, slice.Digest) {
					// A complete local staging file survives interruption and
					// restart: keep its metadata so the next attempt only copies
					// to the destination and never re-queries ClickHouse.
					slice.Status = model.TablePending
					slice.Days = nil
					continue
				}
				if slice.StagingPath != "" {
					if abs, err := s.resolveStagingRel(slice.StagingPath); err == nil {
						_ = os.Remove(abs)
					}
				}
				slice.Status = model.TablePending
				slice.Stage = ""
				slice.StagingPath = ""
				slice.StagingBytes = 0
				slice.StagingRows = 0
				slice.ConfirmedBytes = 0
				slice.Digest = ""
				slice.Days = nil
				slice.Metrics = nil
				if table.Layout == model.DayLayout && slice.Day != "" {
					if err := removeDayFile(store, manifest.ID, table.Name, slice.Day); err != nil {
						return s.failed(store, manifest, table, fmt.Errorf("clean day file for %s day %s: %w", table.Name, slice.Day, err))
					}
				}
			}
		}
		manifest.UpdatedAt = time.Now().UTC()
		if _, err := s.persistManifest(store, manifest); err != nil {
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
		// No per-table state manifest write: the in-memory state drives
		// progress and a resume re-derives pending work from the last
		// checkpoint, saving one destination metadata write per table.
		s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Table: table.Name, Done: done, Total: total, Message: "正在读取 ClickHouse"})

		createSQL, err := s.Source.CreateStatement(ctx, manifest.Database, table.Name)
		if err != nil {
			return s.failed(store, manifest, table, fmt.Errorf("get schema for %s: %w", table.Name, err))
		}
		table.CreateSQL = createSQL

		var exportErr error
		var wholeMetrics *model.UnitMetrics
		if split {
			exportErr = s.exportSliced(ctx, store, &manifest, table, &done, total)
		} else {
			rangeFrom, rangeTo := "", ""
			if manifest.DateRange.Enabled() {
				rangeFrom = manifest.DateRange.From.UTC().Format("2006-01-02")
				rangeTo = manifest.DateRange.To.UTC().Format("2006-01-02")
			}
			wholeMetrics = newUnitMetrics(table.Name, "", rangeFrom, rangeTo)
			wholeMetrics.StagingUsed = s.staged
			var gap *model.ExportGap
			gap, exportErr = s.retryUnit(ctx, manifest.ID, table.Name, "", rangeFrom, rangeTo, wholeMetrics, func() error {
				return s.exportWhole(ctx, store, &manifest, table, wholeMetrics)
			})
			if gap != nil {
				finalizeUnitMetrics(wholeMetrics, "gap", nil)
				wholeMetrics.Error = gap.Reason
				table.Metrics = wholeMetrics
				s.recordGap(&manifest, gap)
				table.Status, table.Error = model.TableFailed, gap.Reason
				manifest.UpdatedAt = time.Now().UTC()
				if _, err := s.persistManifest(store, manifest); err != nil {
					return manifest, err
				}
				s.logUnitMetrics(manifest.ID, table.Name, "", wholeMetrics)
				s.emitUnitMetrics(manifest.ID, table.Name, wholeMetrics, done, total, "缺口已记录")
				continue
			}
			if exportErr == nil {
				done++
				if clearGap(&manifest, table.Name, "") {
					manifest.UpdatedAt = time.Now().UTC()
					dur, err := s.persistManifest(store, manifest)
					if err != nil {
						return manifest, err
					}
					wholeMetrics.ManifestMs += dur.Milliseconds()
					table.Metrics = wholeMetrics
				}
				finalizeUnitMetrics(wholeMetrics, "completed", nil)
				table.Metrics = wholeMetrics
				s.logUnitMetrics(manifest.ID, table.Name, "", wholeMetrics)
				s.emitUnitMetrics(manifest.ID, table.Name, wholeMetrics, done, total, "已校验并保存")
			}
		}
		if exportErr != nil {
			if wholeMetrics != nil {
				finalizeUnitMetrics(wholeMetrics, "failed", exportErr)
				table.Metrics = wholeMetrics
				s.logUnitMetrics(manifest.ID, table.Name, "", wholeMetrics)
			}
			if errors.Is(exportErr, context.Canceled) || errors.Is(exportErr, context.DeadlineExceeded) || ctx.Err() != nil {
				return s.interrupted(ctx, store, manifest, exportErr)
			}
			return s.failed(store, manifest, table, exportErr)
		}
		if table.Status == model.TableCompleted {
			s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Table: table.Name, Done: done, Total: total, Message: "已校验并保存"})
		}
	}
	if err := ctx.Err(); err != nil {
		return s.interrupted(ctx, store, manifest, err)
	}
	if len(manifest.Gaps) > 0 {
		err := gapSummary(manifest, done, total)
		manifest.Status = model.BackupFailed
		manifest.UpdatedAt = time.Now().UTC()
		manifest.Error = err.Error()
		if _, saveErr := s.persistManifest(store, manifest); saveErr != nil {
			return manifest, saveErr
		}
		s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Done: done, Total: total, Message: manifest.Error})
		s.taskLog().Errorf(module, "%s", manifest.Error)
		return manifest, err
	}
	manifest.Gaps = nil
	manifest.Status = model.BackupCompleted
	manifest.UpdatedAt = time.Now().UTC()
	manifest.Error = ""
	if _, err := s.persistManifest(store, manifest); err != nil {
		return manifest, err
	}
	if manifest.Staged {
		s.cleanupStagingBackupDir(manifest.ID)
	}
	s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Done: done, Total: total, Message: "备份完成"})
	var totalRows, totalBytes int64
	for _, t := range manifest.Tables {
		totalRows += t.Rows
		totalBytes += t.Bytes
	}
	s.taskLog().Infof(module, "备份完成（任务 %s）：%d 张表，%d 行 / %s，总耗时 %s", manifest.ID, len(manifest.Tables), totalRows, humanBytes(totalBytes), time.Since(runStarted).Round(time.Second))
	return manifest, nil
}

// planDaySlices materializes a table's day plan once. A resume finds the
// plan already persisted and keeps it, so every resume exports the identical
// day windows — no boundary can shift between attempts.
//
// One slice = one calendar day in the date column's timezone (the resolved
// DateColumn.Zone): each day is a single query bounded by [dayStart,
// nextDayStart) rendered with explicit toDateTime/toDateTime64 literals and
// written to one file named YYYY-MM-DD.jsonl. The resumption unit is
// 「表 × 天」: a re-exported day is deleted first, so its file always holds
// a whole day's rows.
//
// A manifest planned by a pre-day-granularity version is rejected: the old
// Slices carry key-band or sub-day window state this version cannot
// reproduce, so resume fails the run with a clear message instead of
// silently mixing layouts.
func (s *Service) planDaySlices(ctx context.Context, manifest model.BackupManifest, table *model.TableManifest) error {
	if len(table.Slices) != 0 {
		if table.Layout != model.DayLayout {
			return errors.New("分片清单是旧版粒度（排序键或子日窗口），无法续接；请新建备份")
		}
		for i := range table.Slices {
			if table.Slices[i].KeyColumn != "" || table.Slices[i].Day == "" {
				return errors.New("分片清单是旧版粒度（排序键或子日窗口），无法续接；请新建备份")
			}
		}
		return nil
	}
	dc, err := s.Source.DateColumn(ctx, manifest.Database, table.Name, manifest.DateRange.Column)
	if err != nil {
		return fmt.Errorf("resolve date column for %s: %w", table.Name, err)
	}
	table.Layout = model.DayLayout
	windows, err := model.DayWindows(ctx, manifest.DateRange.From, manifest.DateRange.To, dc.Zone)
	if err != nil {
		return fmt.Errorf("plan day slices for %s: %w", table.Name, err)
	}
	table.Slices = make([]model.SliceManifest, 0, len(windows))
	for i, w := range windows {
		table.Slices = append(table.Slices, model.SliceManifest{
			Index: i, From: w[0], To: w[1], Status: model.TablePending,
			Day: w[0].In(dc.Zone).Format("2006-01-02"),
		})
	}
	return nil
}

// sliceDigestOK re-verifies a persisted completed day slice: its day file
// must exist and match the recorded sha256, otherwise the slice is marked
// pending again so the whole day is re-exported rather than trusted.
func (s *Service) sliceDigestOK(store *storage.Store, id string, table *model.TableManifest, slice *model.SliceManifest) bool {
	if table.Layout == model.DayLayout {
		return sliceDayDigestsOK(store, id, slice)
	}
	// Legacy layouts (Layout empty, or Slices carrying key-band state) can no
	// longer be verified — planDaySlices already refused to continue them.
	return false
}

// exportWhole is the unsplit path: query streams the whole range into either
// a local staging file (network destination) or a direct local .part file,
// then commits/copies atomically under the table's final name.
func (s *Service) exportWhole(ctx context.Context, store *storage.Store, manifest *model.BackupManifest, table *model.TableManifest, metrics *model.UnitMetrics) error {
	staged := s.staged
	var dateRange *clickhouse.DateRange
	if manifest.DateRange.Enabled() {
		// Even the unsplit path interprets the day bounds in the column's own
		// timezone (declared zone, else the server's) — the range semantics
		// are the same whether the data lands in one file or per-day files.
		dc, dcErr := s.Source.DateColumn(ctx, manifest.Database, table.Name, manifest.DateRange.Column)
		if dcErr != nil {
			return fmt.Errorf("resolve date column for %s: %w", table.Name, dcErr)
		}
		dateRange = toClickHouseRange(manifest.DateRange, dc)
	}
	finalPath := store.TablePath(manifest.ID, table.Name)
	finalRel := filepath.ToSlash(filepath.Join("tables", storage.SafePart(table.Name)+".jsonl"))
	var digest string
	var rows, bytes int64
	streamFn := func(dst io.Writer) (int64, int64, error) {
		return s.stream(ctx, manifest.Database, table.Name, dateRange, dst)
	}
	if staged {
		stagedReady := table.Stage == model.StageStaged && s.stagingArtifactOK(manifest.ID, table.Name, "", table.StagingPath, table.StagingBytes, table.Digest)
		if !stagedReady {
			if table.StagingPath != "" {
				if abs, err := s.resolveStagingRel(table.StagingPath); err == nil {
					_ = os.Remove(abs)
				}
			}
			rel := stagingRelPath(manifest.ID, table.Name, "")
			abs, err := s.resolveStagingRel(rel)
			if err != nil {
				return err
			}
			s.emitStage(manifest.ID, table.Name, "", StageQueryToLocal, metrics, "整表导出 "+table.Name+" 写入本地中转")
			res, err := s.writeUnitFile(ctx, abs, metrics, streamFn)
			if err != nil {
				return fmt.Errorf("export %s: %w", table.Name, err)
			}
			s.manifest.Lock()
			table.Stage = model.StageStaged
			table.StagingPath = rel
			table.StagingBytes = res.bytes
			table.StagingRows = res.rows
			table.ConfirmedBytes = 0
			table.Digest = res.digest
			table.LastStageAt = time.Now().UTC()
			manifest.UpdatedAt = time.Now().UTC()
			dur, saveErr := s.persistManifest(store, *manifest)
			s.manifest.Unlock()
			if metrics != nil {
				metrics.ManifestMs += dur.Milliseconds()
			}
			if saveErr != nil {
				return fmt.Errorf("persist staged table %s: %w", table.Name, saveErr)
			}
		}
		stagingAbs, err := s.resolveStagingRel(table.StagingPath)
		if err != nil {
			return err
		}
		s.emitStage(manifest.ID, table.Name, "", StageCopyToNAS, metrics, "整表 "+table.Name+" 复制到目标")
		partPath := store.TablePartPath(manifest.ID, table.Name)
		if err := s.copyStagingToTarget(ctx, stagingAbs, partPath, finalPath, table.StagingBytes, table.Digest, metrics, func() {
			s.emitStage(manifest.ID, table.Name, "", StageCommit, metrics, "整表 "+table.Name+" 提交确认")
		}); err != nil {
			if errors.Is(err, errStagingInvalid) {
				s.discardWholeStaging(manifest, store, table)
				return fmt.Errorf("staging artifact for %s is invalid: %w", table.Name, err)
			}
			return fmt.Errorf("copy %s to destination: %w", table.Name, err)
		}
		rows, bytes, digest = table.StagingRows, table.StagingBytes, table.Digest
	} else {
		s.emitStage(manifest.ID, table.Name, "", StageWriteLocal, metrics, "整表导出 "+table.Name+" 写入本地目标")
		partPath := store.TablePartPath(manifest.ID, table.Name)
		res, err := s.writeUnitFile(ctx, partPath, metrics, streamFn)
		if err != nil {
			return fmt.Errorf("export %s: %w", table.Name, err)
		}
		s.emitStage(manifest.ID, table.Name, "", StageCommit, metrics, "整表 "+table.Name+" 提交确认")
		if err := s.commitLocalUnit(partPath, finalPath, res.bytes, metrics); err != nil {
			return fmt.Errorf("commit table %s: %w", table.Name, err)
		}
		rows, bytes, digest = res.rows, res.bytes, res.digest
	}
	if metrics != nil {
		metrics.Rows, metrics.Bytes = rows, bytes
	}
	s.manifest.Lock()
	table.DataFile = finalRel
	table.Digest = digest
	table.Rows, table.Bytes = rows, bytes
	table.Status = model.TableCompleted
	table.CompletedAt = time.Now().UTC()
	if staged {
		table.Stage = model.StageCommitted
		table.ConfirmedBytes = bytes
		table.LastStageAt = table.CompletedAt
	}
	manifest.UpdatedAt = time.Now().UTC()
	if metrics != nil {
		finalizeUnitMetrics(metrics, "completed", nil)
		table.Metrics = metrics
	}
	dur, saveErr := s.persistManifest(store, *manifest)
	if saveErr != nil {
		table.Status = model.TableFailed
		if staged {
			// Keep the verified staging metadata so resume copies the existing
			// artifact without re-querying ClickHouse.
			table.Stage = model.StageStaged
			table.ConfirmedBytes = 0
		}
		s.manifest.Unlock()
		return fmt.Errorf("persist completed table %s: %w", table.Name, saveErr)
	}
	if metrics != nil {
		metrics.ManifestMs += dur.Milliseconds()
		finalizeUnitMetrics(metrics, "completed", nil)
		table.Metrics = metrics
	}
	stagingPath := table.StagingPath
	s.manifest.Unlock()
	if staged && stagingPath != "" {
		if abs, err := s.resolveStagingRel(stagingPath); err == nil {
			s.cleanupStagingFile(abs)
		}
	}
	s.taskLog().Debugf(module, "任务 %s · 整表导出完成 %s：%d 行 / %s，耗时 %s", manifest.ID, table.Name, rows, humanBytes(bytes), table.CompletedAt.Sub(table.StartedAt).Round(time.Millisecond))
	return nil
}

// exportSliced runs a table's pending day slices concurrently (bounded by
// Split.Concurrency), then commits the table. Each day slice already wrote
// its final YYYY-MM-DD.jsonl file (directly or via staging) while streaming,
// so committing the table only records them. Only completion/gap checkpoints
// write the destination manifest: per-slice start states stay in memory,
// cutting destination metadata operations without losing per-day recovery.
func (s *Service) exportSliced(ctx context.Context, store *storage.Store, manifest *model.BackupManifest, table *model.TableManifest, done *int, total int) error {
	dc, err := s.Source.DateColumn(ctx, manifest.Database, table.Name, manifest.DateRange.Column)
	if err != nil {
		return fmt.Errorf("resolve date column for %s: %w", table.Name, err)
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
		s.manifest.Lock()
		slice.Status = model.TableInProgress
		slice.StartedAt = time.Now().UTC()
		manifest.UpdatedAt = time.Now().UTC()
		s.manifest.Unlock()
		wg.Add(1)
		entered := make(chan struct{})
		var enteredOnce sync.Once
		markEntered := func() { enteredOnce.Do(func() { close(entered) }) }
		go func(slice *model.SliceManifest) {
			defer wg.Done()
			defer markEntered()
			metrics := newUnitMetrics(table.Name, slice.Day, "", "")
			metrics.StagingUsed = s.staged
			var res *sliceExport
			gap, err := s.retryUnit(ctx, manifest.ID, table.Name, slice.Day, "", "", metrics, func() error {
				// Hold a concurrency slot only for the actual export attempt:
				// a unit waiting between retries must not stall other days.
				queueStart := time.Now()
				select {
				case sem <- struct{}{}:
					// Signal the launcher once the first slot is held so
					// slice attempts start in deterministic plan order even
					// with a narrow concurrency window.
					markEntered()
				case <-ctx.Done():
					markEntered()
					return ctx.Err()
				}
				metrics.QueueWaitMs += time.Since(queueStart).Milliseconds()
				defer func() { <-sem }()
				if err := ctx.Err(); err != nil {
					return err
				}
				errMu.Lock()
				stopped := firstErr
				errMu.Unlock()
				if stopped != nil {
					return stopped
				}
				var exportErr error
				res, exportErr = s.exportDay(ctx, store, manifest, table.Name, slice, dc, metrics)
				if exportErr != nil && !retryable(exportErr) {
					errMu.Lock()
					if firstErr == nil {
						firstErr = exportErr
					}
					errMu.Unlock()
				}
				return exportErr
			})
			if err != nil {
				s.manifest.Lock()
				slice.Status = model.TablePending
				finalizeUnitMetrics(metrics, "failed", err)
				slice.Metrics = metrics
				doneNow := *done
				s.manifest.Unlock()
				setErr(err)
				s.logUnitMetrics(manifest.ID, table.Name, slice.Day, metrics)
				s.emitUnitMetrics(manifest.ID, table.Name, metrics, doneNow, total, "导出失败")
				return
			}
			if gap != nil {
				s.manifest.Lock()
				slice.Status = model.TableFailed
				finalizeUnitMetrics(metrics, "gap", nil)
				metrics.Error = gap.Reason
				slice.Metrics = metrics
				s.recordGap(manifest, gap)
				manifest.UpdatedAt = time.Now().UTC()
				dur, saveErr := s.persistManifest(store, *manifest)
				if saveErr != nil {
					setErr(fmt.Errorf("persist gap %s: %w", slice.Day, saveErr))
				} else {
					metrics.ManifestMs += dur.Milliseconds()
					finalizeUnitMetrics(metrics, "gap", nil)
					metrics.Error = gap.Reason
					slice.Metrics = metrics
				}
				doneNow := *done
				s.manifest.Unlock()
				s.logUnitMetrics(manifest.ID, table.Name, slice.Day, metrics)
				s.emitUnitMetrics(manifest.ID, table.Name, metrics, doneNow, total, "缺口已记录")
				return
			}
			s.manifest.Lock()
			slice.Rows, slice.Bytes, slice.Digest = res.rows, res.bytes, res.digest
			slice.Days = res.days
			slice.Status = model.TableCompleted
			slice.CompletedAt = time.Now().UTC()
			if s.staged {
				slice.Stage = model.StageCommitted
				slice.ConfirmedBytes = res.bytes
				slice.LastStageAt = slice.CompletedAt
			}
			clearGap(manifest, table.Name, slice.Day)
			manifest.UpdatedAt = time.Now().UTC()
			finalizeUnitMetrics(metrics, "completed", nil)
			slice.Metrics = metrics
			dur, saveErr := s.persistManifest(store, *manifest)
			if saveErr != nil {
				// The day file is committed but its completion state is not.
				// For staged targets keep the staging metadata so resume only
				// retries the copy and completion checkpoint, not the query.
				slice.Status = model.TablePending
				slice.Days = nil
				if s.staged {
					slice.Stage = model.StageStaged
					slice.ConfirmedBytes = 0
				} else {
					slice.Digest = ""
				}
				finalizeUnitMetrics(metrics, "failed", saveErr)
				slice.Metrics = metrics
				s.manifest.Unlock()
				setErr(fmt.Errorf("persist slice %d state: %w", slice.Index, saveErr))
				s.logUnitMetrics(manifest.ID, table.Name, slice.Day, metrics)
				return
			}
			metrics.ManifestMs += dur.Milliseconds()
			finalizeUnitMetrics(metrics, "completed", nil)
			slice.Metrics = metrics
			sliceIndex := slice.Index
			doneNow := *done
			*done++
			s.manifest.Unlock()
			if s.staged && res.stagingAbs != "" {
				s.cleanupStagingFile(res.stagingAbs)
			}
			s.logUnitMetrics(manifest.ID, table.Name, slice.Day, metrics)
			s.emitUnitMetrics(manifest.ID, table.Name, metrics, doneNow, total, fmt.Sprintf("第 %d/%d 天（%s）已导出", sliceIndex+1, len(table.Slices), slice.Day))
			s.taskLog().Debugf(module, "任务 %s · 按天导出完成 %s 第 %d/%d 天 %s：%d 行 / %s，耗时 %s", manifest.ID,
				table.Name, sliceIndex+1, len(table.Slices), slice.Day, res.rows, humanBytes(res.bytes), slice.CompletedAt.Sub(slice.StartedAt).Round(time.Millisecond))
		}(slice)
		// Wait until this slice either holds a concurrency slot or has given
		// up before launching the next one: slots are handed out in plan
		// order, while the next slices still run concurrently up to the limit.
		<-entered
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, slice := range table.Slices {
		if slice.Status != model.TableCompleted {
			table.Status = model.TableFailed
			table.Error = "存在未完成日期，可手动续接"
			manifest.UpdatedAt = time.Now().UTC()
			_, err := s.persistManifest(store, *manifest)
			return err
		}
	}
	return s.finalizeDayTable(store, manifest, table)
}

// sliceExport is one day slice's export outcome. days carries the single
// committed day file entry (kept as a list for restore planning). stagingAbs
// names the local staging file to delete only after the completion checkpoint
// has persisted.
type sliceExport struct {
	rows       int64
	bytes      int64
	digest     string
	days       []model.DateFile
	stagingAbs string
}

// discardStagingSlice clears slice staging metadata and removes the local
// artifact so a retry re-runs the day query instead of copying invalid data.
func (s *Service) discardStagingSlice(manifest *model.BackupManifest, slice *model.SliceManifest) {
	s.manifest.Lock()
	rel := slice.StagingPath
	slice.Stage = ""
	slice.StagingPath = ""
	slice.StagingBytes = 0
	slice.StagingRows = 0
	slice.ConfirmedBytes = 0
	slice.Digest = ""
	slice.Days = nil
	slice.Rows, slice.Bytes = 0, 0
	manifest.UpdatedAt = time.Now().UTC()
	s.manifest.Unlock()
	if rel != "" {
		if abs, err := s.resolveStagingRel(rel); err == nil {
			s.cleanupStagingFile(abs)
		}
	}
}

func (s *Service) discardWholeStaging(manifest *model.BackupManifest, store *storage.Store, table *model.TableManifest) {
	s.manifest.Lock()
	rel := table.StagingPath
	table.Stage = ""
	table.StagingPath = ""
	table.StagingBytes = 0
	table.StagingRows = 0
	table.ConfirmedBytes = 0
	table.Digest = ""
	manifest.UpdatedAt = time.Now().UTC()
	s.manifest.Unlock()
	if rel != "" {
		if abs, err := s.resolveStagingRel(rel); err == nil {
			s.cleanupStagingFile(abs)
		}
	}
}

// exportDay exports one day window: for a network destination it writes a
// complete local staging file and checkpoints that metadata, then copies the
// staging file to the destination, verifies digest/bytes and atomically
// commits it. A retry or resume with a valid staging file skips the query
// entirely and only performs the copy/commit stages. For local destinations
// it streams directly into the destination .part and commits atomically.
func (s *Service) exportDay(ctx context.Context, store *storage.Store, manifest *model.BackupManifest, table string, slice *model.SliceManifest, dc *clickhouse.DateColumn, metrics *model.UnitMetrics) (*sliceExport, error) {
	rng := &clickhouse.DateRange{Column: manifest.DateRange.Column, From: slice.From, To: slice.To}
	// The day bounds are already instants; Date/Date32 still need the day
	// zone to turn them into calendar labels.
	rng.Zone = dc.Zone
	rng.EpochDateColumn = dc.EpochTicksPerSecond != 0
	streamFn := func(dst io.Writer) (int64, int64, error) {
		return s.stream(ctx, manifest.Database, table, rng, dst)
	}
	partPath := store.DayFilePartPath(manifest.ID, table, slice.Day)
	finalPath := store.DayFilePath(manifest.ID, table, slice.Day)
	if s.staged {
		stagedReady := slice.Stage == model.StageStaged && s.stagingArtifactOK(manifest.ID, table, slice.Day, slice.StagingPath, slice.StagingBytes, slice.Digest)
		if !stagedReady {
			if slice.StagingPath != "" {
				if abs, err := s.resolveStagingRel(slice.StagingPath); err == nil {
					_ = os.Remove(abs)
				}
			}
			rel := stagingRelPath(manifest.ID, table, slice.Day)
			abs, err := s.resolveStagingRel(rel)
			if err != nil {
				return nil, err
			}
			s.emitStage(manifest.ID, table, slice.Day, StageQueryToLocal, metrics, fmt.Sprintf("按天导出 %s %s 写入本地中转", table, slice.Day))
			res, err := s.writeUnitFile(ctx, abs, metrics, streamFn)
			if err != nil {
				return nil, fmt.Errorf("export %s day %s: %w", table, slice.Day, err)
			}
			s.manifest.Lock()
			slice.Status = model.TablePending
			slice.Stage = model.StageStaged
			slice.StagingPath = rel
			slice.StagingBytes = res.bytes
			slice.StagingRows = res.rows
			slice.ConfirmedBytes = 0
			slice.Digest = res.digest
			slice.LastStageAt = time.Now().UTC()
			manifest.UpdatedAt = time.Now().UTC()
			dur, saveErr := s.persistManifest(store, *manifest)
			s.manifest.Unlock()
			if metrics != nil {
				metrics.ManifestMs += dur.Milliseconds()
			}
			if saveErr != nil {
				return nil, fmt.Errorf("persist staged slice %s day %s: %w", table, slice.Day, saveErr)
			}
			slice.Rows, slice.Bytes = res.rows, res.bytes
		}
		stagingAbs, err := s.resolveStagingRel(slice.StagingPath)
		if err != nil {
			return nil, err
		}
		s.emitStage(manifest.ID, table, slice.Day, StageCopyToNAS, metrics, fmt.Sprintf("按天 %s %s 复制到目标", table, slice.Day))
		if err := s.copyStagingToTarget(ctx, stagingAbs, partPath, finalPath, slice.StagingBytes, slice.Digest, metrics, func() {
			s.emitStage(manifest.ID, table, slice.Day, StageCommit, metrics, fmt.Sprintf("按天 %s %s 提交确认", table, slice.Day))
		}); err != nil {
			if errors.Is(err, errStagingInvalid) {
				s.discardStagingSlice(manifest, slice)
				return nil, fmt.Errorf("staging artifact for %s day %s is invalid: %w", table, slice.Day, err)
			}
			return nil, fmt.Errorf("copy %s day %s to destination: %w", table, slice.Day, err)
		}
		rows, bytes, digest := slice.StagingRows, slice.StagingBytes, slice.Digest
		if metrics != nil {
			metrics.Rows, metrics.Bytes = rows, bytes
		}
		s.manifest.Lock()
		slice.Stage = model.StageCommitted
		slice.ConfirmedBytes = bytes
		slice.LastStageAt = time.Now().UTC()
		manifest.UpdatedAt = time.Now().UTC()
		s.manifest.Unlock()
		return &sliceExport{rows: rows, bytes: bytes, digest: digest, stagingAbs: stagingAbs, days: []model.DateFile{{
			Date: slice.Day, File: storage.DayFileRel(table, slice.Day), Digest: digest, Rows: rows, Bytes: bytes,
		}}}, nil
	}
	s.emitStage(manifest.ID, table, slice.Day, StageWriteLocal, metrics, fmt.Sprintf("按天导出 %s %s 写入本地目标", table, slice.Day))
	res, err := s.writeUnitFile(ctx, partPath, metrics, streamFn)
	if err != nil {
		return nil, fmt.Errorf("export %s day %s: %w", table, slice.Day, err)
	}
	s.emitStage(manifest.ID, table, slice.Day, StageCommit, metrics, fmt.Sprintf("按天 %s %s 提交确认", table, slice.Day))
	if err := s.commitLocalUnit(partPath, finalPath, res.bytes, metrics); err != nil {
		return nil, fmt.Errorf("commit %s day %s: %w", table, slice.Day, err)
	}
	if metrics != nil {
		metrics.Rows, metrics.Bytes = res.rows, res.bytes
	}
	return &sliceExport{rows: res.rows, bytes: res.bytes, digest: res.digest, days: []model.DateFile{
		{Date: slice.Day, File: storage.DayFileRel(table, slice.Day), Digest: res.digest, Rows: res.rows, Bytes: res.bytes},
	}}, nil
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
	s.taskLog().Debugf(module, "任务 %s · 按天导出完成 %s：%d 个日期文件 / %d 行 / %s，耗时 %s", manifest.ID,
		table.Name, len(files), rows, humanBytes(bytes), table.CompletedAt.Sub(table.StartedAt).Round(time.Millisecond))
	if _, err := s.persistManifest(store, *manifest); err != nil {
		return fmt.Errorf("persist completed table %s: %w", table.Name, err)
	}
	return nil
}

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
	_, _ = s.persistManifest(store, manifest)
	s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Message: manifest.Error})
	s.taskLog().Warnf(module, "备份中断（任务 %s）：%s", manifest.ID, clickhouse.SafeReason(manifest.Error))
	return manifest, err
}

func (s *Service) failed(store *storage.Store, manifest model.BackupManifest, table *model.TableManifest, err error) (model.BackupManifest, error) {
	table.Status = model.TableFailed
	table.Error = err.Error()
	manifest.Status = model.BackupFailed
	manifest.Error = err.Error()
	manifest.UpdatedAt = time.Now().UTC()
	_, _ = s.persistManifest(store, manifest)
	s.emit(Progress{ID: manifest.ID, Status: manifest.Status, Table: table.Name, Message: err.Error()})
	s.taskLog().Errorf(module, "备份失败（任务 %s）表 %s：%s", manifest.ID, table.Name, clickhouse.SafeReason(err.Error()))
	return manifest, err
}

// TablesLock serializes writes to one destination. The source and scheduler
// remain independent; only concurrent mutations of a backup store are guarded.
func (s *Service) TablesLock()   { s.mu.Lock() }
func (s *Service) TablesUnlock() { s.mu.Unlock() }

// Ensure io remains part of the public service contract for callers that wrap
// progress/export streams.
var _ io.Writer = io.Discard
