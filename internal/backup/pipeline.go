package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

const (
	// DefaultStagingMaxBytes caps how much local staging a single sliced table
	// may hold before query workers pause for copy workers to drain it.
	DefaultStagingMaxBytes int64 = 4 << 30
	// DefaultCopyWorkers keeps NAS copies conservatively serialized so a slow
	// share is not flooded with parallel metadata operations.
	DefaultCopyWorkers = 1
	// MaxCopyWorkers bounds configured copy concurrency.
	MaxCopyWorkers = 4
	// maxStagingRecycles bounds how often a single day may be re-queried after
	// its completed local staging artifact fails verification/copy.
	maxStagingRecycles = 3
)

// errCopyNeedsRequery is a non-retryable sentinel used inside one copy
// attempt: the staged artifact is missing or failed verification, so the unit
// is handed back to the query stage instead of being copied again.
var errCopyNeedsRequery = errors.New("staged artifact needs a fresh query")

func (s *Service) stagingLimit() int64 {
	if s.StagingMaxBytes > 0 {
		return s.StagingMaxBytes
	}
	return DefaultStagingMaxBytes
}

func (s *Service) copyWorkerCount() int {
	if s.CopyWorkers <= 0 {
		return DefaultCopyWorkers
	}
	if s.CopyWorkers > MaxCopyWorkers {
		return MaxCopyWorkers
	}
	return s.CopyWorkers
}

func (s *Service) queueLimit(concurrency int) int {
	if s.QueueCapacity > 0 {
		if s.QueueCapacity > 64 {
			return 64
		}
		return s.QueueCapacity
	}
	if concurrency < 1 {
		return 1
	}
	if concurrency > 64 {
		return 64
	}
	return concurrency
}

type stagedInfo struct {
	rel    string
	abs    string
	bytes  int64
	rows   int64
	digest string
}

// stagedUnit is one day slice travelling through the query -> copy pipeline.
// Its metrics pointer is owned by exactly one stage at a time; channel sends
// hand ownership from the query producer to the copy worker and back to a
// re-query worker when a local artifact is invalid.
type stagedUnit struct {
	sliceIndex  int
	day         string
	metrics     *model.UnitMetrics
	enqueuedAt  time.Time
	outstanding bool
	recycles    int
}

type stagedPipeline struct {
	svc      *Service
	store    *storage.Store
	manifest *model.BackupManifest
	table    *model.TableManifest
	dc       *clickhouse.DateColumn
	done     *int
	total    int

	pipeCtx   context.Context
	cancel    context.CancelFunc
	copyQueue chan *stagedUnit
	requeryCh chan *stagedUnit
	querySem  chan struct{}
	workersWG sync.WaitGroup
	doneCh    chan struct{}
	doneOnce  bool

	mu           sync.Mutex
	notify       chan struct{}
	stagingBytes int64
	outstanding  int
	activeCopies int
	pending      int

	errMu    sync.Mutex
	firstErr error
}

// exportStagedSliced decouples ClickHouse -> local staging from staging -> NAS
// copy. Query producers write and checkpoint complete local day files, then
// hand them to a bounded queue consumed by independent copy workers. Backpressure
// only applies when the queue is full, staging bytes reach the configured cap,
// or the reserved local free space is insufficient. Copy failures are retried
// by copy workers without re-running the day query; every day must finish the
// NAS commit and verification before the table is complete.
func (s *Service) exportStagedSliced(ctx context.Context, store *storage.Store, manifest *model.BackupManifest, table *model.TableManifest, dc *clickhouse.DateColumn, done *int, total int) error {
	concurrency := manifest.Split.Concurrency
	if concurrency < 1 {
		concurrency = 1
	}
	p := &stagedPipeline{
		svc: s, store: store, manifest: manifest, table: table, dc: dc, done: done, total: total,
		copyQueue: make(chan *stagedUnit, s.queueLimit(concurrency)),
		requeryCh: make(chan *stagedUnit, maxInt(1, len(table.Slices))),
		querySem:  make(chan struct{}, concurrency),
		doneCh:    make(chan struct{}),
		notify:    make(chan struct{}),
	}
	p.pipeCtx, p.cancel = context.WithCancel(ctx)
	defer p.cancel()

	units, preBytes, preOutstanding := p.buildUnits()
	p.setInitialState(preBytes, preOutstanding, len(units))

	for i := 0; i < s.copyWorkerCount(); i++ {
		p.workersWG.Add(1)
		go func() {
			defer p.workersWG.Done()
			p.copyWorker()
		}()
	}
	p.workersWG.Add(1)
	go func() {
		defer p.workersWG.Done()
		p.requeryWorker()
	}()
	for _, unit := range units {
		unit := unit
		p.workersWG.Add(1)
		go func() {
			defer p.workersWG.Done()
			p.produce(unit)
		}()
	}

	p.waitForDone(ctx)
	if p.pendingCount() == 0 && p.pipeCtx.Err() == nil {
		close(p.copyQueue)
		close(p.requeryCh)
		p.workersWG.Wait()
	} else {
		p.cancel()
		p.workersWG.Wait()
	}
	if err := p.stopped(); err != nil {
		return err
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

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func (p *stagedPipeline) buildUnits() ([]*stagedUnit, int64, int) {
	var units []*stagedUnit
	var preBytes int64
	preOutstanding := 0
	for i := range p.table.Slices {
		slice := &p.table.Slices[i]
		if slice.Status == model.TableCompleted {
			continue
		}
		metrics := newUnitMetrics(p.table.Name, slice.Day, "", "")
		metrics.StagingUsed = true
		unit := &stagedUnit{sliceIndex: i, day: slice.Day, metrics: metrics}
		if slice.Stage == model.StageStaged && p.svc.stagingArtifactOK(p.manifest.ID, p.table.Name, slice.Day, slice.StagingPath, slice.StagingBytes, slice.Digest) {
			unit.outstanding = true
			metrics.Rows, metrics.Bytes = slice.StagingRows, slice.StagingBytes
			metrics.Stage = StageCopyToNAS
			preBytes += slice.StagingBytes
			preOutstanding++
		}
		units = append(units, unit)
	}
	return units, preBytes, preOutstanding
}

func (p *stagedPipeline) produce(unit *stagedUnit) {
	ctx := p.pipeCtx
	slice := &p.table.Slices[unit.sliceIndex]
	if unit.outstanding {
		if err := p.enqueueUnit(ctx, unit); err != nil {
			if p.pipeCtx.Err() == nil {
				p.setErr(err)
			}
			p.finishFailure(unit, err)
		}
		return
	}
	gap, err := p.svc.retryUnit(ctx, p.manifest.ID, p.table.Name, slice.Day, "", "", unit.metrics, func() error {
		release, err := p.acquireQuery(ctx, unit.metrics)
		if err != nil {
			return err
		}
		defer release()
		if err := p.stageFresh(ctx, unit, true); err != nil {
			return err
		}
		return p.enqueueUnit(ctx, unit)
	})
	if gap != nil {
		p.finishGap(unit, *gap, false)
		return
	}
	if err != nil {
		if p.pipeCtx.Err() == nil && !errors.Is(err, context.Canceled) {
			p.setErr(err)
		}
		p.finishFailure(unit, err)
	}
}

func (p *stagedPipeline) acquireQuery(ctx context.Context, metrics *model.UnitMetrics) (func(), error) {
	start := time.Now()
	select {
	case p.querySem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.pipeCtx.Done():
		return nil, p.pipeCtx.Err()
	}
	if err := p.waitAdmission(ctx); err != nil {
		<-p.querySem
		return nil, err
	}
	if metrics != nil {
		metrics.QueueWaitMs += time.Since(start).Milliseconds()
	}
	return func() { <-p.querySem }, nil
}

func (p *stagedPipeline) checkAdmission(limit int64, minFree uint64) (bool, <-chan struct{}, error) {
	p.mu.Lock()
	ch := p.notify
	staged := p.stagingBytes
	active := p.activeCopies
	outstanding := p.outstanding
	p.mu.Unlock()
	queueFull := len(p.copyQueue) >= cap(p.copyQueue)
	capBlocked := staged >= limit
	free, err := p.svc.freeSpace(p.svc.stagingRoot())
	if err != nil {
		return false, nil, fmt.Errorf("检查本地中转目录可用空间：%w", err)
	}
	spaceBlocked := free < minFree
	if !queueFull && !capBlocked && !spaceBlocked {
		return true, nil, nil
	}
	idle := len(p.copyQueue) == 0 && active == 0 && outstanding == 0
	if idle && spaceBlocked && !queueFull && !capBlocked {
		return false, nil, fmt.Errorf("本地中转目录预留空间不足：%s 当前可用 %s，至少需要 %s", p.svc.stagingRoot(), humanBytes(int64(free)), humanBytes(int64(minFree)))
	}
	if idle && capBlocked {
		return false, nil, fmt.Errorf("本地中转目录占用达到容量上限（%s）：已有 %s 中转文件等待续接或清理", humanBytes(limit), humanBytes(staged))
	}
	return false, ch, nil
}

// waitAdmission applies bounded backpressure before a new query starts: pause
// while the copy queue is full, staged bytes reach the capacity cap, or the
// reserved local free space is below the minimum. Waits are cancelled by the
// task or pipeline context and wake whenever a copy frees queue or disk capacity.
func (p *stagedPipeline) waitAdmission(ctx context.Context) error {
	limit := p.svc.stagingLimit()
	minFree := p.svc.minStagingFree()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.pipeCtx.Err(); err != nil {
			return err
		}
		ready, ch, err := p.checkAdmission(limit, minFree)
		if err != nil {
			return err
		}
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.pipeCtx.Done():
			return p.pipeCtx.Err()
		case <-ch:
		}
	}
}

func (p *stagedPipeline) enqueueUnit(ctx context.Context, unit *stagedUnit) error {
	unit.enqueuedAt = time.Now()
	select {
	case p.copyQueue <- unit:
		p.wake()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-p.pipeCtx.Done():
		return p.pipeCtx.Err()
	}
}

// stageFresh streams one day from ClickHouse into local staging and persists
// the resumable "staged" checkpoint (path, bytes, rows, digest). It runs with
// a query semaphore slot held; newOutstanding marks a newly-created pending
// unit entering the copy stage (re-queries of an existing unit keep their
// existing outstanding accounting).
func (p *stagedPipeline) stageFresh(ctx context.Context, unit *stagedUnit, newOutstanding bool) error {
	slice := &p.table.Slices[unit.sliceIndex]
	rel := stagingRelPath(p.manifest.ID, p.table.Name, slice.Day)
	abs, err := p.svc.resolveStagingRel(rel)
	if err != nil {
		return err
	}
	_ = os.Remove(abs)
	metrics := unit.metrics
	p.svc.emitStage(p.manifest.ID, p.table.Name, slice.Day, StageQueryToLocal, metrics, fmt.Sprintf("按天导出 %s %s 写入本地中转", p.table.Name, slice.Day))
	rng := &clickhouse.DateRange{Column: p.manifest.DateRange.Column, From: slice.From, To: slice.To}
	rng.Zone = p.dc.Zone
	rng.EpochDateColumn = p.dc.EpochTicksPerSecond != 0
	streamFn := func(dst io.Writer) (int64, int64, error) {
		return p.svc.stream(ctx, p.manifest.Database, p.table.Name, rng, dst)
	}
	res, err := p.svc.writeUnitFile(ctx, abs, metrics, streamFn)
	if err != nil {
		return fmt.Errorf("export %s day %s: %w", p.table.Name, slice.Day, err)
	}
	p.svc.manifest.Lock()
	slice.Status = model.TablePending
	slice.Stage = model.StageStaged
	slice.StagingPath = rel
	slice.StagingBytes = res.bytes
	slice.StagingRows = res.rows
	slice.ConfirmedBytes = 0
	slice.Digest = res.digest
	slice.LastStageAt = time.Now().UTC()
	p.manifest.UpdatedAt = time.Now().UTC()
	dur, saveErr := p.svc.persistManifest(p.store, *p.manifest)
	p.svc.manifest.Unlock()
	if metrics != nil {
		metrics.ManifestMs += dur.Milliseconds()
	}
	if saveErr != nil {
		_ = os.Remove(abs)
		p.svc.manifest.Lock()
		slice.Stage = ""
		slice.StagingPath = ""
		slice.StagingBytes = 0
		slice.StagingRows = 0
		slice.Digest = ""
		p.manifest.UpdatedAt = time.Now().UTC()
		p.svc.manifest.Unlock()
		return fmt.Errorf("persist staged slice %s day %s: %w", p.table.Name, slice.Day, saveErr)
	}
	if metrics != nil {
		metrics.Rows, metrics.Bytes = res.rows, res.bytes
	}
	p.addStagingBytes(res.bytes)
	if newOutstanding {
		unit.outstanding = true
		p.addOutstanding(1)
	}
	return nil
}

func (p *stagedPipeline) copyWorker() {
	for {
		select {
		case unit, ok := <-p.copyQueue:
			if !ok {
				return
			}
			p.wake()
			p.processCopy(unit)
		case <-p.pipeCtx.Done():
			return
		}
	}
}

func (p *stagedPipeline) processCopy(unit *stagedUnit) {
	p.addActive(1)
	defer p.addActive(-1)
	if !unit.enqueuedAt.IsZero() && unit.metrics != nil {
		unit.metrics.QueueWaitMs += time.Since(unit.enqueuedAt).Milliseconds()
		unit.enqueuedAt = time.Time{}
	}
	if err := p.pipeCtx.Err(); err != nil {
		p.finishFailure(unit, err)
		return
	}
	slice := &p.table.Slices[unit.sliceIndex]
	gap, err := p.svc.retryUnit(p.pipeCtx, p.manifest.ID, p.table.Name, slice.Day, "", "", unit.metrics, func() error {
		if err := p.pipeCtx.Err(); err != nil {
			return err
		}
		cur, err := p.currentStaged(unit)
		if err != nil {
			return errCopyNeedsRequery
		}
		p.svc.emitStage(p.manifest.ID, p.table.Name, slice.Day, StageCopyToNAS, unit.metrics, fmt.Sprintf("按天 %s %s 复制到目标", p.table.Name, slice.Day))
		partPath := p.store.DayFilePartPath(p.manifest.ID, p.table.Name, slice.Day)
		finalPath := p.store.DayFilePath(p.manifest.ID, p.table.Name, slice.Day)
		copyErr := p.svc.copyStagingToTarget(p.pipeCtx, cur.abs, partPath, finalPath, cur.bytes, cur.digest, unit.metrics, func() {
			p.svc.emitStage(p.manifest.ID, p.table.Name, slice.Day, StageCommit, unit.metrics, fmt.Sprintf("按天 %s %s 提交确认", p.table.Name, slice.Day))
		})
		if copyErr != nil {
			if errors.Is(copyErr, errStagingInvalid) {
				p.discardStaging(unit, cur)
				return errCopyNeedsRequery
			}
			return fmt.Errorf("copy %s day %s to destination: %w", p.table.Name, slice.Day, copyErr)
		}
		return p.commitStagedSlice(unit, cur)
	})
	if err != nil {
		if errors.Is(err, errCopyNeedsRequery) {
			if unit.recycles >= maxStagingRecycles {
				p.setErr(fmt.Errorf("staged artifact for %s day %s is still invalid after %d re-queries: %w", p.table.Name, slice.Day, maxStagingRecycles, err))
				p.finishFailure(unit, err)
				return
			}
			unit.recycles++
			p.handBackForRequery(unit)
			return
		}
		if p.pipeCtx.Err() == nil && !errors.Is(err, context.Canceled) {
			p.setErr(err)
		}
		p.finishFailure(unit, err)
		return
	}
	if gap != nil {
		p.finishGap(unit, *gap, true)
		return
	}
	p.finishUnit(unit)
}

func (p *stagedPipeline) requeryWorker() {
	for {
		select {
		case unit, ok := <-p.requeryCh:
			if !ok {
				return
			}
			p.processRequery(unit)
		case <-p.pipeCtx.Done():
			return
		}
	}
}

func (p *stagedPipeline) processRequery(unit *stagedUnit) {
	slice := &p.table.Slices[unit.sliceIndex]
	gap, err := p.svc.retryUnit(p.pipeCtx, p.manifest.ID, p.table.Name, slice.Day, "", "", unit.metrics, func() error {
		release, err := p.acquireQuery(p.pipeCtx, unit.metrics)
		if err != nil {
			return err
		}
		defer release()
		if err := p.stageFresh(p.pipeCtx, unit, false); err != nil {
			return err
		}
		return p.enqueueUnit(p.pipeCtx, unit)
	})
	if gap != nil {
		p.finishGap(unit, *gap, false)
		return
	}
	if err != nil {
		if p.pipeCtx.Err() == nil && !errors.Is(err, context.Canceled) {
			p.setErr(err)
		}
		p.finishFailure(unit, err)
	}
}

func (p *stagedPipeline) handBackForRequery(unit *stagedUnit) {
	if unit.metrics != nil {
		unit.metrics.Retries++
		unit.metrics.Error = ""
	}
	select {
	case p.requeryCh <- unit:
	case <-p.pipeCtx.Done():
	}
}

func (p *stagedPipeline) currentStaged(unit *stagedUnit) (stagedInfo, error) {
	p.svc.manifest.Lock()
	slice := &p.table.Slices[unit.sliceIndex]
	rel, bytes, rows, digest, stage := slice.StagingPath, slice.StagingBytes, slice.StagingRows, slice.Digest, slice.Stage
	p.svc.manifest.Unlock()
	if stage != model.StageStaged || rel == "" || digest == "" {
		if rel != "" {
			p.discardStaging(unit, stagedInfo{rel: rel, bytes: bytes})
		}
		return stagedInfo{}, errCopyNeedsRequery
	}
	abs, err := p.svc.resolveStagingRel(rel)
	if err != nil {
		p.discardStaging(unit, stagedInfo{rel: rel, bytes: bytes})
		return stagedInfo{}, errCopyNeedsRequery
	}
	if !p.svc.stagingArtifactOK(p.manifest.ID, p.table.Name, slice.Day, rel, bytes, digest) {
		p.discardStaging(unit, stagedInfo{rel: rel, abs: abs, bytes: bytes})
		return stagedInfo{}, errCopyNeedsRequery
	}
	return stagedInfo{rel: rel, abs: abs, bytes: bytes, rows: rows, digest: digest}, nil
}

func (p *stagedPipeline) discardStaging(unit *stagedUnit, info stagedInfo) {
	p.svc.manifest.Lock()
	slice := &p.table.Slices[unit.sliceIndex]
	slice.Status = model.TablePending
	slice.Stage = ""
	slice.StagingPath = ""
	slice.StagingBytes = 0
	slice.StagingRows = 0
	slice.ConfirmedBytes = 0
	slice.Digest = ""
	slice.Days = nil
	slice.Rows, slice.Bytes = 0, 0
	p.manifest.UpdatedAt = time.Now().UTC()
	p.svc.manifest.Unlock()
	if info.abs != "" {
		p.svc.cleanupStagingFile(info.abs)
	}
	if info.bytes > 0 {
		p.removeStagingBytes(info.bytes)
	}
}

func (p *stagedPipeline) commitStagedSlice(unit *stagedUnit, info stagedInfo) error {
	slice := &p.table.Slices[unit.sliceIndex]
	metrics := unit.metrics
	p.svc.manifest.Lock()
	rows, bytes, digest := slice.StagingRows, slice.StagingBytes, slice.Digest
	now := time.Now().UTC()
	slice.Rows, slice.Bytes, slice.Digest = rows, bytes, digest
	slice.Days = []model.DateFile{{Date: slice.Day, File: storage.DayFileRel(p.table.Name, slice.Day), Digest: digest, Rows: rows, Bytes: bytes}}
	slice.Status = model.TableCompleted
	slice.CompletedAt = now
	slice.Stage = model.StageCommitted
	slice.ConfirmedBytes = bytes
	slice.LastStageAt = now
	clearGap(p.manifest, p.table.Name, slice.Day)
	p.manifest.UpdatedAt = now
	metrics.Rows, metrics.Bytes = rows, bytes
	finalizeUnitMetrics(metrics, "completed", nil)
	slice.Metrics = metrics
	dur, saveErr := p.svc.persistManifest(p.store, *p.manifest)
	if saveErr != nil {
		slice.Status = model.TablePending
		slice.Days = nil
		slice.Stage = model.StageStaged
		slice.ConfirmedBytes = 0
		slice.Metrics = nil
		p.manifest.UpdatedAt = time.Now().UTC()
		p.svc.manifest.Unlock()
		return fmt.Errorf("persist completed slice %s day %s: %w", p.table.Name, slice.Day, saveErr)
	}
	metrics.ManifestMs += dur.Milliseconds()
	finalizeUnitMetrics(metrics, "completed", nil)
	slice.Metrics = metrics
	doneNow := *p.done
	*p.done++
	sliceIndex := slice.Index
	sliceCount := len(p.table.Slices)
	day := slice.Day
	p.svc.manifest.Unlock()
	p.svc.cleanupStagingFile(info.abs)
	if bytes > 0 {
		p.removeStagingBytes(bytes)
	}
	p.svc.logUnitMetrics(p.manifest.ID, p.table.Name, day, metrics)
	p.svc.emitUnitMetrics(p.manifest.ID, p.table.Name, metrics, doneNow, p.total, fmt.Sprintf("第 %d/%d 天（%s）已导出", sliceIndex+1, sliceCount, day))
	return nil
}

func (p *stagedPipeline) finishGap(unit *stagedUnit, gap model.ExportGap, copyStage bool) {
	slice := &p.table.Slices[unit.sliceIndex]
	metrics := unit.metrics
	p.svc.manifest.Lock()
	slice.Status = model.TableFailed
	finalizeUnitMetrics(metrics, "gap", nil)
	metrics.Error = gap.Reason
	slice.Metrics = metrics
	p.svc.recordGap(p.manifest, &gap)
	p.manifest.UpdatedAt = time.Now().UTC()
	dur, saveErr := p.svc.persistManifest(p.store, *p.manifest)
	if saveErr != nil {
		p.svc.manifest.Unlock()
		p.setErr(fmt.Errorf("persist gap %s: %w", slice.Day, saveErr))
	} else {
		metrics.ManifestMs += dur.Milliseconds()
		finalizeUnitMetrics(metrics, "gap", nil)
		metrics.Error = gap.Reason
		slice.Metrics = metrics
		p.svc.manifest.Unlock()
	}
	day := slice.Day
	p.svc.manifest.Lock()
	doneNow := *p.done
	p.svc.manifest.Unlock()
	p.svc.logUnitMetrics(p.manifest.ID, p.table.Name, day, metrics)
	msg := "缺口已记录"
	if !copyStage {
		msg = "导出失败"
	}
	_ = day
	p.svc.emitUnitMetrics(p.manifest.ID, p.table.Name, metrics, doneNow, p.total, msg)
	p.finishUnit(unit)
}

func (p *stagedPipeline) finishFailure(unit *stagedUnit, err error) {
	metrics := unit.metrics
	slice := &p.table.Slices[unit.sliceIndex]
	p.svc.manifest.Lock()
	if slice.Status != model.TableCompleted {
		slice.Status = model.TablePending
	}
	finalizeUnitMetrics(metrics, "failed", err)
	slice.Metrics = metrics
	doneNow := *p.done
	day := slice.Day
	p.svc.manifest.Unlock()
	p.svc.logUnitMetrics(p.manifest.ID, p.table.Name, day, metrics)
	_ = day
	p.svc.emitUnitMetrics(p.manifest.ID, p.table.Name, metrics, doneNow, p.total, "导出失败")
	p.finishUnit(unit)
}

func (p *stagedPipeline) finishUnit(unit *stagedUnit) {
	p.mu.Lock()
	p.pending--
	if unit.outstanding {
		unit.outstanding = false
		if p.outstanding > 0 {
			p.outstanding--
		}
	}
	p.closeNotifyLocked()
	if p.pending == 0 && !p.doneOnce {
		p.doneOnce = true
		close(p.doneCh)
	}
	p.mu.Unlock()
}

func (p *stagedPipeline) setErr(err error) {
	if err == nil {
		return
	}
	cancel := false
	p.errMu.Lock()
	if p.firstErr == nil {
		p.firstErr = err
		cancel = true
	}
	p.errMu.Unlock()
	if cancel {
		p.cancel()
	}
}

func (p *stagedPipeline) stopped() error {
	p.errMu.Lock()
	defer p.errMu.Unlock()
	return p.firstErr
}

func (p *stagedPipeline) closeNotifyLocked() {
	close(p.notify)
	p.notify = make(chan struct{})
}

func (p *stagedPipeline) wake() {
	p.mu.Lock()
	p.closeNotifyLocked()
	p.mu.Unlock()
}

// waitForDone blocks until every unit has finished (doneCh is closed by
// finishUnit when pending reaches zero) or the pipeline is cancelled. It must
// not sample pending and then wait on the broadcast channel: a unit finishing
// between those two steps would close doneCh and swap notify, leaving the
// waiter parked on a freshly created channel that is never closed.
func (p *stagedPipeline) waitForDone(ctx context.Context) {
	select {
	case <-p.doneCh:
	case <-p.pipeCtx.Done():
	case <-ctx.Done():
	}
}

func (p *stagedPipeline) pendingCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pending
}

func (p *stagedPipeline) setInitialState(stagingBytes int64, outstanding, pending int) {
	p.mu.Lock()
	p.stagingBytes = stagingBytes
	p.outstanding = outstanding
	p.pending = pending
	if pending <= 0 && !p.doneOnce {
		// Nothing to produce (for example every slice is already completed), so
		// waitForDone must not block on a channel that nobody will close.
		p.doneOnce = true
		close(p.doneCh)
	}
	p.mu.Unlock()
}

func (p *stagedPipeline) addStagingBytes(n int64) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	p.stagingBytes += n
	p.closeNotifyLocked()
	p.mu.Unlock()
}

func (p *stagedPipeline) removeStagingBytes(n int64) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	p.stagingBytes -= n
	if p.stagingBytes < 0 {
		p.stagingBytes = 0
	}
	p.closeNotifyLocked()
	p.mu.Unlock()
}

func (p *stagedPipeline) addOutstanding(n int) {
	p.mu.Lock()
	p.outstanding += n
	p.closeNotifyLocked()
	p.mu.Unlock()
}

func (p *stagedPipeline) addActive(n int) {
	p.mu.Lock()
	p.activeCopies += n
	p.closeNotifyLocked()
	p.mu.Unlock()
}
