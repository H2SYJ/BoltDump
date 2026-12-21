package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

// DefaultMinStagingFree is the minimum free space required on the local
// staging volume before a NAS-target backup starts. The check runs before any
// ClickHouse query so an out-of-space disk fails fast instead of midway.
const DefaultMinStagingFree uint64 = 64 << 20

// Stage labels emitted to progress, logs and the dashboard. The wording is
// deliberately user-facing: query writes local staging first, then the copy
// stage moves that file to the NAS destination, and commit confirms it.
const (
	StagePrepare      = "准备中"
	StageQueryToLocal = "查询到本地"
	StageCopyToNAS    = "复制到 NAS"
	StageWriteLocal   = "写入本地目标"
	StageCommit       = "提交确认"
)

// errStagingInvalid marks a local staging artifact that cannot be trusted
// (missing after a checkpoint, wrong size, or digest mismatch). It is treated
// as retryable so the next attempt discards the artifact and re-runs the day
// query instead of retrying the copy of broken data.
var errStagingInvalid = errors.New("local staging artifact invalid")

// copyFailure wraps destination-side copy/commit failures (network drop,
// destination write error, rename failure). Copy failures are retryable and
// never re-query ClickHouse while the staged artifact exists.
type copyFailure struct{ err error }

func (e *copyFailure) Error() string { return e.err.Error() }
func (e *copyFailure) Unwrap() error { return e.err }

// liveState is the local, non-destination progress snapshot written while a
// task runs. It is persisted on local disk so frequent progress/stage updates
// never turn into destination/NAS manifest writes. It carries no credentials.
type liveState struct {
	TaskID     string             `json:"taskId,omitempty"`
	BackupID   string             `json:"backupId"`
	UpdatedAt  time.Time          `json:"updatedAt"`
	Stage      string             `json:"stage,omitempty"`
	Table      string             `json:"table,omitempty"`
	Day        string             `json:"day,omitempty"`
	Message    string             `json:"message,omitempty"`
	StagingDir string             `json:"stagingDir,omitempty"`
	Unit       *model.UnitMetrics `json:"unit,omitempty"`
}

func newUnitMetrics(table, day, from, to string) *model.UnitMetrics {
	return &model.UnitMetrics{Table: table, Day: day, RangeFrom: from, RangeTo: to, StartedAt: time.Now(), Stage: StagePrepare}
}

// finalizeUnitMetrics computes the stage sum and wall-clock total. Stage
// timings are accumulated across retries and are kept separate from queue and
// retry waiting; TotalMs is the unit's wall-clock lifetime, so a slow copy
// being retried is visible both as retry wait and in the total.
func finalizeUnitMetrics(m *model.UnitMetrics, result string, err error) {
	if m == nil {
		return
	}
	now := time.Now()
	if m.CompletedAt.IsZero() {
		m.CompletedAt = now.UTC()
	}
	m.TotalMs = now.Sub(m.StartedAt).Milliseconds()
	if m.TotalMs < 0 {
		m.TotalMs = 0
	}
	m.Result = result
	if err != nil {
		m.Error = clickhouse.SafeReason(err.Error())
	} else if result == "completed" {
		m.Error = ""
	}
	m.StageSumMs = m.QueueWaitMs + m.RetryWaitMs + m.QueryMs + m.ReadMs + m.LocalWriteMs + m.FlushSyncMs + m.CopyMs + m.CommitMs + m.ManifestMs
	if m.TotalMs > 0 {
		m.BytesPerSec = float64(m.Bytes) * 1000 / float64(m.TotalMs)
		m.RowsPerSec = float64(m.Rows) * 1000 / float64(m.TotalMs)
	}
	m.Hint = SlowCopyHint(*m)
}

// SlowCopyHint flags a single unit sample where the copy stage clearly
// dominates query and local write time. It is advisory only: one sample must
// never be presented as proof of the root cause.
func SlowCopyHint(m model.UnitMetrics) string {
	if m.CopyMs < 200 {
		return ""
	}
	base := m.QueryMs
	if m.ReadMs > base {
		base = m.ReadMs
	}
	if m.LocalWriteMs > base {
		base = m.LocalWriteMs
	}
	if base < 1 {
		base = 1
	}
	if m.CopyMs < 3*base {
		return ""
	}
	return fmt.Sprintf("本单元复制阶段 %d ms，明显高于查询 %d ms / 读取传输 %d ms / 本地写入 %d ms（%d 行 / %s）；该提示仅基于本次样本，不能单独判定为慢速根因，请结合后续单元及网络/NAS 状态判断。",
		m.CopyMs, m.QueryMs, m.ReadMs, m.LocalWriteMs, m.Rows, humanBytes(m.Bytes))
}

func stagedNote(staged bool) string {
	if !staged {
		return ""
	}
	return "（目标为网络路径，经本地中转目录复制）"
}

func (s *Service) isStagedDest(destination string) bool {
	if s.ForceStaging {
		return true
	}
	if s.NetworkCheck != nil {
		return s.NetworkCheck(destination)
	}
	return storage.IsNetworkPath(destination)
}

func (s *Service) stagingRoot() string {
	if root := strings.TrimSpace(s.StagingDir); root != "" {
		return filepath.Clean(root)
	}
	return filepath.Join(os.TempDir(), "boltdump-staging")
}

func (s *Service) progressStagingDir() string {
	return s.stagingRoot()
}

func stagingRelPath(id, table, day string) string {
	base := storage.SafePart(id)
	tbl := storage.SafePart(table)
	if day == "" {
		return filepath.ToSlash(filepath.Join(base, tbl+".jsonl.part"))
	}
	return filepath.ToSlash(filepath.Join(base, tbl, storage.DayFileName(day)+".part"))
}

// resolveStagingRel resolves a manifest-recorded relative staging path under
// the configured staging root, rejecting traversal outside the root.
func (s *Service) resolveStagingRel(rel string) (string, error) {
	rel = strings.TrimSpace(rel)
	if rel == "" {
		return "", errors.New("empty staging path")
	}
	root := s.stagingRoot()
	abs := filepath.Join(root, filepath.FromSlash(rel))
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	fullAbs, err := filepath.Abs(abs)
	if err != nil {
		return "", err
	}
	if fullAbs != rootAbs && !strings.HasPrefix(fullAbs, rootAbs+string(os.PathSeparator)) {
		return "", fmt.Errorf("staging path escapes staging dir: %s", rel)
	}
	return fullAbs, nil
}

func (s *Service) freeSpace(path string) (uint64, error) {
	if s.FreeSpace != nil {
		return s.FreeSpace(path)
	}
	return storage.FreeSpace(path)
}

func (s *Service) minStagingFree() uint64 {
	if s.MinStagingFree > 0 {
		return s.MinStagingFree
	}
	return DefaultMinStagingFree
}

// preflightStaging validates the staging directory, creates it and ensures
// enough free space exists before any ClickHouse query is issued.
func (s *Service) preflightStaging() (string, error) {
	root := s.stagingRoot()
	if storage.IsNetworkPath(root) {
		return root, fmt.Errorf("本地中转目录必须是本机磁盘目录，不能使用网络共享路径：%s", root)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return root, fmt.Errorf("无法创建本地中转目录 %s：%w", root, err)
	}
	free, err := s.freeSpace(root)
	if err != nil {
		return root, fmt.Errorf("无法检查本地中转目录可用空间 %s：%w", root, err)
	}
	min := s.minStagingFree()
	if free < min {
		return root, fmt.Errorf("本地中转目录可用空间不足：%s 当前可用 %s，至少需要 %s（目录 %s）", root, humanBytes(int64(free)), humanBytes(int64(min)), root)
	}
	return root, nil
}

func (s *Service) stagingArtifactOK(rel string, wantBytes int64, wantDigest string) bool {
	if rel == "" || wantDigest == "" || wantBytes < 0 {
		return false
	}
	abs, err := s.resolveStagingRel(rel)
	if err != nil {
		return false
	}
	info, err := os.Stat(abs)
	if err != nil || info.IsDir() || info.Size() != wantBytes {
		return false
	}
	return true
}

// cleanupStagingFile removes a completed staging file and prunes now-empty
// staging subdirectories, leaving unrelated or in-flight files untouched.
func (s *Service) cleanupStagingFile(abs string) {
	if abs == "" {
		return
	}
	if err := os.Remove(abs); err != nil && !os.IsNotExist(err) {
		s.taskLog().Warnf(module, "清理本地中转文件失败 %s：%s", abs, clickhouse.SafeReason(err.Error()))
		return
	}
	root := s.stagingRoot()
	dir := filepath.Dir(abs)
	for {
		if dir == root || dir == "." || dir == string(os.PathSeparator) {
			break
		}
		if err := os.Remove(dir); err != nil {
			break
		}
		dir = filepath.Dir(dir)
	}
}

func (s *Service) cleanupStagingBackupDir(id string) {
	root := s.stagingRoot()
	dir := filepath.Join(root, storage.SafePart(id))
	for i := 0; i < 3; i++ {
		if err := os.Remove(dir); err != nil {
			break
		}
		dir = filepath.Dir(dir)
		if dir == root {
			break
		}
	}
}

func (s *Service) openExportFile(path string, flag int, perm os.FileMode) (ExportFile, error) {
	if s.OpenFile != nil {
		return s.OpenFile(path, flag, perm)
	}
	return os.OpenFile(path, flag, perm)
}

func (s *Service) persistManifest(store *storage.Store, m model.BackupManifest) (time.Duration, error) {
	start := time.Now()
	if s.ManifestHook != nil {
		if err := s.ManifestHook(m); err != nil {
			return time.Since(start), err
		}
	}
	err := store.SaveManifest(m)
	dur := time.Since(start)
	if err == nil {
		s.manifestMu.Lock()
		s.manifestWrites++
		s.manifestMu.Unlock()
	}
	return dur, err
}

// ManifestWrites returns the number of successful destination manifest writes
// performed by this service instance, used by tests and benchmarks to assert
// metadata-operation reduction and that live progress never writes manifests.
func (s *Service) ManifestWrites() int {
	s.manifestMu.Lock()
	defer s.manifestMu.Unlock()
	return s.manifestWrites
}

func (s *Service) writeLiveState(state liveState) {
	if s.LocalStateDir == "" {
		return
	}
	s.liveStateMu.Lock()
	defer s.liveStateMu.Unlock()
	state.TaskID = s.TaskID
	state.UpdatedAt = time.Now().UTC()
	if state.StagingDir == "" {
		state.StagingDir = s.stagingRoot()
	}
	if err := os.MkdirAll(s.LocalStateDir, 0o755); err != nil {
		s.taskLog().Debugf(module, "写入本地任务进度失败：%s", clickhouse.SafeReason(err.Error()))
		return
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return
	}
	path := filepath.Join(s.LocalStateDir, storage.SafePart(state.BackupID)+".json")
	tmpFile, err := os.CreateTemp(s.LocalStateDir, ".boltdump-live-*.tmp")
	if err != nil {
		s.taskLog().Debugf(module, "写入本地任务进度失败：%s", clickhouse.SafeReason(err.Error()))
		return
	}
	tmp := tmpFile.Name()
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmp)
		s.taskLog().Debugf(module, "写入本地任务进度失败：%s", clickhouse.SafeReason(err.Error()))
		return
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmp)
		s.taskLog().Debugf(module, "写入本地任务进度失败：%s", clickhouse.SafeReason(err.Error()))
		return
	}
	if err := storage.CommitTempFile(tmp, path); err != nil {
		_ = os.Remove(tmp)
		s.taskLog().Debugf(module, "写入本地任务进度失败：%s", clickhouse.SafeReason(err.Error()))
	}
}

func (s *Service) emitStage(id, table, day, stage string, metrics *model.UnitMetrics, message string) {
	if metrics != nil {
		metrics.Stage = stage
	}
	s.emit(Progress{ID: id, Table: table, Stage: stage, StagingDir: s.progressStagingDir(), Message: message})
	var unitCopy *model.UnitMetrics
	if metrics != nil {
		snapshot := *metrics
		unitCopy = &snapshot
	}
	s.writeLiveState(liveState{BackupID: id, Stage: stage, Table: table, Day: day, Message: message, StagingDir: s.stagingRoot(), Unit: unitCopy})
}

type streamFunc func(dst io.Writer) (int64, int64, error)

type writeResult struct {
	rows   int64
	bytes  int64
	digest string
}

func recordExportTimings(metrics *model.UnitMetrics, start time.Time, exportElapsed time.Duration, sink *bufferSink) {
	if metrics == nil || sink == nil {
		return
	}
	blocked := sink.BlockDuration()
	first := sink.FirstWrite()
	queryElapsed := exportElapsed
	if !first.IsZero() {
		queryElapsed = first.Sub(start)
	}
	if queryElapsed < 0 {
		queryElapsed = 0
	}
	readElapsed := exportElapsed - blocked - queryElapsed
	if readElapsed < 0 {
		readElapsed = 0
	}
	metrics.QueryMs += queryElapsed.Milliseconds()
	metrics.ReadMs += readElapsed.Milliseconds()
	metrics.LocalWriteMs += blocked.Milliseconds()
}

// writeUnitFile streams one export unit into a local .part file through the
// buffer sink: Write does hashing and buffered writes, Flush reports short
// writes, Sync persists, and any error removes the partial file. Query time
// covers waiting for the first row, Read time covers streaming/transferring
// the rest and excludes time blocked in file writes (local write time); the
// final flush/sync is reported separately.
func (s *Service) writeUnitFile(ctx context.Context, partPath string, metrics *model.UnitMetrics, stream streamFunc) (writeResult, error) {
	if err := os.MkdirAll(filepath.Dir(partPath), 0o755); err != nil {
		return writeResult{}, fmt.Errorf("create output directory: %w", err)
	}
	if err := os.Remove(partPath); err != nil && !os.IsNotExist(err) {
		return writeResult{}, err
	}
	f, err := s.openExportFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return writeResult{}, fmt.Errorf("open partial file: %w", err)
	}
	h := sha256.New()
	sink := newBufferSink(ctx, f, h, ResolveBufferSize(s.BufferSize))
	start := time.Now()
	rows, bytes, exportErr := stream(sink)
	recordExportTimings(metrics, start, time.Since(start), sink)
	flushStart := time.Now()
	var flushErr error
	if exportErr == nil {
		if err := sink.Flush(); err != nil {
			flushErr = fmt.Errorf("flush partial file: %w", err)
		} else if err := f.Sync(); err != nil {
			flushErr = fmt.Errorf("sync partial file: %w", err)
		}
	}
	closeErr := f.Close()
	if flushErr == nil && closeErr != nil {
		flushErr = fmt.Errorf("close partial file: %w", closeErr)
	}
	if metrics != nil && exportErr == nil && flushErr == nil {
		metrics.FlushSyncMs += time.Since(flushStart).Milliseconds()
	}
	if exportErr != nil {
		_ = os.Remove(partPath)
		return writeResult{}, exportErr
	}
	if flushErr != nil {
		_ = os.Remove(partPath)
		return writeResult{}, flushErr
	}
	return writeResult{rows: rows, bytes: bytes, digest: hex.EncodeToString(h.Sum(nil))}, nil
}

// commitLocalUnit atomically renames a verified .part file to its final local
// path and verifies the committed size.
func (s *Service) commitLocalUnit(partPath, finalPath string, wantBytes int64, metrics *model.UnitMetrics) error {
	start := time.Now()
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		_ = os.Remove(partPath)
		return err
	}
	if err := storage.CommitTempFile(partPath, finalPath); err != nil {
		_ = os.Remove(partPath)
		return fmt.Errorf("commit file: %w", err)
	}
	info, err := os.Stat(finalPath)
	if err != nil {
		return fmt.Errorf("stat committed file: %w", err)
	}
	if info.Size() != wantBytes {
		return fmt.Errorf("committed file size mismatch: got %d want %d", info.Size(), wantBytes)
	}
	if metrics != nil {
		metrics.CommitMs += time.Since(start).Milliseconds()
	}
	return nil
}

// copyBody copies the staging file to the destination .part file using the
// same buffer sink (buffered write, short-write error, Sync), verifying byte
// count and SHA-256 before the caller atomically commits the destination file.
func (s *Service) copyBody(ctx context.Context, srcPath, partPath string, wantBytes int64, wantDigest string) error {
	if err := os.MkdirAll(filepath.Dir(partPath), 0o755); err != nil {
		return &copyFailure{err: fmt.Errorf("create destination directory: %w", err)}
	}
	src, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("%w: open staging file: %v", errStagingInvalid, err)
	}
	defer src.Close()
	if info, statErr := os.Stat(srcPath); statErr == nil {
		if info.IsDir() || info.Size() != wantBytes {
			return fmt.Errorf("%w: staging file size %d, want %d", errStagingInvalid, info.Size(), wantBytes)
		}
	}
	dst, err := s.openExportFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return &copyFailure{err: fmt.Errorf("open destination partial file: %w", err)}
	}
	closed := false
	closeDst := func() error {
		if closed {
			return nil
		}
		closed = true
		return dst.Close()
	}
	fail := func(err error) error {
		_ = closeDst()
		_ = os.Remove(partPath)
		return err
	}
	h := sha256.New()
	sink := newBufferSink(ctx, dst, h, ResolveBufferSize(s.BufferSize))
	buf := make([]byte, 64<<10)
	var copied int64
	for {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		n, readErr := src.Read(buf)
		if n > 0 {
			written, writeErr := sink.Write(buf[:n])
			copied += int64(written)
			if writeErr != nil {
				return fail(&copyFailure{err: fmt.Errorf("write destination: %w", writeErr)})
			}
			if written != n {
				return fail(&copyFailure{err: fmt.Errorf("write destination: %w", io.ErrShortWrite)})
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return fail(fmt.Errorf("%w: read staging file: %v", errStagingInvalid, readErr))
		}
	}
	if err := sink.Flush(); err != nil {
		return fail(&copyFailure{err: fmt.Errorf("flush destination: %w", err)})
	}
	if err := dst.Sync(); err != nil {
		return fail(&copyFailure{err: fmt.Errorf("sync destination: %w", err)})
	}
	if err := closeDst(); err != nil {
		return fail(&copyFailure{err: fmt.Errorf("close destination: %w", err)})
	}
	if copied != wantBytes {
		_ = os.Remove(partPath)
		return fmt.Errorf("%w: copied %d bytes, want %d", errStagingInvalid, copied, wantBytes)
	}
	gotDigest := hex.EncodeToString(h.Sum(nil))
	if wantDigest != "" && gotDigest != wantDigest {
		_ = os.Remove(partPath)
		return fmt.Errorf("%w: digest mismatch (got %s want %s)", errStagingInvalid, gotDigest, wantDigest)
	}
	return nil
}

// copyStagingToTarget copies staging -> destination .part, verifies size and
// digest, then atomically commits the destination file and verifies its final
// size. CopyMs covers transfer/verify, CommitMs covers rename/final stat.
func (s *Service) copyStagingToTarget(ctx context.Context, srcPath, partPath, finalPath string, wantBytes int64, wantDigest string, metrics *model.UnitMetrics, onCommit func()) error {
	copyStart := time.Now()
	err := s.copyBody(ctx, srcPath, partPath, wantBytes, wantDigest)
	if metrics != nil {
		metrics.CopyMs += time.Since(copyStart).Milliseconds()
	}
	if err != nil {
		_ = os.Remove(partPath)
		return err
	}
	if onCommit != nil {
		onCommit()
	}
	commitStart := time.Now()
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		_ = os.Remove(partPath)
		return &copyFailure{err: fmt.Errorf("create destination directory: %w", err)}
	}
	if err := storage.CommitTempFile(partPath, finalPath); err != nil {
		_ = os.Remove(partPath)
		return &copyFailure{err: fmt.Errorf("commit destination file: %w", err)}
	}
	info, statErr := os.Stat(finalPath)
	if statErr != nil {
		return &copyFailure{err: fmt.Errorf("stat committed destination file: %w", statErr)}
	}
	if info.Size() != wantBytes {
		return &copyFailure{err: fmt.Errorf("committed destination size mismatch: got %d want %d", info.Size(), wantBytes)}
	}
	if metrics != nil {
		metrics.CommitMs += time.Since(commitStart).Milliseconds()
	}
	return nil
}

// unitLogLine records the structured per-unit breakdown into the task log so
// stage timings can be analyzed after the run, including buffer/staging use.
func (s *Service) logUnitMetrics(id, table, day string, m *model.UnitMetrics) {
	if m == nil {
		return
	}
	unitLog := s.taskLog().Unit(table, day)
	label := table
	if day != "" {
		label += " " + day
	}
	reason := clickhouse.SafeReason(m.Error)
	if reason != "" {
		reason = " · 失败原因 " + reason
	}
	unitLog.Infof(module, "任务 %s · %s · 单元耗时：总 %d ms（阶段累计 %d ms，并发单元阶段可重叠）· 查询 %d ms / 读取传输 %d ms / 本地写入 %d ms / 刷新同步 %d ms / NAS复制 %d ms / NAS提交 %d ms / 清单 %d ms / 排队 %d ms / 重试等待 %d ms（重试 %d 次）· %d 行 / %s · 吞吐 %s/s · staging=%v · 结果 %s%s",
		id, label, m.TotalMs, m.StageSumMs, m.QueryMs, m.ReadMs, m.LocalWriteMs, m.FlushSyncMs, m.CopyMs, m.CommitMs, m.ManifestMs, m.QueueWaitMs, m.RetryWaitMs, m.Retries, m.Rows, humanBytes(m.Bytes), humanBytes(int64(m.BytesPerSec)), m.StagingUsed, m.Result, reason)
	if m.Hint != "" {
		unitLog.Warnf(module, "任务 %s · %s · %s", id, label, m.Hint)
	}
}

// emitUnitMetrics reports one finished unit to the UI callback and local
// state without writing the destination manifest. Callers hold the manifest
// lock when consistency with manifest mutation is required.
func (s *Service) emitUnitMetrics(id, table string, m *model.UnitMetrics, done, total int, message string) {
	if m == nil {
		return
	}
	snapshot := *m
	s.emit(Progress{ID: id, Table: table, Done: done, Total: total, Message: message, Unit: &snapshot, Stage: m.Stage, StagingDir: s.progressStagingDir()})
	s.writeLiveState(liveState{BackupID: id, Stage: m.Stage, Table: table, Day: m.Day, Message: message, StagingDir: s.stagingRoot(), Unit: &snapshot})
}
