package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/payload"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

const (
	emptyFileSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	verifyChunkSize = 64 * 1024
)

// VerifyIO abstracts filesystem stat/open for verification so tests can inject
// read counters, tamper scenarios, and latency without altering production code.
type VerifyIO interface {
	Stat(path string) (os.FileInfo, error)
	Open(path string) (io.ReadCloser, error)
}

type osVerifyIO struct{}

func (osVerifyIO) Stat(path string) (os.FileInfo, error)   { return os.Stat(path) }
func (osVerifyIO) Open(path string) (io.ReadCloser, error) { return os.Open(path) }

type VerifyStats struct {
	Mode          model.VerifyMode `json:"mode"`
	Concurrency   int              `json:"concurrency"`
	TotalFiles    int              `json:"totalFiles"`
	VerifiedFiles int              `json:"verifiedFiles"`
	TotalBytes    int64            `json:"totalBytes"`
	ReadBytes     int64            `json:"readBytes"`
	SkippedBytes  int64            `json:"skippedBytes"`
	Duration      time.Duration    `json:"duration"`
}

type VerifySlot struct {
	Slot       int    `json:"slot"`
	Label      string `json:"label"`
	Percent    int    `json:"percent"`
	BytesRead  int64  `json:"bytesRead"`
	TotalBytes int64  `json:"totalBytes"`
}

type VerifySnapshot struct {
	Active               bool             `json:"active"`
	Mode                 model.VerifyMode `json:"mode"`
	Concurrency          int              `json:"concurrency"`
	TotalFiles           int              `json:"totalFiles"`
	VerifiedFiles        int              `json:"verifiedFiles"`
	TotalBytes           int64            `json:"totalBytes"`
	ReadBytes            int64            `json:"readBytes"`
	SkippedBytes         int64            `json:"skippedBytes"`
	Percent              int              `json:"percent"`
	FileRate             float64          `json:"fileRate"`
	ReadSpeedBytesPerSec float64          `json:"readSpeedBytesPerSec"`
	SampleReady          bool             `json:"sampleReady"`
	ETAText              string           `json:"etaText"`
	ETASeconds           float64          `json:"etaSeconds"`
	Slots                []VerifySlot     `json:"slots,omitempty"`
	VerifiedTables       []string         `json:"verifiedTables,omitempty"`
	CurrentTable         string           `json:"currentTable,omitempty"`
	PendingTables        []string         `json:"pendingTables,omitempty"`
	StorageLabel         string           `json:"storageLabel,omitempty"`
	Logs                 []string         `json:"logs,omitempty"`
	CompletedSummary     string           `json:"completedSummary,omitempty"`
}

type VerifyErrorCode string

const (
	ErrVerifyFileMissing      VerifyErrorCode = "ERR_VERIFY_FILE_MISSING"
	ErrVerifySizeMismatch     VerifyErrorCode = "ERR_VERIFY_SIZE_MISMATCH"
	ErrVerifyChecksumMismatch VerifyErrorCode = "ERR_VERIFY_CHECKSUM_MISMATCH"
	ErrVerifyAccessFailed     VerifyErrorCode = "ERR_VERIFY_ACCESS_FAILED"
	ErrVerifyUnverifiable     VerifyErrorCode = "ERR_VERIFY_UNVERIFIABLE"
	ErrVerifyInvalidPath      VerifyErrorCode = "ERR_VERIFY_INVALID_PATH"
)

type VerifyError struct {
	Code           VerifyErrorCode  `json:"code"`
	Mode           model.VerifyMode `json:"mode"`
	Concurrency    int              `json:"concurrency"`
	Table          string           `json:"table"`
	Date           string           `json:"date,omitempty"`
	File           string           `json:"file"`
	TableCompleted bool             `json:"tableCompleted"`
	SplitTable     bool             `json:"splitTable"`
	ExpectedBytes  int64            `json:"expectedBytes,omitempty"`
	ActualBytes    int64            `json:"actualBytes,omitempty"`
	ExpectedDigest string           `json:"expectedDigest,omitempty"`
	ActualDigest   string           `json:"actualDigest,omitempty"`
	Reason         string           `json:"reason"`
	Detail         string           `json:"detail"`
	Actions        []string         `json:"actions"`
	VerifiedTables []string         `json:"verifiedTables,omitempty"`
	PendingTables  []string         `json:"pendingTables,omitempty"`
	ProgressPct    int              `json:"progressPct"`
	BackupID       string           `json:"backupId"`
	StorageLabel   string           `json:"storageLabel"`
	Logs           []string         `json:"logs,omitempty"`
}

func (e *VerifyError) Error() string {
	loc := e.File
	if e.Date != "" {
		loc = fmt.Sprintf("日期 %s（%s）", e.Date, e.File)
	}
	prefix := "已完成表"
	if !e.TableCompleted {
		prefix = "表"
	}
	return fmt.Sprintf("%s %s 的 %s 核验失败：%s", prefix, e.Table, loc, e.Reason)
}

type verifyItem struct {
	tableIdx       int
	sliceIdx       int
	dateFileIdx    int
	tableName      string
	date           string
	relPath        string
	expectedRows   int64
	expectedBytes  int64
	expectedDigest string
	tableCompleted bool
	splitTable     bool
}

type verifyOutcomeKind int

const (
	verifyOK verifyOutcomeKind = iota
	verifyMissing
	verifySizeMismatch
	verifyChecksumMismatch
	verifyAccessFailed
	verifyUnverifiable
	verifyInvalidPath
	verifyCanceled
)

type verifyOutcome struct {
	item         verifyItem
	kind         verifyOutcomeKind
	actualBytes  int64
	actualDigest string
	bytesRead    int64
	err          error
}

type verifyPhaseResult struct {
	stats          VerifyStats
	failedSlices   map[[2]int]bool
	completedNotes []string
}

func (s *Service) effectiveVerifyConfig() (model.VerifyConfig, error) {
	cfg := s.Verify
	if cfg.Concurrency == 0 {
		cfg.Concurrency = model.DefaultVerifyConcurrent
	}
	if err := cfg.Valid(); err != nil {
		return model.VerifyConfig{}, err
	}
	return cfg, nil
}

func (s *Service) verifyIO() VerifyIO {
	if s.VerifyIO != nil {
		return s.VerifyIO
	}
	return osVerifyIO{}
}

func (s *Service) setLastVerify(stats *VerifyStats) {
	s.verifyMu.Lock()
	s.lastVerify = stats
	s.verifyMu.Unlock()
}

func (s *Service) LastVerifyStats() *VerifyStats {
	s.verifyMu.Lock()
	defer s.verifyMu.Unlock()
	if s.lastVerify == nil {
		return nil
	}
	cp := *s.lastVerify
	return &cp
}

func hasReliableSize(rows, bytes int64, digest string) bool {
	if bytes < 0 {
		return false
	}
	if bytes > 0 {
		return true
	}
	// bytes == 0: valid empty file only when rows == 0 and digest matches empty file
	// (or when digest is empty? No: if digest is empty too, neither size nor digest is reliable).
	return rows == 0 && digest == emptyFileSHA256
}

func verifyOneFile(
	ctx context.Context,
	store *storage.Store,
	backupID string,
	export model.ExportConfig,
	item verifyItem,
	mode model.VerifyMode,
	vio VerifyIO,
	onRead func(int64),
) verifyOutcome {
	out := verifyOutcome{item: item}
	fullPath, err := store.SafeDataPath(backupID, item.relPath)
	if err != nil {
		out.kind = verifyInvalidPath
		out.err = err
		return out
	}

	info, err := vio.Stat(fullPath)
	if err != nil {
		if ctx.Err() != nil {
			out.kind = verifyCanceled
			out.err = ctx.Err()
			return out
		}
		if errors.Is(err, os.ErrNotExist) {
			out.kind = verifyMissing
			out.err = err
			return out
		}
		out.kind = verifyAccessFailed
		out.err = err
		return out
	}
	if info.IsDir() {
		out.kind = verifySizeMismatch
		out.actualBytes = 0
		out.err = errors.New("目标路径是目录而非数据文件")
		return out
	}

	out.actualBytes = info.Size()
	reliableSize := hasReliableSize(item.expectedRows, item.expectedBytes, item.expectedDigest)
	if reliableSize && out.actualBytes != item.expectedBytes {
		out.kind = verifySizeMismatch
		out.err = fmt.Errorf("文件字节数不符：清单 %d B，实际 %d B", item.expectedBytes, out.actualBytes)
		return out
	}

	needContentCheck := mode == model.VerifyFull || !reliableSize || export.NeedsStreamCheck()
	if !needContentCheck {
		out.kind = verifyOK
		return out
	}

	if item.expectedDigest == "" {
		out.kind = verifyUnverifiable
		if !reliableSize {
			out.err = errors.New("清单缺少可靠的字节数与 SHA-256 摘要，无法核验")
		} else {
			out.err = errors.New("清单缺少 SHA-256 摘要，无法执行完整核验")
		}
		return out
	}

	f, err := vio.Open(fullPath)
	if err != nil {
		if ctx.Err() != nil {
			out.kind = verifyCanceled
			out.err = ctx.Err()
			return out
		}
		if errors.Is(err, os.ErrNotExist) {
			out.kind = verifyMissing
			out.err = err
			return out
		}
		out.kind = verifyAccessFailed
		out.err = err
		return out
	}
	defer f.Close()

	if export.NeedsStreamCheck() {
		unit := payload.File{ExportConfig: export, Rows: item.expectedRows, Bytes: item.expectedBytes, Digest: item.expectedDigest}
		err := unit.Verify(ctx, f, func(n int64) {
			out.bytesRead += n
			if onRead != nil {
				onRead(n)
			}
		})
		switch {
		case ctx.Err() != nil:
			out.kind, out.err = verifyCanceled, ctx.Err()
		case err != nil:
			out.kind, out.err = verifyChecksumMismatch, err
			var access *os.PathError
			if errors.As(err, &access) {
				out.kind = verifyAccessFailed
			}
		default:
			out.kind = verifyOK
		}
		return out
	}

	h := sha256.New()
	buf := make([]byte, verifyChunkSize)
	for {
		if err := ctx.Err(); err != nil {
			out.kind = verifyCanceled
			out.err = err
			return out
		}
		n, readErr := f.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
			out.bytesRead += int64(n)
			if onRead != nil {
				onRead(int64(n))
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			if ctx.Err() != nil {
				out.kind = verifyCanceled
				out.err = ctx.Err()
				return out
			}
			out.kind = verifyAccessFailed
			out.err = readErr
			return out
		}
	}

	actualDigest := hex.EncodeToString(h.Sum(nil))
	out.actualDigest = actualDigest
	if actualDigest != item.expectedDigest {
		out.kind = verifyChecksumMismatch
		out.err = fmt.Errorf("SHA-256 不匹配（清单 %s ≠ 实算 %s）", shortDigest(item.expectedDigest), shortDigest(actualDigest))
		return out
	}
	out.kind = verifyOK
	return out
}

func shortDigest(d string) string {
	if len(d) > 12 {
		return d[:12] + "..."
	}
	return d
}

func (s *Service) verifyResumeFiles(
	ctx context.Context,
	store *storage.Store,
	manifest *model.BackupManifest,
	split bool,
	verifyCfg model.VerifyConfig,
) (*verifyPhaseResult, error) {
	items := make([]verifyItem, 0)
	var pendingTables []string

	// Phase A: collect completed table files first.
	for index := range manifest.Tables {
		table := &manifest.Tables[index]
		if table.Status != model.TableCompleted {
			pendingTables = append(pendingTables, table.Name)
			continue
		}
		if table.Layout == model.DayLayout {
			if len(table.DateFiles) == 0 && len(table.Slices) > 0 {
				return nil, &VerifyError{
					Code:           ErrVerifyFileMissing,
					Mode:           verifyCfg.Mode(),
					Concurrency:    verifyCfg.Concurrency,
					Table:          table.Name,
					File:           filepath.ToSlash(filepath.Join("tables", storage.SafePart(table.Name))),
					TableCompleted: true,
					SplitTable:     true,
					Reason:         "已完成按天拆分表缺少日期文件清单记录",
					Detail:         "未进入后续导出，未覆盖或删除任何已完成文件及清单记录。",
					Actions: []string{
						"检查备份目录中该表的按天数据文件与 manifest.json 是否完整；",
						"如确认历史文件已损坏，请新建一次完整备份以保证数据可恢复性。",
					},
					PendingTables: pendingTables,
					BackupID:      manifest.ID,
					StorageLabel:  manifest.Destination,
				}
			}
			for dfIdx, df := range table.DateFiles {
				items = append(items, verifyItem{
					tableIdx:       index,
					sliceIdx:       -1,
					dateFileIdx:    dfIdx,
					tableName:      table.Name,
					date:           df.Date,
					relPath:        df.File,
					expectedRows:   df.Rows,
					expectedBytes:  df.Bytes,
					expectedDigest: df.Digest,
					tableCompleted: true,
					splitTable:     true,
				})
			}
			continue
		}
		rel := table.DataFile
		if rel == "" {
			rel = storage.DataFileRel(table.Name, "", manifest.ExportConfig)
		}
		items = append(items, verifyItem{
			tableIdx:       index,
			sliceIdx:       -1,
			dateFileIdx:    -1,
			tableName:      table.Name,
			relPath:        rel,
			expectedRows:   table.Rows,
			expectedBytes:  table.Bytes,
			expectedDigest: table.Digest,
			tableCompleted: true,
			splitTable:     false,
		})
	}

	// Phase B: for already-planned incomplete split tables, collect their
	// completed slices for verification. Legacy layouts are rejected up front.
	if split {
		for index := range manifest.Tables {
			table := &manifest.Tables[index]
			if table.Status == model.TableCompleted || len(table.Slices) == 0 {
				continue
			}
			if err := validateDaySlicesLayout(table); err != nil {
				return nil, err
			}
			for i := range table.Slices {
				slice := &table.Slices[i]
				if slice.Status != model.TableCompleted {
					continue
				}
				if len(slice.Days) == 0 {
					// Completed slice without day files cannot be verified; mark pending later.
					continue
				}
				for dfIdx, df := range slice.Days {
					items = append(items, verifyItem{
						tableIdx:       index,
						sliceIdx:       i,
						dateFileIdx:    dfIdx,
						tableName:      table.Name,
						date:           df.Date,
						relPath:        df.File,
						expectedRows:   df.Rows,
						expectedBytes:  df.Bytes,
						expectedDigest: df.Digest,
						tableCompleted: false,
						splitTable:     true,
					})
				}
			}
		}
	}

	mode := verifyCfg.Mode()
	readPayload := mode == model.VerifyFull || manifest.NeedsStreamCheck()
	modeText := "快速核验"
	if manifest.NeedsStreamCheck() {
		modeText = "快速核验（含备份流与 SHA-256）"
	}
	if mode == model.VerifyFull {
		modeText = "完整核验 (SHA-256)"
	}

	var totalBytes int64
	for _, it := range items {
		if it.expectedBytes > 0 {
			totalBytes += it.expectedBytes
		}
	}

	res := &verifyPhaseResult{
		stats: VerifyStats{
			Mode:        mode,
			Concurrency: verifyCfg.Concurrency,
			TotalFiles:  len(items),
			TotalBytes:  totalBytes,
		},
		failedSlices: make(map[[2]int]bool),
	}

	if ctx.Err() != nil {
		return nil, contextStopErr(ctx)
	}
	if len(items) == 0 {
		s.taskLog().Infof(module, "续接核验完成（任务 %s）：模式=%s，并发=%d，无待核验已完成文件，直接进入后续阶段", manifest.ID, modeText, verifyCfg.Concurrency)
		s.setLastVerify(&res.stats)
		return res, nil
	}

	s.taskLog().Infof(module, "开始续接核验（任务 %s）：模式=%s，并发=%d，待核验=%d 个文件（%s）",
		manifest.ID, modeText, verifyCfg.Concurrency, len(items), humanBytes(totalBytes))

	start := time.Now()
	poolCtx, cancelPool := context.WithCancel(ctx)
	defer cancelPool()

	numWorkers := verifyCfg.Concurrency
	if numWorkers > len(items) {
		numWorkers = len(items)
	}

	slots := make([]VerifySlot, numWorkers)
	var stateMu sync.Mutex
	var readBytesTotal atomic.Int64
	var skippedBytesTotal int64
	var verifiedFiles int
	var maxPercent int
	var logs []string
	verifiedTableSet := make(map[string]bool)
	verifiedTablesList := make([]string, 0)
	currentTable := items[0].tableName
	lastEmit := time.Time{}

	appendLog := func(line string) {
		logs = append(logs, fmt.Sprintf("[%s] %s", time.Now().Format("15:04:05"), line))
		if len(logs) > 20 {
			logs = logs[len(logs)-20:]
		}
	}
	appendLog(fmt.Sprintf("[VERIFY] 启动%s · 并发 %d，共 %d 个文件（%s）", modeText, verifyCfg.Concurrency, len(items), humanBytes(totalBytes)))

	buildSnapshotLocked := func(active bool, completedSummary string) *VerifySnapshot {
		elapsed := time.Since(start)
		rb := readBytesTotal.Load()
		sb := skippedBytesTotal
		vf := verifiedFiles

		pct := 0
		if active {
			if readPayload && totalBytes > 0 {
				pct = int((rb + sb) * 100 / totalBytes)
			} else if len(items) > 0 {
				pct = vf * 100 / len(items)
			}
			if pct > 100 {
				pct = 100
			}
			if pct < maxPercent {
				pct = maxPercent
			} else {
				maxPercent = pct
			}
		} else {
			pct = 100
		}

		sampleReady := false
		var fileRate, readSpeed, etaSec float64
		etaText := "估算中"
		if readPayload {
			sampleReady = elapsed >= 500*time.Millisecond && rb > 0 && (rb >= 256*1024 || vf >= 2 || (totalBytes > 0 && rb*10 >= totalBytes))
			if sampleReady {
				secs := elapsed.Seconds()
				if secs > 0 {
					readSpeed = float64(rb) / secs
					fileRate = float64(vf) / secs
					rem := float64(totalBytes - rb - sb)
					if rem <= 0 || vf >= len(items) {
						etaSec = 0
						etaText = "即将完成"
					} else if readSpeed > 0 {
						etaSec = rem / readSpeed
						etaText = formatETASeconds(etaSec)
					}
				}
			}
		} else {
			sampleReady = elapsed >= 500*time.Millisecond && (vf >= 2 || (len(items) > 0 && vf*5 >= len(items) && vf > 0))
			if sampleReady {
				secs := elapsed.Seconds()
				if secs > 0 {
					fileRate = float64(vf) / secs
					if vf >= len(items) {
						etaSec = 0
						etaText = "即将完成"
					} else if fileRate > 0 {
						etaSec = float64(len(items)-vf) / fileRate
						etaText = formatETASeconds(etaSec)
					}
				}
			}
		}

		activeSlots := make([]VerifySlot, 0, len(slots))
		for _, sl := range slots {
			if sl.Label != "" {
				activeSlots = append(activeSlots, sl)
			}
		}
		vtCopy := append([]string(nil), verifiedTablesList...)
		ptCopy := append([]string(nil), pendingTables...)
		logsCopy := append([]string(nil), logs...)

		return &VerifySnapshot{
			Active:               active,
			Mode:                 mode,
			Concurrency:          verifyCfg.Concurrency,
			TotalFiles:           len(items),
			VerifiedFiles:        vf,
			TotalBytes:           totalBytes,
			ReadBytes:            rb,
			SkippedBytes:         sb,
			Percent:              pct,
			FileRate:             fileRate,
			ReadSpeedBytesPerSec: readSpeed,
			SampleReady:          sampleReady,
			ETAText:              etaText,
			ETASeconds:           etaSec,
			Slots:                activeSlots,
			VerifiedTables:       vtCopy,
			CurrentTable:         currentTable,
			PendingTables:        ptCopy,
			StorageLabel:         manifest.Destination,
			Logs:                 logsCopy,
			CompletedSummary:     completedSummary,
		}
	}

	emitProgress := func(force bool) {
		stateMu.Lock()
		now := time.Now()
		if !force && !lastEmit.IsZero() && now.Sub(lastEmit) < 150*time.Millisecond {
			stateMu.Unlock()
			return
		}
		lastEmit = now
		snap := buildSnapshotLocked(true, "")
		cur := snap.CurrentTable
		stateMu.Unlock()
		msg := fmt.Sprintf("%s中", modeText)
		s.emit(Progress{
			ID:      manifest.ID,
			Status:  manifest.Status,
			Table:   cur,
			Message: msg,
			Verify:  snap,
		})
	}

	emitProgress(true)

	jobs := make(chan verifyItem)
	var outcomesMu sync.Mutex
	var abortOutcome *verifyOutcome
	var partialFailed []verifyOutcome
	var wg sync.WaitGroup
	vio := s.verifyIO()

	for workerIdx := 0; workerIdx < numWorkers; workerIdx++ {
		slotNum := workerIdx + 1
		wg.Add(1)
		go func(slotIdx, slotNum int) {
			defer wg.Done()
			for item := range jobs {
				if poolCtx.Err() != nil {
					return
				}
				label := item.relPath
				if item.date != "" {
					label = fmt.Sprintf("%s / %s", item.tableName, filepath.Base(item.relPath))
				}
				stateMu.Lock()
				slots[slotIdx] = VerifySlot{
					Slot:       slotNum,
					Label:      label,
					TotalBytes: item.expectedBytes,
				}
				currentTable = item.tableName
				stateMu.Unlock()
				emitProgress(false)

				out := verifyOneFile(poolCtx, store, manifest.ID, manifest.ExportConfig, item, mode, vio, func(n int64) {
					readBytesTotal.Add(n)
					stateMu.Lock()
					slots[slotIdx].BytesRead += n
					if slots[slotIdx].TotalBytes > 0 {
						p := int(slots[slotIdx].BytesRead * 100 / slots[slotIdx].TotalBytes)
						if p > 100 {
							p = 100
						}
						slots[slotIdx].Percent = p
					}
					stateMu.Unlock()
					emitProgress(false)
				})

				stateMu.Lock()
				slots[slotIdx] = VerifySlot{Slot: slotNum}
				switch out.kind {
				case verifyOK:
					verifiedFiles++
					if out.bytesRead == 0 && item.expectedBytes > 0 {
						skippedBytesTotal += item.expectedBytes
					}
					if !verifiedTableSet[item.tableName] {
						verifiedTableSet[item.tableName] = true
						verifiedTablesList = append(verifiedTablesList, item.tableName)
					}
					if item.expectedRows == 0 && item.expectedBytes == 0 {
						appendLog(fmt.Sprintf("[CHECKPOINT] %s 合法空文件 (0 B) 校验通过", label))
					} else if out.bytesRead == 0 {
						appendLog(fmt.Sprintf("[CHECKPOINT] %s 大小一致 (%s，0 B 读取)", label, humanBytes(item.expectedBytes)))
					} else {
						appendLog(fmt.Sprintf("[CHECKPOINT] %s SHA-256 校验通过 (%s)", label, humanBytes(out.bytesRead)))
					}
				case verifyCanceled:
					appendLog(fmt.Sprintf("[STOP] %s 核验已取消，保留已完成文件", label))
				default:
					if !item.tableCompleted && (out.kind == verifyMissing || out.kind == verifySizeMismatch || out.kind == verifyChecksumMismatch) {
						verifiedFiles++
						appendLog(fmt.Sprintf("[VERIFY] 未完成拆分表 %s (%s) 异常，将按 APP-21 仅重导该日期", item.tableName, item.date))
					} else {
						appendLog(fmt.Sprintf("[ERROR] %s 核验失败：%v", label, out.err))
					}
				}
				stateMu.Unlock()

				if out.kind == verifyOK {
					emitProgress(false)
					continue
				}
				if out.kind == verifyCanceled {
					return
				}

				if !item.tableCompleted && (out.kind == verifyMissing || out.kind == verifySizeMismatch || out.kind == verifyChecksumMismatch) {
					outcomesMu.Lock()
					partialFailed = append(partialFailed, out)
					outcomesMu.Unlock()
					emitProgress(false)
					continue
				}

				// Any error on a completed table, or access/path/unverifiable error on
				// any table, immediately aborts the verification pool.
				outcomesMu.Lock()
				if abortOutcome == nil {
					cp := out
					abortOutcome = &cp
					cancelPool()
				}
				outcomesMu.Unlock()
				return
			}
		}(workerIdx, slotNum)
	}

dispatchLoop:
	for _, it := range items {
		select {
		case <-poolCtx.Done():
			break dispatchLoop
		case jobs <- it:
		}
	}
	close(jobs)
	wg.Wait()

	dur := time.Since(start)
	res.stats.Duration = dur
	res.stats.VerifiedFiles = verifiedFiles
	res.stats.ReadBytes = readBytesTotal.Load()
	res.stats.SkippedBytes = skippedBytesTotal
	s.setLastVerify(&res.stats)

	if ctx.Err() != nil {
		s.taskLog().Warnf(module, "续接核验已中止/取消（任务 %s）：模式=%s，已核验=%d/%d 个文件，实际读取=%s，耗时 %s",
			manifest.ID, modeText, verifiedFiles, len(items), humanBytes(res.stats.ReadBytes), dur.Round(time.Millisecond))
		return nil, contextStopErr(ctx)
	}

	if abortOutcome != nil {
		stateMu.Lock()
		snap := buildSnapshotLocked(true, "")
		stateMu.Unlock()
		ve := buildVerifyError(*abortOutcome, manifest, mode, verifyCfg.Concurrency, snap, pendingTables)
		s.taskLog().Errorf(module, "续接核验失败并中止（任务 %s）：模式=%s，表=%s，日期=%s，文件=%s，原因=%s，耗时 %s",
			manifest.ID, modeText, ve.Table, ve.Date, ve.File, clickhouse.SafeReason(ve.Reason), dur.Round(time.Millisecond))
		return nil, ve
	}

	for _, pf := range partialFailed {
		key := [2]int{pf.item.tableIdx, pf.item.sliceIdx}
		res.failedSlices[key] = true
		s.taskLog().Warnf(module, "未完成拆分表分片核验未通过（任务 %s）：表=%s，日期=%s，文件=%s，原因=%s；将仅重导该日期",
			manifest.ID, pf.item.tableName, pf.item.date, pf.item.relPath, clickhouse.SafeReason(fmt.Sprint(pf.err)))
	}

	passedFiles := len(items) - len(partialFailed)
	var completedSummary string
	if len(partialFailed) > 0 {
		if readPayload {
			completedSummary = fmt.Sprintf(modeText+" 完成：%d 个文件通过，%d 个异常分片待按 APP-21 仅重导，实际读取 %s",
				passedFiles, len(res.failedSlices), humanBytes(res.stats.ReadBytes))
		} else {
			completedSummary = fmt.Sprintf("快速核验完成：%d 个文件通过（正常文件内容读取 0 B，跳过 %s），%d 个异常分片待按 APP-21 仅重导",
				passedFiles, humanBytes(res.stats.SkippedBytes), len(res.failedSlices))
		}
	} else if readPayload {
		completedSummary = fmt.Sprintf(modeText+" 全部 %d 个文件通过，实际读取 %s", len(items), humanBytes(res.stats.ReadBytes))
	} else {
		completedSummary = fmt.Sprintf("快速核验全部 %d 个文件通过，正常文件内容读取 0 B（跳过 %s）", len(items), humanBytes(res.stats.SkippedBytes))
	}
	stateMu.Lock()
	doneSnap := buildSnapshotLocked(false, completedSummary)
	stateMu.Unlock()

	s.taskLog().Infof(module, "续接核验完成（任务 %s）：模式=%s，并发=%d，已校验=%d/%d 个文件，实际读取=%s，跳过未读=%s，异常待重导分片=%d，耗时 %s",
		manifest.ID, modeText, verifyCfg.Concurrency, verifiedFiles, len(items), humanBytes(res.stats.ReadBytes), humanBytes(res.stats.SkippedBytes), len(res.failedSlices), dur.Round(time.Millisecond))

	s.emit(Progress{
		ID:      manifest.ID,
		Status:  manifest.Status,
		Table:   currentTable,
		Message: completedSummary,
		Verify:  doneSnap,
	})
	return res, nil
}

func buildVerifyError(
	out verifyOutcome,
	manifest *model.BackupManifest,
	mode model.VerifyMode,
	concurrency int,
	snap *VerifySnapshot,
	pendingTables []string,
) *VerifyError {
	item := out.item
	var code VerifyErrorCode
	var reason string
	var actions []string

	switch out.kind {
	case verifyMissing:
		code = ErrVerifyFileMissing
		reason = fmt.Sprintf("目标路径下未找到清单记录的数据文件（%s），无法确认历史备份完整性。", item.relPath)
		actions = []string{
			fmt.Sprintf("检查本地或 NAS 存储目录中 %s 是否被移动、误删或挂载路径变更；", item.relPath),
			"若需排查其余已完成文件是否存在内容损坏，可前往「桌面设置」开启「完整核验」后重试；",
			"若确认该历史文件已丢失，请新建一次完整备份以保证数据可恢复性。",
		}
	case verifySizeMismatch:
		code = ErrVerifySizeMismatch
		reason = fmt.Sprintf("文件字节数与清单不一致：清单记录 %d B（%s），磁盘实际 %d B（%s）。",
			item.expectedBytes, humanBytes(item.expectedBytes), out.actualBytes, humanBytes(out.actualBytes))
		actions = []string{
			"核对存储卷健康状况及最近一次写入后是否发生缓存未刷盘或截断/追加；",
			"前往「桌面设置」开启「完整核验」并对剩余已完成文件做全量 SHA-256 排查；",
			"若确认文件已损坏，请新建备份以生成完整可恢复版本。",
		}
	case verifyChecksumMismatch:
		code = ErrVerifyChecksumMismatch
		reason = fmt.Sprintf("SHA-256 不一致（清单 %s ≠ 实算 %s），文件长度 %d B，检出内容篡改或静默损坏。",
			shortDigest(item.expectedDigest), shortDigest(out.actualDigest), out.actualBytes)
		if out.actualDigest == "" && out.err != nil {
			reason = "备份流完整性核验失败：" + out.err.Error()
		}
		actions = []string{
			"检查本地磁盘 SMART 状态或 NAS 存储池校验，确认是否存在静默位翻转或外部改写；",
			"保留当前异常现场以供排查，不要手动修改 manifest.json；",
			"确认原始 ClickHouse 数据源健康后，重新发起一次完整备份。",
		}
	case verifyAccessFailed:
		code = ErrVerifyAccessFailed
		reason = fmt.Sprintf("文件访问失败（不判定为文件损坏，未删除或重导任何文件）：%v", out.err)
		actions = []string{
			"检查目标目录磁盘挂载、网络共享（NAS）连通性及当前 Windows 账户读写权限；",
			"恢复存储访问后点击「重新校验并续接」。",
		}
	case verifyUnverifiable:
		code = ErrVerifyUnverifiable
		reason = fmt.Sprintf("清单缺少可靠大小依据或校验摘要，无法验证文件完整性：%v", out.err)
		actions = []string{
			"检查 manifest.json 是否被外部精简或损坏；",
			"请新建一次完整备份以生成完整清单与校验摘要。",
		}
	case verifyInvalidPath:
		code = ErrVerifyInvalidPath
		reason = fmt.Sprintf("清单文件路径不合法（安全路径校验拒绝）：%v", out.err)
		actions = []string{
			"检查 manifest.json 中记录的文件路径是否被篡改；",
			"请新建备份，切勿继续使用来源不明的异常清单。",
		}
	}

	sort.Strings(pendingTables)
	var logs []string
	var verifiedTables []string
	pct := 0
	if snap != nil {
		logs = snap.Logs
		for _, vt := range snap.VerifiedTables {
			if vt != item.tableName {
				verifiedTables = append(verifiedTables, vt)
			}
		}
		pct = snap.Percent
	}
	return &VerifyError{
		Code:           code,
		Mode:           mode,
		Concurrency:    concurrency,
		Table:          item.tableName,
		Date:           item.date,
		File:           item.relPath,
		TableCompleted: item.tableCompleted,
		SplitTable:     item.splitTable,
		ExpectedBytes:  item.expectedBytes,
		ActualBytes:    out.actualBytes,
		ExpectedDigest: item.expectedDigest,
		ActualDigest:   out.actualDigest,
		Reason:         reason,
		Detail:         "未进入后续导出，未自动重导、覆盖或删除任何已完成文件及清单记录。",
		Actions:        actions,
		VerifiedTables: verifiedTables,
		PendingTables:  pendingTables,
		ProgressPct:    pct,
		BackupID:       manifest.ID,
		StorageLabel:   manifest.Destination,
		Logs:           logs,
	}
}

func formatETASeconds(sec float64) string {
	if sec < 1 {
		return "< 1 秒"
	}
	total := int(math.Ceil(sec))
	if total < 60 {
		return fmt.Sprintf("约 %d 秒", total)
	}
	mins := total / 60
	remSec := total % 60
	if mins < 60 {
		if remSec == 0 {
			return fmt.Sprintf("约 %d 分", mins)
		}
		return fmt.Sprintf("约 %d 分 %d 秒", mins, remSec)
	}
	hours := mins / 60
	remMin := mins % 60
	return fmt.Sprintf("约 %d 小时 %d 分", hours, remMin)
}

func validateDaySlicesLayout(table *model.TableManifest) error {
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

func contextStopErr(ctx context.Context) error {
	err := ctx.Err()
	if err == nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, err) {
		return fmt.Errorf("%w: %w", cause, err)
	}
	return err
}
