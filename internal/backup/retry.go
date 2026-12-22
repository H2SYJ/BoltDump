package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"syscall"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/klauspost/compress/zstd"
)

type Retry struct {
	model.ExportGap
	Next time.Time `json:"next,omitempty"`
}

func waitRetry(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Only a source read can arm the retry loop. Filesystem failures (including
// those propagated back through ExportTable) must never be treated as EOF.
type exportWriter struct {
	dst io.Writer
	err error
}

func (w *exportWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	if err != nil {
		w.err = err
	}
	return n, err
}

type nativeExporter interface {
	ExportNative(context.Context, string, string, *clickhouse.DateRange, io.Writer) (int64, int64, error)
}

func (s *Service) stream(ctx context.Context, export model.ExportConfig, db, table string, rng *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	query := s.Source.ExportTable
	if export.ExportFormat == model.FormatNative {
		src, ok := s.Source.(nativeExporter)
		if !ok {
			return 0, 0, errors.New("当前连接不支持 Native 导出")
		}
		query = src.ExportNative
	}
	// Place the encoder above the sink so both its final frame and checksum
	// are included in the persisted size and SHA-256, even on empty days.
	var enc *zstd.Encoder
	if export.Compression == model.CompressionZstd {
		var err error
		enc, err = zstd.NewWriter(dst, zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(true), zstd.WithZeroFrames(true))
		if err != nil {
			return 0, 0, err
		}
		dst = enc
	}
	w := &exportWriter{dst: dst}
	rows, size, err := query(ctx, db, table, rng, w)
	if enc != nil {
		if closeErr := enc.Close(); closeErr != nil {
			return rows, size, fmt.Errorf("finish zstd stream: %w", closeErr)
		}
	}
	if w.err != nil {
		return rows, size, w.err
	}
	// Alternate sources may expose a bare EOF instead of a transport marker.
	if _, client := s.Source.(*clickhouse.Client); !client && err != nil && (errors.Is(err, io.ErrUnexpectedEOF) || err.Error() == "unexpected EOF") {
		err = &clickhouse.StreamBreak{Err: err}
	}
	return rows, size, err
}

// Each attempt owns a fresh .part file. The caller checkpoints the gap or
// successful result under the same lock used for sibling day completions.
func retryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, fs.ErrPermission) || errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return false
	}
	// Destination copy/commit failures (network drop, interrupted transfer,
	// destination short write) retry from the local staging file without
	// re-querying ClickHouse.
	var copyErr *copyFailure
	if errors.As(err, &copyErr) {
		return true
	}
	// Local filesystem short writes must never arm a retry loop.
	if errors.Is(err, io.ErrShortWrite) {
		return false
	}
	// A staging artifact that cannot be trusted (missing/wrong size/digest
	// mismatch) re-runs the query on the next attempt instead of copying bad
	// data again.
	if errors.Is(err, errStagingInvalid) {
		return true
	}
	var broken *clickhouse.StreamBreak
	return errors.As(err, &broken)
}

// unitLogLabel names a failed export unit in logs/UI. The Day value remains
// the matching/resume key; an unsplit unit keeps Day="" and displays its
// configured date bounds separately.
func unitLogLabel(table, day, rangeFrom, rangeTo string) string {
	if day != "" {
		return table + " " + day
	}
	if rangeFrom != "" && rangeTo != "" {
		return fmt.Sprintf("%s 整表 · %s 至 %s（不含）", table, rangeFrom, rangeTo)
	}
	return table + " 整表"
}

func (s *Service) retryUnit(ctx context.Context, id, table, day, rangeFrom, rangeTo string, metrics *model.UnitMetrics, attempt func() error) (*model.ExportGap, error) {
	delays := [...]time.Duration{5 * time.Second, 15 * time.Second, 30 * time.Second}
	if len(s.RetryDelays) > 0 {
		delays = [...]time.Duration{0, 0, 0}
		copy(delays[:], s.RetryDelays)
	}
	wait := s.wait
	if wait == nil {
		wait = waitRetry
	}
	for n := 1; ; n++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if metrics != nil && n > 1 {
			metrics.Retries++
		}
		err := attempt()
		if err == nil || !retryable(err) || ctx.Err() != nil {
			return nil, err
		}
		unit := model.ExportGap{Table: table, Day: day, RangeFrom: rangeFrom, RangeTo: rangeTo, Attempts: n, Reason: clickhouse.SafeReason(err.Error())}
		if n > len(delays) {
			return &unit, nil
		}
		delay := delays[n-1]
		retry := Retry{ExportGap: unit, Next: time.Now().Add(delay)}
		label := unitLogLabel(table, day, rangeFrom, rangeTo)
		s.taskLog().Warnf(module, "任务 %s · %s · %s · 已尝试 %d 次，等待 %s，下次重试 %s（第 %d/3 次重试）", id, label, unit.Reason, n, delay, retry.Next.Format(time.RFC3339), n)
		s.manifest.Lock()
		s.emit(Progress{ID: id, Table: table, Retry: &retry})
		s.manifest.Unlock()
		waitStart := time.Now()
		err = wait(ctx, delay)
		if metrics != nil {
			metrics.RetryWaitMs += time.Since(waitStart).Milliseconds()
		}
		s.manifest.Lock()
		s.emit(Progress{ID: id, Table: table, Retry: &Retry{ExportGap: unit}})
		s.manifest.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

func (s *Service) recordGap(m *model.BackupManifest, g *model.ExportGap) {
	replaced := false
	for i := range m.Gaps {
		if m.Gaps[i].Table == g.Table && m.Gaps[i].Day == g.Day {
			m.Gaps[i] = *g
			replaced = true
			break
		}
	}
	if !replaced {
		m.Gaps = append(m.Gaps, *g)
	}
	m.UpdatedAt = time.Now().UTC()
	s.taskLog().Warnf(module, "任务 %s · %s · %s · 已尝试 %d 次，记为缺口，继续导出", m.ID, unitLogLabel(g.Table, g.Day, g.RangeFrom, g.RangeTo), g.Reason, g.Attempts)
	s.emit(Progress{ID: m.ID, Gap: g})
}

// clearGap removes the gap entry for a unit that has now completed; the
// summary survives an interrupted resume until every failed unit re-exports.
func clearGap(m *model.BackupManifest, table, day string) bool {
	for i := range m.Gaps {
		if m.Gaps[i].Table == table && m.Gaps[i].Day == day {
			m.Gaps = append(m.Gaps[:i], m.Gaps[i+1:]...)
			return true
		}
	}
	return false
}

func gapSummary(m model.BackupManifest, done, total int) error {
	return fmt.Errorf("任务 %s 已结束 · 有缺口 %d 处，完成 %d/%d，可手动续接", m.ID, len(m.Gaps), done, total)
}
