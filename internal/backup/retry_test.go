package backup

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/logging"
	"github.com/H2SYJ/BoltDump/internal/model"
	"github.com/H2SYJ/BoltDump/internal/storage"
)

// retrySource fails selected units (table|day) for a number of attempts,
// writes a partial row first like a stream cut mid-body, then succeeds.
type retrySource struct {
	recordingSource
	mu        sync.Mutex
	attempts  map[string]int
	failUntil map[string]int
	failErr   error
}

func unitKey(table string, r *clickhouse.DateRange) string {
	if r == nil || r.From.IsZero() {
		return table + "|whole"
	}
	return table + "|" + r.From.UTC().Format("2006-01-02")
}

func (f *retrySource) ExportTable(_ context.Context, _ string, table string, r *clickhouse.DateRange, dst io.Writer) (int64, int64, error) {
	f.mu.Lock()
	if f.attempts == nil {
		f.attempts = map[string]int{}
	}
	key := unitKey(table, r)
	f.attempts[key]++
	n := f.attempts[key]
	limit := f.failUntil[key]
	err := f.failErr
	f.mu.Unlock()
	if n <= limit {
		// A real interrupted stream leaves a half row in the destination;
		// the retry must start a fresh part file, never append to it.
		_, _ = io.WriteString(dst, `{"id":`)
		if err != nil {
			return 0, 0, err
		}
		return 0, 0, &clickhouse.StreamBreak{Err: io.ErrUnexpectedEOF}
	}
	data := withDay(`{"id":1}`+"\n", r)
	if _, writeErr := io.Copy(dst, strings.NewReader(data)); writeErr != nil {
		return 0, 0, writeErr
	}
	return 1, int64(len(data)), nil
}

func (f *retrySource) attemptCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempts[key]
}

func newRetryService(source *retrySource) *Service {
	service := NewService(nil, source, "test-origin", nil)
	service.RetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	return service
}

func TestExportRetriesOnlyFailedDayAndKeepsCompleted(t *testing.T) {
	source := &retrySource{failUntil: map[string]int{"events|2026-01-02": 2}}
	var events []Progress
	service := newRetryService(source)
	service.progress = func(p Progress) {
		if p.Retry != nil {
			events = append(events, p)
		}
	}
	dest := t.TempDir()
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Status != model.BackupCompleted || !manifest.Restorable() {
		t.Fatalf("retry success must complete the backup: %+v", manifest)
	}
	if len(manifest.Gaps) != 0 {
		t.Fatalf("transient interruption must not leave a gap: %+v", manifest.Gaps)
	}
	if got := source.attemptCount("events|2026-01-02"); got != 3 {
		t.Fatalf("failed day must be attempted 3 times (first + 2 retries), got %d", got)
	}
	for _, day := range []string{"2026-01-01", "2026-01-03"} {
		if got := source.attemptCount("events|" + day); got != 1 {
			t.Fatalf("completed day %s must not be re-exported, got %d attempts", day, got)
		}
	}
	// Two waiting notices: after failures 1 and 2. The retry success clears
	// the waiting state with a zero Next event.
	var waits, clears int
	for _, p := range events {
		if p.Retry == nil {
			continue
		}
		if p.Retry.Next.IsZero() {
			clears++
		} else {
			waits++
			if p.Retry.Day != "2026-01-02" || p.Retry.Attempts == 0 {
				t.Fatalf("retry notice must name the day and attempts: %+v", p.Retry)
			}
		}
	}
	if waits != 2 || clears != 2 {
		t.Fatalf("expected 2 wait + 2 clear notices, got waits=%d clears=%d", waits, clears)
	}
	// The successful day file is whole: no half row from the failed attempt
	// was appended before the rewritten day.
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(store.DayFilePath(manifest.ID, "events", "2026-01-02"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(data), "\n") != 1 || strings.Contains(string(data), `{"id":}`) {
		t.Fatalf("day file must hold exactly one complete row: %q", data)
	}
}

func TestResumeRejectsCompletedWithGap(t *testing.T) {
	source := &retrySource{}
	service := newRetryService(source)
	store, err := storage.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := model.BackupManifest{
		ID: "backup-gap", Database: "default", Origin: service.Origin(), Source: source.Name(),
		Status: model.BackupCompleted, Gaps: []model.ExportGap{{Table: "events", Reason: "导出超时"}},
		Tables: []model.TableManifest{{Name: "events", Status: model.TableFailed}},
	}
	if err := store.SaveManifest(m); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Resume(context.Background(), store.Root, m.ID); err == nil || !strings.Contains(err.Error(), "仍有缺口") {
		t.Fatalf("contradictory completed state returned %v", err)
	}
	got, err := store.LoadManifest(m.ID)
	if err != nil || got.Status != m.Status || len(got.Gaps) != 1 || source.attemptCount("events|whole") != 0 {
		t.Fatalf("invalid resume changed the backup: %+v, err=%v", got, err)
	}
}

func TestExhaustedRetriesBecomeGapAndResumeOnlyFailedDay(t *testing.T) {
	source := &retrySource{failUntil: map[string]int{"events|2026-01-02": 99}}
	service := newRetryService(source)
	dest := t.TempDir()
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
	})
	if err == nil {
		t.Fatal("a backup with a gap must report an error, not success")
	}
	if manifest.Status != model.BackupFailed || manifest.Restorable() {
		t.Fatalf("gap backup must not be restorable: %+v", manifest)
	}
	if len(manifest.Gaps) != 1 || manifest.Gaps[0].Table != "events" || manifest.Gaps[0].Day != "2026-01-02" {
		t.Fatalf("gap summary missing the failed day: %+v", manifest.Gaps)
	}
	if manifest.Gaps[0].Attempts != 4 {
		t.Fatalf("gap must record 4 attempts (first + 3 retries), got %+v", manifest.Gaps[0])
	}
	if !strings.Contains(manifest.Gaps[0].Reason, "unexpected EOF") {
		t.Fatalf("gap must keep the failure reason: %+v", manifest.Gaps[0])
	}
	if got := source.attemptCount("events|2026-01-02"); got != 4 {
		t.Fatalf("exhausted unit must stop after 4 attempts, got %d", got)
	}
	if got := source.attemptCount("events|2026-01-01"); got != 1 {
		t.Fatalf("other day must keep its successful result, got %d attempts", got)
	}
	store, err := storage.NewStore(dest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(store.DayFilePath(manifest.ID, "events", "2026-01-02")); !os.IsNotExist(err) {
		t.Fatalf("failed day must not publish a partial file: %v", err)
	}

	// Manual resume retries only the gap day; completed days stay untouched.
	source.mu.Lock()
	delete(source.failUntil, "events|2026-01-02")
	source.mu.Unlock()
	resumed, err := service.Resume(context.Background(), dest, manifest.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.BackupCompleted || !resumed.Restorable() || len(resumed.Gaps) != 0 {
		t.Fatalf("resume must clear the gap and complete: %+v", resumed)
	}
	if got := source.attemptCount("events|2026-01-02"); got != 5 {
		t.Fatalf("resume must re-export the gap day once, got %d total attempts", got)
	}
	for _, day := range []string{"2026-01-01", "2026-01-03"} {
		if got := source.attemptCount("events|" + day); got != 1 {
			t.Fatalf("resume must not re-export completed day %s, got %d attempts", day, got)
		}
	}
}

// Unsplit exports keep Day="" for gap matching/resume, but a configured date
// range must be visible in the gap payload and in task-scoped logs.
func TestUnsplitDateRangeGapLogsRangeAndResumeOnlyFailedTable(t *testing.T) {
	logger, err := logging.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	prev := logging.Default()
	logging.SetDefault(logger)
	defer logging.SetDefault(prev)

	source := &retrySource{failUntil: map[string]int{"events|2026-01-01": 99}}
	service := newRetryService(source)
	dest := t.TempDir()
	ctx := logging.WithTask(context.Background(), "task-unsplit-1")
	manifest, err := service.Start(ctx, model.BackupRequest{
		Database: "default", Tables: []string{"events", "users"}, Destination: dest, DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: false, Concurrency: 1},
	})
	if err == nil || manifest.Status != model.BackupFailed {
		t.Fatalf("expected gap failure: %+v %v", manifest, err)
	}
	if len(manifest.Gaps) != 1 {
		t.Fatalf("expected one gap: %+v", manifest.Gaps)
	}
	gap := manifest.Gaps[0]
	if gap.Table != "events" || gap.Day != "" || gap.RangeFrom != "2026-01-01" || gap.RangeTo != "2026-01-04" {
		t.Fatalf("unsplit gap must keep Day empty and expose display bounds: %+v", gap)
	}
	if gap.Attempts != 4 || !strings.Contains(gap.Reason, "unexpected EOF") {
		t.Fatalf("unsplit date-range gap details: %+v", gap)
	}
	if manifest.Tables[1].Status != model.TableCompleted || source.attemptCount("users|2026-01-01") != 1 {
		t.Fatalf("later table must export once: %+v", manifest.Tables)
	}

	page := logger.TailFiltered(200, logging.Debug, 0, "task-unsplit-1")
	if len(page.Events) == 0 {
		t.Fatal("task-scoped log view is empty")
	}
	var sawRetryWait, sawGap bool
	for _, ev := range page.Events {
		if ev.Task != "task-unsplit-1" {
			t.Fatalf("task log filter leaked another task/global entry: %+v", ev)
		}
		if strings.Contains(ev.Message, "events 整表 · 2026-01-01 至 2026-01-04（不含）") {
			if strings.Contains(ev.Message, "已尝试 1 次") && strings.Contains(ev.Message, "第 1/3 次重试") && strings.Contains(ev.Message, "unexpected EOF") {
				sawRetryWait = true
			}
			if strings.Contains(ev.Message, "已尝试 4 次，记为缺口") {
				sawGap = true
			}
		}
	}
	if !sawRetryWait || !sawGap {
		t.Fatalf("task logs must carry table+range for retry wait and gap: wait=%v gap=%v events=%+v", sawRetryWait, sawGap, page.Events)
	}

	// Resume the gap with only the failed table re-exported; the Day key
	// remains "" and the range still comes from the request.
	delete(source.failUntil, "events|2026-01-01")
	resumed, err := service.Resume(logging.WithTask(context.Background(), "task-unsplit-2"), dest, manifest.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.BackupCompleted || !resumed.Restorable() || len(resumed.Gaps) != 0 {
		t.Fatalf("resume must clear gap and complete: %+v", resumed)
	}
	if got := source.attemptCount("events|2026-01-01"); got != 5 {
		t.Fatalf("resume must re-export only the failed unsplit table once, got %d attempts", got)
	}
	if got := source.attemptCount("users|2026-01-01"); got != 1 {
		t.Fatalf("resume must not re-export completed table, got %d attempts", got)
	}
	other := logger.TailFiltered(200, logging.Debug, 0, "task-unsplit-2")
	if len(other.Events) == 0 {
		t.Fatal("resume logs must be tagged with the resuming task id")
	}
	for _, ev := range other.Events {
		if ev.Task != "task-unsplit-2" {
			t.Fatalf("resume task filter leaked another task/global entry: %+v", ev)
		}
	}
}

// A fourth-attempt success of an unsplit date-range export logs the range on
// every retry wait, clears the retry state, and leaves no gap.
func TestUnsplitDateRangeFourthAttemptSuccessLogsRange(t *testing.T) {
	logger, err := logging.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	prev := logging.Default()
	logging.SetDefault(logger)
	defer logging.SetDefault(prev)

	source := &retrySource{failUntil: map[string]int{"events|2026-01-01": 3}}
	service := newRetryService(source)
	manifest, err := service.Start(logging.WithTask(context.Background(), "task-unsplit-ok"), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: t.TempDir(), DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: false, Concurrency: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Status != model.BackupCompleted || !manifest.Restorable() || len(manifest.Gaps) != 0 {
		t.Fatalf("fourth attempt must complete without gap: %+v", manifest)
	}
	if got := source.attemptCount("events|2026-01-01"); got != 4 {
		t.Fatalf("expected first attempt + 3 retries, got %d", got)
	}
	page := logger.TailFiltered(200, logging.Debug, 0, "task-unsplit-ok")
	var waits int
	for _, ev := range page.Events {
		if strings.Contains(ev.Message, "记为缺口") {
			t.Fatalf("successful fourth attempt must not log a gap: %+v", ev)
		}
		if strings.Contains(ev.Message, "已尝试") && strings.Contains(ev.Message, "下次重试") {
			if !strings.Contains(ev.Message, "events 整表 · 2026-01-01 至 2026-01-04（不含）") || !strings.Contains(ev.Message, "unexpected EOF") {
				t.Fatalf("retry log must include table, range and reason: %+v", ev)
			}
			waits++
		}
	}
	if waits != 3 {
		t.Fatalf("expected 3 retry wait logs, got %d", waits)
	}
}

func TestUnsplitGapContinuesNextTable(t *testing.T) {
	source := &retrySource{failUntil: map[string]int{"events|whole": 99}}
	service := newRetryService(source)
	dest := t.TempDir()
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events", "users"}, Destination: dest,
	})
	if err == nil || manifest.Status != model.BackupFailed {
		t.Fatalf("expected gap failure: %+v %v", manifest, err)
	}
	if len(manifest.Gaps) != 1 || manifest.Gaps[0].Table != "events" || manifest.Gaps[0].Day != "" {
		t.Fatalf("unsplit gap must name the table without a day: %+v", manifest.Gaps)
	}
	if manifest.Tables[0].Status != model.TableFailed || manifest.Tables[1].Status != model.TableCompleted {
		t.Fatalf("later table must still export after an earlier gap: %+v", manifest.Tables)
	}
	if got := source.attemptCount("users|whole"); got != 1 {
		t.Fatalf("later table must export exactly once, got %d", got)
	}
	if got := source.attemptCount("events|whole"); got != 4 {
		t.Fatalf("failed whole table must stop after 4 attempts, got %d", got)
	}
}

func TestDefaultRetryDelaysAreFiveFifteenThirty(t *testing.T) {
	source := &retrySource{failUntil: map[string]int{"events|2026-01-02": 99}}
	service := NewService(nil, source, "test-origin", nil)
	var waits []time.Duration
	service.wait = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	_, _ = service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: t.TempDir(), DateRange: dayRange(),
	})
	want := []time.Duration{5 * time.Second, 15 * time.Second, 30 * time.Second}
	if len(waits) != len(want) {
		t.Fatalf("expected %d waits, got %v", len(want), waits)
	}
	for i := range want {
		if waits[i] != want[i] {
			t.Fatalf("retry %d must wait %s, got %s", i+1, want[i], waits[i])
		}
	}
}

func TestManualStopDuringRetryWaitCancelsImmediately(t *testing.T) {
	source := &retrySource{failUntil: map[string]int{"events|2026-01-02": 99}}
	service := newRetryService(source)
	entered := make(chan struct{}, 1)
	service.wait = func(ctx context.Context, _ time.Duration) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	type result struct {
		manifest model.BackupManifest
		err      error
	}
	done := make(chan result, 1)
	go func() {
		manifest, err := service.Start(ctx, model.BackupRequest{
			Database: "default", Tables: []string{"events"}, Destination: t.TempDir(), DateRange: dayRange(),
		})
		done <- result{manifest, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("retry wait never started")
	}
	cancel(model.ErrManuallyStopped)
	var got result
	select {
	case got = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("manual stop did not interrupt the retry wait")
	}
	if got.manifest.Status != model.BackupInterrupted || !strings.Contains(got.manifest.Error, "手动停止") {
		t.Fatalf("expected a resumable manual stop, got %+v", got.manifest)
	}
	if gotErr := source.attemptCount("events|2026-01-02"); gotErr != 1 {
		t.Fatalf("stopped unit must not be retried after the wait, got %d attempts", gotErr)
	}
}

func TestPermissionAndDiskFullAreNotRetried(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"permission", fs.ErrPermission},
		{"disk-full", &clickhouse.StreamBreak{Err: syscall.ENOSPC}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := &retrySource{failUntil: map[string]int{"events|whole": 99}, failErr: tc.err}
			service := newRetryService(source)
			manifest, err := service.Start(context.Background(), model.BackupRequest{
				Database: "default", Tables: []string{"events"}, Destination: t.TempDir(),
			})
			if err == nil || manifest.Status != model.BackupFailed {
				t.Fatalf("expected immediate failure: %+v %v", manifest, err)
			}
			if got := source.attemptCount("events|whole"); got != 1 {
				t.Fatalf("non-transient failure must not retry, got %d attempts", got)
			}
			if len(manifest.Gaps) != 0 {
				t.Fatalf("non-transient failure is not an export gap: %+v", manifest.Gaps)
			}
		})
	}
}

func TestStreamBreakIsOnlyArmedForReadTransport(t *testing.T) {
	if retryable(errors.New("unexpected EOF")) {
		t.Fatal("an unmarked string must not arm retries; only the client marks reads")
	}
	if !retryable(&clickhouse.StreamBreak{Err: io.ErrUnexpectedEOF}) {
		t.Fatal("a marked read interruption must retry")
	}
	if retryable(&clickhouse.StreamBreak{Err: fs.ErrPermission}) {
		t.Fatal("a marked permission failure must not retry")
	}
}

// A day waiting between retries must release its concurrency slot so the
// remaining days (even with concurrency=1) keep exporting and finish.
func TestSplitRetryWaitDoesNotBlockOtherDays(t *testing.T) {
	source := &retrySource{failUntil: map[string]int{"events|2026-01-02": 1}}
	service := newRetryService(source)
	otherDayDone := make(chan struct{})
	var once sync.Once
	service.progress = func(p Progress) {
		if p.Retry == nil && strings.Contains(p.Message, "2026-01-03") {
			once.Do(func() { close(otherDayDone) })
		}
	}
	service.wait = func(ctx context.Context, _ time.Duration) error {
		select {
		case <-otherDayDone:
			return nil
		case <-time.After(3 * time.Second):
			return errors.New("failed day's retry wait blocked the other day")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	manifest, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: t.TempDir(), DateRange: dayRange(),
		Split: &model.SplitConfig{Enabled: true, Concurrency: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Status != model.BackupCompleted || !manifest.Restorable() || len(manifest.Gaps) != 0 {
		t.Fatalf("retry must complete after other days exported: %+v", manifest)
	}
	if got := source.attemptCount("events|2026-01-02"); got != 2 {
		t.Fatalf("failed day should succeed on first retry, got %d attempts", got)
	}
	for _, day := range []string{"2026-01-01", "2026-01-03"} {
		if got := source.attemptCount("events|" + day); got != 1 {
			t.Fatalf("other day %s must export once, got %d attempts", day, got)
		}
	}
}

// Resuming a gap backup must keep the gap summary until the failed unit is
// actually re-exported; a stop during the resumed retry wait keeps it too.
func TestResumeInterruptedKeepsGapSummaryUntilSuccess(t *testing.T) {
	source := &retrySource{failUntil: map[string]int{"events|2026-01-02": 99}}
	service := newRetryService(source)
	dest := t.TempDir()
	first, err := service.Start(context.Background(), model.BackupRequest{
		Database: "default", Tables: []string{"events"}, Destination: dest, DateRange: dayRange(),
	})
	if err == nil || len(first.Gaps) != 1 {
		t.Fatalf("expected initial gap backup, got %+v %v", first, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	service.wait = func(waitCtx context.Context, _ time.Duration) error {
		cancel()
		<-waitCtx.Done()
		return waitCtx.Err()
	}
	interrupted, err := service.Resume(ctx, dest, first.ID)
	if err == nil || interrupted.Status != model.BackupInterrupted {
		t.Fatalf("resume should stop during retry wait: %+v %v", interrupted, err)
	}
	if len(interrupted.Gaps) != 1 || interrupted.Gaps[0].Day != "2026-01-02" {
		t.Fatalf("old gap summary must survive an interrupted resume: %+v", interrupted.Gaps)
	}
	// Let the retry wait return and the unit succeed: the summary clears.
	service.wait = func(context.Context, time.Duration) error { return nil }
	source.mu.Lock()
	delete(source.failUntil, "events|2026-01-02")
	source.mu.Unlock()
	resumed, err := service.Resume(context.Background(), dest, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != model.BackupCompleted || len(resumed.Gaps) != 0 || !resumed.Restorable() {
		t.Fatalf("successful resume must clear gaps and be restorable: %+v", resumed)
	}
}
