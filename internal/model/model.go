package model

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrManuallyStopped is the cancel cause a user-initiated stop carries down a
// task context (see context.WithCancelCause). Interrupted/paused persistence
// distinguishes it from an external process interrupt so audit logs and the
// manifest can say a task was stopped on purpose.
var ErrManuallyStopped = errors.New("任务已手动停止")

// BackupStatus is persisted in the manifest. A backup is restorable only when
// status is completed and every table is completed.
type BackupStatus string

const (
	BackupRunning     BackupStatus = "running"
	BackupInterrupted BackupStatus = "interrupted"
	BackupCompleted   BackupStatus = "completed"
	BackupFailed      BackupStatus = "failed"
)

type TableStatus string

const (
	TablePending    TableStatus = "pending"
	TableInProgress TableStatus = "in_progress"
	TableCompleted  TableStatus = "completed"
	TableFailed     TableStatus = "failed"
)

type DateRange struct {
	Column string    `json:"column,omitempty"`
	From   time.Time `json:"from,omitempty"`
	To     time.Time `json:"to,omitempty"`
}

// SplitConfig controls slice-based export for date-range backups. Enabled
// defaults to true when the key is absent from a request (see ResolveSplit);
// Concurrency caps how many day windows export at once. The slice granularity
// is fixed at one natural day in the date column's timezone — every day is
// one query and one data file.
type SplitConfig struct {
	Enabled     bool `json:"enabled"`
	Concurrency int  `json:"concurrency"`
}

const (
	DefaultSliceConcurrent = 2
	MaxSliceConcurrent     = 8
)

// ResolveSplit fills user-configurable defaults. A nil config means the caller
// never expressed a choice: splitting stays on (the product default). An
// explicit config keeps the user's enabled flag but still fills zero values.
func ResolveSplit(split *SplitConfig, dateRange *DateRange) SplitConfig {
	cfg := SplitConfig{Enabled: true, Concurrency: DefaultSliceConcurrent}
	if split != nil {
		cfg.Enabled = split.Enabled
		if split.Concurrency != 0 {
			cfg.Concurrency = split.Concurrency
		}
	}
	if !dateRange.Enabled() {
		cfg.Enabled = false
	}
	return cfg
}

func (c SplitConfig) Valid() error {
	if c.Concurrency < 1 || c.Concurrency > MaxSliceConcurrent {
		return fmt.Errorf("分片并发数须在 1 到 %d 之间", MaxSliceConcurrent)
	}
	return nil
}

type VerifyMode string

const (
	VerifyFast VerifyMode = "fast"
	VerifyFull VerifyMode = "full"

	DefaultVerifyConcurrent = 2
	MaxVerifyConcurrent     = 8
)

// VerifyConfig controls how completed files are verified when resuming a backup.
// Fast mode can use metadata for legacy JSONL. Native and compressed units
// always require a stream check. Concurrency caps parallel reads.
type VerifyConfig struct {
	FullVerify  bool `json:"fullVerify"`
	Concurrency int  `json:"concurrency"`
}

// ResolveVerify fills defaults for missing/legacy verify settings.
func ResolveVerify(v *VerifyConfig) VerifyConfig {
	cfg := VerifyConfig{FullVerify: false, Concurrency: DefaultVerifyConcurrent}
	if v != nil {
		cfg.FullVerify = v.FullVerify
		if v.Concurrency != 0 {
			cfg.Concurrency = v.Concurrency
		}
	}
	return cfg
}

func (c VerifyConfig) Mode() VerifyMode {
	if c.FullVerify {
		return VerifyFull
	}
	return VerifyFast
}

func (c VerifyConfig) Valid() error {
	if c.Concurrency < 1 || c.Concurrency > MaxVerifyConcurrent {
		return fmt.Errorf("核验并发数须在 1 到 %d 之间", MaxVerifyConcurrent)
	}
	return nil
}

// DayWindows partitions [from, to) into half-open windows of exactly one
// calendar day each, where "one day" is a calendar day in the date column's
// timezone (loc). Each window starts at the first valid instant of its local
// day — on a spring-forward day whose local midnight does not exist
// (America/Sao_Paulo 2018-11-04), the bound is that day's first surviving
// instant (01:00), never a normalized instant inside the previous day.
// from/to are whole-day date labels — UTC-midnight carriers — interpreted
// against loc's days. Adjacent windows share exactly one boundary instant: a
// row on a boundary belongs to exactly one window. ctx aborts a pathological
// loop, and every emitted window asserts strict advance so a calendar that
// skips a whole local day can never spin the planner.
func DayWindows(ctx context.Context, from, to time.Time, loc *time.Location) ([][2]time.Time, error) {
	if loc == nil {
		loc = time.UTC
	}
	start := sliceBound(from, loc)
	end := sliceBound(to, loc)
	var windows [][2]time.Time
	for cur := start; cur.Before(end); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		next := nextLocalDayBound(cur, 1)
		if next.After(end) {
			next = end
		}
		// A window that does not advance would re-emit the same boundary
		// forever; the bound helpers below guarantee progress, and this
		// assert turns any future calendar regression into an error instead
		// of a stall.
		if len(windows) > 0 && !cur.After(windows[len(windows)-1][0]) {
			return nil, fmt.Errorf("day window does not advance: %v -> %v", windows[len(windows)-1][0], cur)
		}
		windows = append(windows, [2]time.Time{cur, next})
		cur = next
	}
	return windows, nil
}

// firstInstantOfLocalDay returns the first valid instant of the local day
// (y, m, d) in loc. When the nominal midnight does not exist, time.Date
// normalizes the wall clock into the previous day (Sao Paulo 2018-11-04
// 00:00 becomes 2018-11-03 23:00): the first valid instant is a step or two
// later, and stepping forward in 15-minute hops reaches it. A whole skipped
// local day (Apia 2011-12-30) lands on the next existing day's first
// instant, which is still strictly after the previous bound.
func firstInstantOfLocalDay(y int, m time.Month, d int, loc *time.Location) time.Time {
	cand := time.Date(y, m, d, 0, 0, 0, 0, loc)
	for !localDateAtOrAfter(cand, y, m, d) {
		cand = cand.Add(15 * time.Minute)
	}
	return cand
}

// localDateAtOrAfter reports whether t's local calendar date is the target
// day or already past it (which is how an over-normalized or whole-day skip
// resolves).
func localDateAtOrAfter(t time.Time, y int, m time.Month, d int) bool {
	cy, cm, cd := t.Date()
	if cy != y {
		return cy > y
	}
	if cm != m {
		return cm > m
	}
	return cd >= d
}

// sliceBound resolves one range bound. A whole-day label (a UTC midnight,
// the only shape the UI and NormalizeLegacy produce) names a calendar day
// and is interpreted as that day's first valid instant in loc; any other
// instant is already a precise boundary and is kept as-is.
func sliceBound(t time.Time, loc *time.Location) time.Time {
	u := t.UTC()
	if u.Hour() == 0 && u.Minute() == 0 && u.Second() == 0 && u.Nanosecond() == 0 {
		y, m, d := u.Date()
		return firstInstantOfLocalDay(y, m, d, loc)
	}
	return t
}

// nextLocalDayBound returns the first valid instant of the local day that
// is `days` calendar days after the local day containing t, in t's own
// location. Adding a fixed duration would drift off day bounds across a DST
// shift; stepping calendar days and then resolving the first valid instant
// does not — even when that instant is not midnight.
func nextLocalDayBound(t time.Time, days int) time.Time {
	y, m, d := t.Date()
	return firstInstantOfLocalDay(y, m, d+days, t.Location())
}

func (r *DateRange) Enabled() bool {
	return r != nil && r.Column != "" && !r.From.IsZero() && !r.To.IsZero()
}

// Valid reports why a range cannot be exported. Besides being enabled and
// ordered, both bounds must be UTC-midnight-aligned date labels: each bound
// names a whole calendar day, and the exporter interprets that day at the
// DATE COLUMN'S timezone midnight (declared DateTime zone, else the source
// server's session timezone). A bound carrying a time-of-day is rejected
// because the confirmed product semantics only address whole days.
func (r *DateRange) Valid() error {
	switch {
	case r == nil:
		return errors.New("日期范围未提供")
	case r.Column == "" || r.From.IsZero() || r.To.IsZero():
		return errors.New("日期范围须包含日期字段与起止日期")
	case !r.To.After(r.From):
		return errors.New("结束日期须晚于开始日期")
	case !utcMidnight(r.From) || !utcMidnight(r.To):
		return errors.New("起止时间须精确到日期（日期列所在时区的零点），不支持带时分秒的范围")
	}
	return nil
}

// LocalBounds interprets the stored UTC-midnight date labels as the
// corresponding whole-day instants in the date column's timezone loc — the
// new semantics for backups: one day is that column zone's natural day, not
// a UTC day. Callers feed the returned instants to the export predicate.
func (r *DateRange) LocalBounds(loc *time.Location) (from, to time.Time) {
	fy, fm, fd := r.From.UTC().Date()
	ty, tm, td := r.To.UTC().Date()
	return firstInstantOfLocalDay(fy, fm, fd, loc), firstInstantOfLocalDay(ty, tm, td, loc)
}

func utcMidnight(t time.Time) bool {
	u := t.UTC()
	return u.Hour() == 0 && u.Minute() == 0 && u.Second() == 0 && u.Nanosecond() == 0
}

// NormalizeLegacy rewrites a persisted date range carrying a time-of-day
// into a UTC-midnight-aligned range that provably covers every row the
// original range exported. The pre-upgrade exporter formatted each bound
// as a full 'YYYY-MM-DD HH:MM:SS' UTC literal, but ClickHouse interprets
// that zone-less string in the COLUMN'S time zone (or the server's, for
// columns without one), so the old query really selected the instant
// window [from-Z, to-Z) where Z is the column zone's UTC offset — not
// the stored UTC interval itself. Compatibility means never exporting
// fewer rows than the old query did, yet the scheduler cannot know each
// table's column zone when it normalizes. The conservative answer chosen
// here is worst-offset expansion: real zone offsets span -12:00..+14:00
// (Baker/Howland Islands −12:00, Kiritimati +14:00), so flooring
// (from − 14h) and ceiling (to + 12h) yields the smallest single
// zone-independent window covering every zone's effective selection.
// This deliberately trades minimality for correctness — the export can
// widen by up to one extra day per end beyond what the actual column
// zone would need; the trade-off is documented per the dispatch ruling
// (the superset must cover the real legacy export, minimality may yield:
// a backup tool errs on the side of including, never silently dropping,
// covered data). Ranges already valid for the current contract are
// returned unchanged, so new rules (rejected unless midnight-aligned)
// are never widened.
//
// The same-day degenerate edge widens to whole days for free, and the
// widening direction matches the "export more, never less" principle the
// review accepted.
func (r *DateRange) NormalizeLegacy() {
	if r == nil || !r.Enabled() {
		return
	}
	if utcMidnight(r.From) && utcMidnight(r.To) {
		return
	}
	floorDay := func(t time.Time) time.Time {
		u := t.UTC()
		return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
	}
	ceilDay := func(t time.Time) time.Time {
		if utcMidnight(t) {
			return t.UTC()
		}
		return floorDay(t).AddDate(0, 0, 1)
	}
	// Worst-case expansion: an effective instant is the stored instant
	// minus the column zone offset Z (real offsets span −12h..+14h). The
	// earliest possible effective `from` sits at Z = +14h, the latest
	// possible effective `to` at Z = −12h.
	r.From, r.To = floorDay(r.From.Add(-legacyEarliestEffectiveFrom)), ceilDay(r.To.Add(legacyLatestEffectiveTo))
}

const (
	legacyEarliestEffectiveFrom = 14 * time.Hour
	legacyLatestEffectiveTo     = 12 * time.Hour
)

type BackupRequest struct {
	ProfileID   string       `json:"profileId,omitempty"`
	ID          string       `json:"id,omitempty"`
	Database    string       `json:"database"`
	Tables      []string     `json:"tables"`
	Destination string       `json:"destination"`
	DateRange   *DateRange   `json:"dateRange,omitempty"`
	Split       *SplitConfig `json:"split,omitempty"`
}

// SliceManifest records one table slice. Its primary extent is a half-open
// band on the table's first sorting-key column (KeyColumn/KeyFrom/KeyTo,
// populated when the source reports a usable sorting key) — persisting the
// rendered bound literals here is what lets a resume reproduce the identical
// index-pruning predicate without re-reading table metadata. From/To keep
// the user's date window, applied as a residual filter inside every slice;
// without a sorting key the slice degenerates to a pure date window
// (KeyColumn empty), preserving the pre-optimization behavior. Completed
// slices carry their sha256 so a resume can verify and skip them; the
// table's final file is the concatenation of its slices in index order.
// DayLayout marks a table whose sliced export was demultiplexed by record
// date into per-day files (tables/<table>/<YYYY-MM-DD>.sliceNNNN.jsonl) at
// write time — there is no merge step, so the per-day files ARE the final
// product. Empty means the legacy layout: slices are concatenated at the end
// into one tables/<table>.jsonl and then removed. Layout is persisted so a
// resume uses the same write path and verification as the original run.
const DayLayout = "days"

// DateFile is one committed per-day data file. Date is the day label
// (YYYY-MM-DD) in the date column's own timezone; File is the manifest-root-
// relative path; Digest/Rows/Bytes describe the file's content for resume
// verification and restore-time checksum.
type DateFile struct {
	Date   string `json:"date"`
	File   string `json:"file"`
	Digest string `json:"sha256"`
	Rows   int64  `json:"rows"`
	Bytes  int64  `json:"bytes"`
}

// Stage labels recorded on a data unit while a NAS-target backup routes the
// export through the local staging directory. Empty means the unit has no
// staging artifact: for a local destination it was written directly, and for a
// network destination it has not finished staging yet.
const (
	StageStaged    = "staged"    // complete local staging file, NAS copy not confirmed
	StageCommitted = "committed" // NAS file atomically committed and verified
)

// UnitMetrics is the structured stage breakdown of one backup unit (a table
// for the single-file layout, or table×day for the days layout). Durations
// are wall-clock milliseconds of each stage; TotalMs is the unit's wall-clock
// lifetime from entering the queue to completion/failure. QueryMs covers
// waiting for the query to produce its first row, ReadMs covers streaming /
// transferring the rest while excluding local write blocking, and stage sum
// plus queue/retry waiting is reported separately so overlapping/deferred time
// is not silently folded into one total. Across units, stages may overlap in
// parallel (e.g. a later day's query/read runs while another day copies to
// NAS), so neither stage sum nor cumulative unit TotalMs is task wall-clock.
// No credentials or SQL text are stored; Error is sanitized before exposure.
type UnitMetrics struct {
	Table        string    `json:"table,omitempty"`
	Day          string    `json:"day,omitempty"`
	RangeFrom    string    `json:"rangeFrom,omitempty"`
	RangeTo      string    `json:"rangeTo,omitempty"`
	Result       string    `json:"result,omitempty"`
	Stage        string    `json:"stage,omitempty"`
	StagingUsed  bool      `json:"stagingUsed,omitempty"`
	QueueWaitMs  int64     `json:"queueWaitMs"`
	RetryWaitMs  int64     `json:"retryWaitMs"`
	QueryMs      int64     `json:"queryMs"`
	ReadMs       int64     `json:"readMs"`
	LocalWriteMs int64     `json:"localWriteMs"`
	FlushSyncMs  int64     `json:"flushSyncMs"`
	CopyMs       int64     `json:"copyMs"`
	CommitMs     int64     `json:"commitMs"`
	ManifestMs   int64     `json:"manifestMs"`
	StageSumMs   int64     `json:"stageSumMs"`
	TotalMs      int64     `json:"totalMs"`
	Rows         int64     `json:"rows"`
	Bytes        int64     `json:"bytes"`
	Retries      int       `json:"retries"`
	BytesPerSec  float64   `json:"bytesPerSec,omitempty"`
	RowsPerSec   float64   `json:"rowsPerSec,omitempty"`
	Error        string    `json:"error,omitempty"`
	Hint         string    `json:"hint,omitempty"`
	StartedAt    time.Time `json:"startedAt,omitempty"`
	CompletedAt  time.Time `json:"completedAt,omitempty"`
}

// TaskMetrics is the task-level aggregate shown by the dashboard and task
// detail card: cumulative stage timings plus the most recently completed units.
type TaskMetrics struct {
	QueueWaitMs  int64         `json:"queueWaitMs"`
	RetryWaitMs  int64         `json:"retryWaitMs"`
	QueryMs      int64         `json:"queryMs"`
	ReadMs       int64         `json:"readMs"`
	LocalWriteMs int64         `json:"localWriteMs"`
	FlushSyncMs  int64         `json:"flushSyncMs"`
	CopyMs       int64         `json:"copyMs"`
	CommitMs     int64         `json:"commitMs"`
	ManifestMs   int64         `json:"manifestMs"`
	Retries      int           `json:"retries"`
	Units        int           `json:"units"`
	Rows         int64         `json:"rows"`
	Bytes        int64         `json:"bytes"`
	TotalMs      int64         `json:"totalMs"`
	Recent       []UnitMetrics `json:"recent,omitempty"`
	Hint         string        `json:"hint,omitempty"`
}

type SliceManifest struct {
	Digest string      `json:"sha256"`
	Status TableStatus `json:"status"`
	Index  int         `json:"index"`
	Rows   int64       `json:"rows"`
	Bytes  int64       `json:"bytes"`
	From   time.Time   `json:"from"`
	To     time.Time   `json:"to"`
	// Day is the calendar-day label (YYYY-MM-DD) this window covers in the
	// date column's timezone; it is the file name of the day's output and
	// the resumption unit. Days lists the single file this window produced
	// under the "days" layout (kept as a list for restore planning); a
	// completed window is verified by hashing its file.
	Day  string     `json:"day,omitempty"`
	Days []DateFile `json:"days,omitempty"`
	// Staging / NAS commit bookkeeping. When a network destination is active
	// the unit first becomes a complete local staging file (Stage=staged,
	// StagingPath relative to the configured staging root, Digest/Rows/Bytes
	// of that artifact) and only then is copied to the destination and
	// atomically committed (Stage=committed on confirmation). A resume uses
	// these fields to decide whether the ClickHouse query still has to run or
	// only the copy stage is pending. They stay empty for direct local writes.
	Stage          string       `json:"stage,omitempty"`
	StagingPath    string       `json:"stagingPath,omitempty"`
	StagingBytes   int64        `json:"stagingBytes,omitempty"`
	StagingRows    int64        `json:"stagingRows,omitempty"`
	ConfirmedBytes int64        `json:"confirmedBytes,omitempty"`
	LastStageAt    time.Time    `json:"lastStageAt,omitempty"`
	Metrics        *UnitMetrics `json:"metrics,omitempty"`
	// KeyColumn is retained only as a tombstone: manifests planned by
	// pre-day-granularity versions carry sort-key band fields this version
	// can no longer reproduce, so a non-empty value marks the slice plan as
	// a legacy format that resume refuses to continue.
	KeyColumn   string    `json:"keyColumn,omitempty"`
	StartedAt   time.Time `json:"startedAt,omitempty"`
	CompletedAt time.Time `json:"completedAt,omitempty"`
}

type TableManifest struct {
	Digest    string          `json:"sha256"`
	Name      string          `json:"name"`
	CreateSQL string          `json:"createSql"`
	DataFile  string          `json:"dataFile"`
	Status    TableStatus     `json:"status"`
	Rows      int64           `json:"rows"`
	Bytes     int64           `json:"bytes"`
	Error     string          `json:"error,omitempty"`
	Slices    []SliceManifest `json:"slices,omitempty"`
	// Layout is "days" when this table's data was written as per-day files
	// (see DayLayout); it stays empty for the single-file layout. DateFiles
	// is the day→files mapping a restore filters on; for the legacy layout
	// it is empty and DataFile points at the whole-table file.
	Layout      string     `json:"layout,omitempty"`
	DateFiles   []DateFile `json:"dateFiles,omitempty"`
	StartedAt   time.Time  `json:"startedAt,omitempty"`
	CompletedAt time.Time  `json:"completedAt,omitempty"`
	// Staging / NAS commit bookkeeping for the single-file layout (slice-based
	// units carry the same fields on SliceManifest).
	Stage          string       `json:"stage,omitempty"`
	StagingPath    string       `json:"stagingPath,omitempty"`
	StagingBytes   int64        `json:"stagingBytes,omitempty"`
	StagingRows    int64        `json:"stagingRows,omitempty"`
	ConfirmedBytes int64        `json:"confirmedBytes,omitempty"`
	LastStageAt    time.Time    `json:"lastStageAt,omitempty"`
	Metrics        *UnitMetrics `json:"metrics,omitempty"`
}

// ExportGap records a unit that exhausted all automatic export attempts.
// Day stays the matching/clear/resume key for a unit ("" means the unsplit
// whole-table unit); RangeFrom/RangeTo are display-only bounds for an
// unsplit export that was configured with a date range.
type ExportGap struct {
	Table     string `json:"table"`
	Day       string `json:"day,omitempty"`
	RangeFrom string `json:"rangeFrom,omitempty"`
	RangeTo   string `json:"rangeTo,omitempty"`
	Reason    string `json:"reason"`
	Attempts  int    `json:"attempts"`
}

type BackupManifest struct {
	ExportConfig
	FileExtension string          `json:"fileExtension,omitempty"`
	Gaps          []ExportGap     `json:"gaps,omitempty"`
	Version       int             `json:"version"`
	ID            string          `json:"id"`
	CreatedAt     time.Time       `json:"createdAt"`
	UpdatedAt     time.Time       `json:"updatedAt"`
	Database      string          `json:"database"`
	Source        string          `json:"source"`
	Origin        string          `json:"origin,omitempty"`
	Destination   string          `json:"destination"`
	DateRange     *DateRange      `json:"dateRange,omitempty"`
	Split         *SplitConfig    `json:"split,omitempty"`
	Status        BackupStatus    `json:"status"`
	Tables        []TableManifest `json:"tables"`
	// Staged records that this backup targets a network share and routes each
	// unit through the local staging directory before copying to the target.
	Staged bool   `json:"staged,omitempty"`
	Error  string `json:"error,omitempty"`
}

func (m BackupManifest) Restorable() bool {
	if m.Status != BackupCompleted || len(m.Gaps) > 0 || len(m.Tables) == 0 {
		return false
	}
	for _, table := range m.Tables {
		if table.Status != TableCompleted || table.DataFile == "" || table.CreateSQL == "" {
			return false
		}
	}
	return true
}

type RestoreConflictPolicy string

const (
	ConflictStop RestoreConflictPolicy = "stop"
	ConflictSkip RestoreConflictPolicy = "skip"
)

// DayRange is a half-open day-label range [From, To) used to select per-day
// backup files at restore time. Like DateRange, bounds are UTC-midnight
// carriers of calendar-day labels; matching against a table's DateFiles is a
// string comparison on day labels, which are already stored in the date
// column's own timezone, so restore needs no timezone math.
type DayRange struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

func (r *DayRange) Enabled() bool {
	return r != nil && !r.From.IsZero() && !r.To.IsZero()
}

func (r *DayRange) Valid() error {
	switch {
	case r == nil:
		return nil
	case r.From.IsZero() || r.To.IsZero():
		return errors.New("恢复日期范围须包含起止日期")
	case !r.To.After(r.From):
		return errors.New("恢复结束日期须晚于开始日期")
	case !utcMidnight(r.From) || !utcMidnight(r.To):
		return errors.New("恢复起止时间须精确到日期（日期列所在时区的零点），不支持带时分秒的范围")
	}
	return nil
}

// CoversDay reports whether the YYYY-MM-DD day label falls inside [From, To).
func (r *DayRange) CoversDay(day string) bool {
	return r == nil || (day >= r.From.Format("2006-01-02") && day < r.To.Format("2006-01-02"))
}

// Days lists every calendar-day label in [From, To), day by day.
func (r *DayRange) Days() []string {
	if r == nil {
		return nil
	}
	var days []string
	for cur := r.From.UTC(); cur.Before(r.To.UTC()); cur = cur.AddDate(0, 0, 1) {
		days = append(days, cur.Format("2006-01-02"))
	}
	return days
}

type RestoreRequest struct {
	ID         string                `json:"id,omitempty"`
	BackupPath string                `json:"backupPath"`
	TargetDB   string                `json:"targetDatabase"`
	Policy     RestoreConflictPolicy `json:"policy"`
	// Dates optionally restricts the restore to backups' per-day files whose
	// day label lies in [From, To). Tables stored in the legacy single-file
	// layout ignore it (their file is the whole export).
	Dates *DayRange `json:"dates,omitempty"`
}

type RestoreStatus string

const (
	RestorePreflight RestoreStatus = "preflight"
	RestoreRunning   RestoreStatus = "running"
	RestorePaused    RestoreStatus = "paused"
	RestoreCompleted RestoreStatus = "completed"
	RestoreFailed    RestoreStatus = "failed"
)

type RestoreTable struct {
	BackupRows *int64      `json:"backupRows,string,omitempty"`
	TargetRows *int64      `json:"targetRows,string,omitempty"`
	CountError string      `json:"countError,omitempty"`
	UUID       string      `json:"uuid,omitempty"`
	Name       string      `json:"name"`
	Status     TableStatus `json:"status"`
	Skipped    bool        `json:"skipped,omitempty"`
	Error      string      `json:"error,omitempty"`
	// RestoredDates/SkippedDates report the actual day coverage for per-day
	// backups: RestoredDates are day labels whose files were read into the
	// target, SkippedDates are selected days that had no data file (or whose
	// selection was empty). They stay empty for whole-file restores.
	RestoredDates []string  `json:"restoredDates,omitempty"`
	SkippedDates  []string  `json:"skippedDates,omitempty"`
	StartedAt     time.Time `json:"startedAt,omitempty"`
	CompletedAt   time.Time `json:"completedAt,omitempty"`
}

type RestoreTask struct {
	Endpoint   string                `json:"endpoint"`
	Version    int                   `json:"version"`
	ID         string                `json:"id"`
	CreatedAt  time.Time             `json:"createdAt"`
	UpdatedAt  time.Time             `json:"updatedAt"`
	BackupPath string                `json:"backupPath"`
	TargetDB   string                `json:"targetDatabase"`
	Policy     RestoreConflictPolicy `json:"policy"`
	Status     RestoreStatus         `json:"status"`
	Tables     []RestoreTable        `json:"tables"`
	Conflicts  []string              `json:"conflicts,omitempty"`
	Restored   []string              `json:"restored,omitempty"`
	Skipped    []string              `json:"skipped,omitempty"`
	// Dates is the day-label range the task was asked to restore (from
	// RestoreRequest); nil means every stored day.
	Dates *DayRange `json:"dates,omitempty"`
	Error string    `json:"error,omitempty"`
}

type Schedule struct {
	ID        string        `json:"id"`
	Name      string        `json:"name"`
	Enabled   bool          `json:"enabled"`
	Hour      int           `json:"hour"`
	Minute    int           `json:"minute"`
	Backup    BackupRequest `json:"backup"`
	NextRun   time.Time     `json:"nextRun,omitempty"`
	LastRun   time.Time     `json:"lastRun,omitempty"`
	LastError string        `json:"lastError,omitempty"`
}

type TaskSummary struct {
	ID         string    `json:"id"`
	Kind       string    `json:"kind"`
	Status     string    `json:"status"`
	Progress   int       `json:"progress"`
	Message    string    `json:"message"`
	UpdatedAt  time.Time `json:"updatedAt"`
	Resumable  bool      `json:"resumable"`
	Restorable bool      `json:"restorable"`
	Path       string    `json:"path,omitempty"`
}
