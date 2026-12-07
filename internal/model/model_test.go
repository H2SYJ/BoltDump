package model

import (
	"testing"
	"time"
)

func utc(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }

// Adjacent windows must share exactly one boundary instant ([start, next)):
// a row exactly on a boundary belongs to exactly one slice, and the union of
// all windows covers [from, to) with no gap.
func TestSliceWindowsPartition(t *testing.T) {
	from := utc(2026, 1, 1)
	to := utc(2026, 1, 4) // exactly three days
	windows := mustWindows(t, from, to, 24, time.UTC)
	if len(windows) != 3 {
		t.Fatalf("expected 3 daily windows, got %d", len(windows))
	}
	if !windows[0][0].Equal(from) || !windows[len(windows)-1][1].Equal(to) {
		t.Fatalf("windows do not cover [from, to): %+v", windows)
	}
	for i := 1; i < len(windows); i++ {
		if !windows[i-1][1].Equal(windows[i][0]) {
			t.Fatalf("gap or overlap between window %d and %d: %+v", i-1, i, windows)
		}
	}
	for _, w := range windows {
		if !w[1].After(w[0]) {
			t.Fatalf("empty or inverted window: %+v", w)
		}
		// 24-hour slices must start at a UTC midnight.
		if w[0].Hour() != 0 || w[0].Minute() != 0 || w[0].Second() != 0 {
			t.Fatalf("day slice not aligned to UTC midnight: %+v", w[0])
		}
	}
}

func TestSliceWindowsPartialLastSlice(t *testing.T) {
	windows := mustWindows(t, utc(2026, 1, 1), utc(2026, 1, 3).Add(12*time.Hour), 24, time.UTC)
	if len(windows) != 3 {
		t.Fatalf("expected 3 windows, got %d", len(windows))
	}
	last := windows[len(windows)-1]
	if !last[1].Equal(utc(2026, 1, 3).Add(12 * time.Hour)) {
		t.Fatalf("last window must end exactly at the range end: %+v", last)
	}
}

// Day alignment is anchored at UTC midnight even when the range start is not.
func TestSliceWindowsAlignsToMidnight(t *testing.T) {
	from := utc(2026, 1, 1).Add(6 * time.Hour)
	windows := mustWindows(t, from, utc(2026, 1, 4), 24, time.UTC)
	if len(windows) < 2 {
		t.Fatalf("expected multiple windows, got %+v", windows)
	}
	if !windows[0][0].Equal(from) {
		t.Fatalf("first window must start at the range start: %+v", windows[0])
	}
	if windows[0][1].Hour() != 0 {
		t.Fatalf("first window must end at the next UTC midnight: %+v", windows[0])
	}
}

func TestResolveSplitDefaults(t *testing.T) {
	dr := &DateRange{Column: "created", From: utc(2026, 1, 1), To: utc(2026, 1, 2)}
	cfg := ResolveSplit(nil, dr)
	if !cfg.Enabled || cfg.SliceHours != DefaultSliceHours || cfg.Concurrency != DefaultSliceConcurrent {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	// Explicit user intent wins; zero fields still get defaults.
	explicit := &SplitConfig{Enabled: false}
	cfg = ResolveSplit(explicit, dr)
	if cfg.Enabled || cfg.SliceHours != DefaultSliceHours || cfg.Concurrency != DefaultSliceConcurrent {
		t.Fatalf("explicit off not respected: %+v", cfg)
	}
	// No date range: splitting never applies.
	if ResolveSplit(nil, nil).Enabled {
		t.Fatal("splitting must stay off without a date range")
	}
}

func TestSplitConfigValidation(t *testing.T) {
	valid := SplitConfig{Enabled: true, SliceHours: 24, Concurrency: 2}
	if err := valid.Valid(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []SplitConfig{
		{Enabled: true, SliceHours: 0, Concurrency: 2},
		{Enabled: true, SliceHours: 24, Concurrency: 0},
		{Enabled: true, SliceHours: 24, Concurrency: MaxSliceConcurrent + 1},
	} {
		if err := bad.Valid(); err == nil {
			t.Fatalf("expected rejection of %+v", bad)
		}
	}
}

// Midnight-aligned ranges validate; anything carrying a time-of-day is
// rejected so it can never silently export the wrong rows.
func TestDateRangeValid(t *testing.T) {
	good := &DateRange{Column: "created", From: utc(2026, 1, 1), To: utc(2026, 1, 2)}
	if err := good.Valid(); err != nil {
		t.Fatal(err)
	}
	// A non-UTC location at UTC midnight is still UTC midnight.
	cet := time.FixedZone("CET", 3600)
	shifted := &DateRange{Column: "created", From: utc(2026, 1, 1).In(cet), To: utc(2026, 1, 2).In(cet)}
	if err := shifted.Valid(); err != nil {
		t.Fatalf("same instant in another zone must stay valid: %v", err)
	}
	for name, bad := range map[string]*DateRange{
		"nil":          nil,
		"no column":    {From: utc(2026, 1, 1), To: utc(2026, 1, 2)},
		"zero bounds":  {Column: "created"},
		"inverted":     {Column: "created", From: utc(2026, 1, 2), To: utc(2026, 1, 1)},
		"from 06:00":   {Column: "created", From: utc(2026, 1, 1).Add(6 * time.Hour), To: utc(2026, 1, 4)},
		"to 06:00":     {Column: "created", From: utc(2026, 1, 1), To: utc(2026, 1, 4).Add(6 * time.Hour)},
		"seconds":      {Column: "created", From: utc(2026, 1, 1), To: utc(2026, 1, 4).Add(time.Second)},
		"non-utc noon": {Column: "created", From: utc(2026, 1, 1).Add(12 * time.Hour).In(cet), To: utc(2026, 1, 2)},
	} {
		if err := bad.Valid(); err == nil {
			t.Fatalf("%s: expected rejection", name)
		}
	}
}

func TestNormalizeLegacy(t *testing.T) {
	// UTC-midnight ranges are already valid: normalization is a no-op —
	// new rules (rejected unless midnight-aligned) are never widened.
	valid := &DateRange{Column: "created", From: utc(2026, 1, 1), To: utc(2026, 1, 4)}
	valid.NormalizeLegacy()
	if !valid.From.Equal(utc(2026, 1, 1)) || !valid.To.Equal(utc(2026, 1, 4)) {
		t.Fatalf("valid range must be untouched: %+v", valid)
	}
	// Legacy time-of-day ranges are widened by the worst-offset expansion:
	// from = floor(stored − 14h), to = ceil(stored + 12h). ClickHouse read
	// the legacy zone-less literals in the column zone, so the effective
	// instant of a bound is stored − Z with Z ∈ [−12h, +14h]; the expansion
	// provably contains every zone's effective window.
	legacy := &DateRange{Column: "created", From: utc(2026, 1, 1).Add(6 * time.Hour), To: utc(2026, 1, 4).Add(18 * time.Hour)}
	legacy.NormalizeLegacy()
	if err := legacy.Valid(); err != nil {
		t.Fatalf("normalized range must pass validation: %v", err)
	}
	// floor(01-01T06:00 − 14h) = floor(12-31T16:00) = 12-31;
	// ceil(01-04T18:00 + 12h) = ceil(01-05T06:00) = 01-06.
	if !legacy.From.Equal(time.Date(2025, 12, 31, 0, 0, 0, 0, time.UTC)) || !legacy.To.Equal(utc(2026, 1, 6)) {
		t.Fatalf("expected worst-offset superset [12-31, 01-06), got [%v, %v)", legacy.From, legacy.To)
	}
	// Zone-coverage proof for every plausible offset: the effective
	// from/to of the ORIGINAL range in zone Z is covered for all
	// Z ∈ [−12h, +14h].
	origFrom := utc(2026, 1, 1).Add(6 * time.Hour)
	origTo := utc(2026, 1, 4).Add(18 * time.Hour)
	for offset := -12; offset <= 14; offset++ {
		z := time.Duration(offset) * time.Hour
		effFrom := origFrom.Add(-z)
		effTo := origTo.Add(-z)
		if effFrom.Before(legacy.From) {
			t.Fatalf("offset %+dh: effective from %v not covered by %v", offset, effFrom, legacy.From)
		}
		if !effTo.Before(legacy.To) && !effTo.Equal(legacy.To) {
			t.Fatalf("offset %+dh: effective to %v not covered by %v", offset, effTo, legacy.To)
		}
	}
	// The normalized output is midnight-aligned, so re-normalizing is a
	// no-op even though the expansion itself is not idempotent.
	again := *legacy
	again.NormalizeLegacy()
	if !again.From.Equal(legacy.From) || !again.To.Equal(legacy.To) {
		t.Fatal("normalization must be stable once midnight-aligned")
	}
	// A local-midnight range in a non-UTC zone is not a UTC midnight; its
	// worst-offset expansion still covers every zone's effective window.
	local := time.FixedZone("UTC+8", 8*3600)
	zoned := &DateRange{
		Column: "created",
		From:   time.Date(2026, 1, 1, 0, 0, 0, 0, local), // 2025-12-31T16:00Z
		To:     time.Date(2026, 1, 3, 0, 0, 0, 0, local), // 2026-01-02T16:00Z
	}
	zoned.NormalizeLegacy()
	if err := zoned.Valid(); err != nil {
		t.Fatalf("normalized local-midnight range must pass validation: %v", err)
	}
	// floor(2025-12-31T16:00Z − 14h) = floor(12-31T02:00) = 12-31;
	// ceil(2026-01-02T16:00Z + 12h) = ceil(01-03T04:00) = 01-04.
	wantFrom := time.Date(2025, 12, 31, 0, 0, 0, 0, time.UTC)
	wantTo := time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)
	if !zoned.From.Equal(wantFrom) || !zoned.To.Equal(wantTo) {
		t.Fatalf("expected [%v, %v), got [%v, %v)", wantFrom, wantTo, zoned.From, zoned.To)
	}
	// Same-day degenerate ranges widen to whole days and stay ordered.
	tiny := &DateRange{Column: "created", From: utc(2026, 1, 1).Add(6 * time.Hour), To: utc(2026, 1, 1).Add(18 * time.Hour)}
	tiny.NormalizeLegacy()
	if err := tiny.Valid(); err != nil {
		t.Fatalf("collapsed range must stay valid: %v", err)
	}
	if !tiny.From.Before(tiny.To) {
		t.Fatalf("widened range must stay ordered: [%v, %v)", tiny.From, tiny.To)
	}
	// Disabled or incomplete ranges are left alone.
	empty := &DateRange{}
	empty.NormalizeLegacy()
	if empty.Column != "" || !empty.From.IsZero() {
		t.Fatalf("disabled range must be untouched: %+v", empty)
	}
}
