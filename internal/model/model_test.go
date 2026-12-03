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
	windows := SliceWindows(from, to, 24)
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
	windows := SliceWindows(utc(2026, 1, 1), utc(2026, 1, 3).Add(12*time.Hour), 24)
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
	windows := SliceWindows(from, utc(2026, 1, 4), 24)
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
	// UTC-midnight ranges are already valid: normalization is a no-op.
	valid := &DateRange{Column: "created", From: utc(2026, 1, 1), To: utc(2026, 1, 4)}
	valid.NormalizeLegacy()
	if !valid.From.Equal(utc(2026, 1, 1)) || !valid.To.Equal(utc(2026, 1, 4)) {
		t.Fatalf("valid range must be untouched: %+v", valid)
	}
	// The pre-upgrade exporter used precise-instant UTC literals, so the
	// normalized range must be the minimal midnight-aligned superset:
	// from floors down, to ceils up. Every instant of the original range
	// stays covered — a backup tool never silently exports fewer rows.
	legacy := &DateRange{Column: "created", From: utc(2026, 1, 1).Add(6 * time.Hour), To: utc(2026, 1, 4).Add(18 * time.Hour)}
	legacy.NormalizeLegacy()
	if err := legacy.Valid(); err != nil {
		t.Fatalf("normalized range must pass validation: %v", err)
	}
	if !legacy.From.Equal(utc(2026, 1, 1)) || !legacy.To.Equal(utc(2026, 1, 5)) {
		t.Fatalf("expected minimal superset [01-01, 01-05), got [%v, %v)", legacy.From, legacy.To)
	}
	// Superset proof: every original instant lies within the result.
	if legacy.From.After(utc(2026, 1, 1).Add(6*time.Hour)) || legacy.To.Before(utc(2026, 1, 4).Add(18*time.Hour)) {
		t.Fatal("normalized range must cover the original interval exactly")
	}
	// A `to` already on midnight stays exactly there (ceil of a midnight
	// is itself — no gratuitous extra day).
	exact := &DateRange{Column: "created", From: utc(2026, 1, 1).Add(3 * time.Hour), To: utc(2026, 1, 4)}
	exact.NormalizeLegacy()
	if !exact.To.Equal(utc(2026, 1, 4)) {
		t.Fatalf("midnight to must not extend: %v", exact.To)
	}
	if !exact.From.Equal(utc(2026, 1, 1)) {
		t.Fatalf("from must floor: %v", exact.From)
	}
	// A local-midnight range in a non-UTC zone is not a UTC midnight: its
	// bounds fall at 16:00 UTC of the previous days, so flooring/ceiling
	// in UTC covers those instants and their neighbours.
	local := time.FixedZone("UTC+8", 8*3600)
	zoned := &DateRange{
		Column: "created",
		From:   time.Date(2026, 1, 1, 0, 0, 0, 0, local),  // 2025-12-31T16:00Z
		To:     time.Date(2026, 1, 3, 0, 0, 0, 0, local),  // 2026-01-02T16:00Z
	}
	zoned.NormalizeLegacy()
	if err := zoned.Valid(); err != nil {
		t.Fatalf("normalized local-midnight range must pass validation: %v", err)
	}
	wantFrom := time.Date(2025, 12, 31, 0, 0, 0, 0, time.UTC)
	wantTo := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
	if !zoned.From.Equal(wantFrom) || !zoned.To.Equal(wantTo) {
		t.Fatalf("expected [%v, %v), got [%v, %v)", wantFrom, wantTo, zoned.From, zoned.To)
	}
	// Coverage: the original UTC instants are inside the result.
	if zoned.From.After(time.Date(2025, 12, 31, 16, 0, 0, 0, time.UTC)) || zoned.To.Before(time.Date(2026, 1, 2, 16, 0, 0, 0, time.UTC)) {
		t.Fatal("local-midnight normalization must cover the original instants")
	}
	// A sub-day legacy range collapses onto one day and widens to that
	// full day (ceil strictly after floor whenever from < to).
	tiny := &DateRange{Column: "created", From: utc(2026, 1, 1).Add(6 * time.Hour), To: utc(2026, 1, 1).Add(18 * time.Hour)}
	tiny.NormalizeLegacy()
	if err := tiny.Valid(); err != nil {
		t.Fatalf("collapsed range must stay valid: %v", err)
	}
	if !tiny.From.Equal(utc(2026, 1, 1)) || !tiny.To.Equal(utc(2026, 1, 2)) {
		t.Fatalf("collapsed range must widen to its day: [%v, %v)", tiny.From, tiny.To)
	}
	// Idempotence: normalizing twice changes nothing.
	again := tiny
	again.NormalizeLegacy()
	if !again.From.Equal(utc(2026, 1, 1)) || !again.To.Equal(utc(2026, 1, 2)) {
		t.Fatalf("normalization must be idempotent: [%v, %v)", again.From, again.To)
	}
	// Disabled or incomplete ranges are left alone.
	empty := &DateRange{}
	empty.NormalizeLegacy()
	if empty.Column != "" || !empty.From.IsZero() {
		t.Fatalf("disabled range must be untouched: %+v", empty)
	}
}
