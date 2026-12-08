package model

import (
	"context"
	"errors"
	"testing"
	"time"
)

// mustWindows wraps SliceWindows for tests that expect planning to succeed.
func mustWindows(t *testing.T, from, to time.Time, hours int, loc *time.Location) [][2]time.Time {
	t.Helper()
	windows, err := SliceWindows(context.Background(), from, to, hours, loc)
	if err != nil {
		t.Fatalf("SliceWindows: %v", err)
	}
	return windows
}

// Day windows follow the date column's own timezone: a UI range of
// 2026-01-01..2026-01-04 on an Asia/Shanghai column is three Shanghai days,
// starting at Shanghai midnight — not at UTC midnight.
func TestSliceWindowsLocalMidnight(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	windows := mustWindows(t, utc(2026, 1, 1), utc(2026, 1, 4), 24, shanghai)
	if len(windows) != 3 {
		t.Fatalf("expected 3 local-day windows, got %d", len(windows))
	}
	wantStart := time.Date(2026, 1, 1, 0, 0, 0, 0, shanghai)
	if !windows[0][0].Equal(wantStart) {
		t.Fatalf("first window must start at local midnight %v, got %v", wantStart, windows[0][0])
	}
	for i, w := range windows {
		local := w[0].In(shanghai)
		if local.Hour() != 0 || local.Minute() != 0 || local.Second() != 0 {
			t.Fatalf("window %d does not start at local midnight: %v", i, local)
		}
	}
	if !windows[len(windows)-1][1].Equal(time.Date(2026, 1, 4, 0, 0, 0, 0, shanghai)) {
		t.Fatalf("windows must end at the local end bound, got %v", windows[len(windows)-1][1])
	}
}

// A 24-hour slice steps by calendar day, so a DST transition keeps day
// boundaries at local midnight instead of drifting by an hour.
func TestSliceWindowsKeepsDSTDays(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	windows := mustWindows(t, utc(2026, 3, 7), utc(2026, 3, 10), 24, ny)
	if len(windows) != 3 {
		t.Fatalf("expected 3 windows across the DST switch, got %d", len(windows))
	}
	for i, w := range windows {
		local := w[0].In(ny)
		if local.Hour() != 0 || local.Minute() != 0 {
			t.Fatalf("window %d drifted off local midnight: %v", i, local)
		}
	}
	// 2026-03-08 loses an hour: that window is 23h long, not 24h.
	if got := windows[1][1].Sub(windows[1][0]); got != 23*time.Hour {
		t.Fatalf("expected a 23h window across the spring-forward, got %v", got)
	}
}

// LocalBounds maps the UI's UTC day labels onto the column zone's midnight
// instants.
func TestDateRangeLocalBounds(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	dr := &DateRange{Column: "created", From: utc(2026, 1, 1), To: utc(2026, 1, 4)}
	from, to := dr.LocalBounds(shanghai)
	if want := time.Date(2025, 12, 31, 16, 0, 0, 0, time.UTC); !from.Equal(want) {
		t.Fatalf("expected from %v, got %v", want, from)
	}
	if want := time.Date(2026, 1, 3, 16, 0, 0, 0, time.UTC); !to.Equal(want) {
		t.Fatalf("expected to %v, got %v", want, to)
	}
}

func TestDayRangeValid(t *testing.T) {
	if err := (*DayRange)(nil).Valid(); err != nil {
		t.Fatalf("nil range must be valid (no filter): %v", err)
	}
	good := &DayRange{From: utc(2026, 1, 1), To: utc(2026, 1, 4)}
	if err := good.Valid(); err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string]*DayRange{
		"zero":        {},
		"inverted":    {From: utc(2026, 1, 4), To: utc(2026, 1, 1)},
		"empty":       {From: utc(2026, 1, 1), To: utc(2026, 1, 1)},
		"time of day": {From: utc(2026, 1, 1).Add(time.Hour), To: utc(2026, 1, 4)},
	} {
		if err := bad.Valid(); err == nil {
			t.Fatalf("%s: expected rejection", name)
		}
	}
}

func TestDayRangeCoversDay(t *testing.T) {
	r := &DayRange{From: utc(2026, 1, 2), To: utc(2026, 1, 4)}
	for day, want := range map[string]bool{
		"2026-01-01": false,
		"2026-01-02": true,
		"2026-01-03": true,
		"2026-01-04": false, // half-open end
	} {
		if got := r.CoversDay(day); got != want {
			t.Fatalf("CoversDay(%s) = %v, want %v", day, got, want)
		}
	}
	if !(*DayRange)(nil).CoversDay("2026-01-02") {
		t.Fatal("a nil range must cover every day")
	}
	days := r.Days()
	if len(days) != 2 || days[0] != "2026-01-02" || days[1] != "2026-01-03" {
		t.Fatalf("unexpected day list: %v", days)
	}
}

// Sao Paulo skipped its local midnight at the 2018-11-04 spring forward
// (the clock jumped from 23:59:59 on the 3rd to 01:00:00 on the 4th), so
// time.Date normalizes the nonexistent 00:00 to 23:00 on the 3rd. Feeding
// that earlier instant back as the next bound stalled the planner
// forever. Day bounds must resolve to each day's first surviving instant,
// which keeps every window strictly advancing.
func TestSliceWindowsSkippedMidnightDay(t *testing.T) {
	sp, err := time.LoadLocation("America/Sao_Paulo")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	windows := mustWindows(t, utc(2018, 11, 4), utc(2018, 11, 7), 24, sp)
	if len(windows) != 3 {
		t.Fatalf("expected 3 windows, got %d", len(windows))
	}
	for i := 1; i < len(windows); i++ {
		if !windows[i-1][1].Equal(windows[i][0]) {
			t.Fatalf("gap or overlap between window %d and %d: %+v", i-1, i, windows)
		}
		if !windows[i][0].After(windows[i-1][0]) {
			t.Fatalf("windows must strictly advance: %+v", windows)
		}
	}
	// 2018-11-04 has only 23 local hours: it opens at its first valid
	// instant (01:00 = 03:00 UTC). Anchoring at 01:00 — not the normalized
	// 23:00 — keeps late-2018-11-03 rows out of the window.
	want := time.Date(2018, 11, 4, 1, 0, 0, 0, sp)
	if !windows[0][0].Equal(want) {
		t.Fatalf("skipped-midnight day must open at its first valid instant %v, got %v", want, windows[0][0])
	}
	if got := windows[0][1].Sub(windows[0][0]); got != 23*time.Hour {
		t.Fatalf("skipped-midnight day must be a 23h window, got %v", got)
	}
	prevDayLate := time.Date(2018, 11, 3, 23, 59, 0, 0, sp)
	if !prevDayLate.Before(windows[0][0]) {
		t.Fatalf("a row stamped 2018-11-03 23:59 local must sit before the first window, bound %v", windows[0][0])
	}
	if !windows[len(windows)-1][1].Equal(time.Date(2018, 11, 7, 0, 0, 0, 0, sp)) {
		t.Fatalf("last window must end at the local end bound, got %v", windows[len(windows)-1][1])
	}
}

// A cancelled context aborts slice planning instead of spinning the window
// loop on a pathological calendar.
func TestSliceWindowsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := SliceWindows(ctx, utc(2026, 1, 1), utc(2026, 3, 1), 24, time.UTC); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// LocalBounds shares the same day-bound semantics as SliceWindows: a day
// whose midnight does not exist starts at its first valid instant, so the
// exported query literals and the slice plan agree.
func TestDateRangeLocalBoundsSkippedMidnightDay(t *testing.T) {
	sp, err := time.LoadLocation("America/Sao_Paulo")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	from, to := (&DateRange{From: utc(2018, 11, 4), To: utc(2018, 11, 7)}).LocalBounds(sp)
	if want := time.Date(2018, 11, 4, 3, 0, 0, 0, time.UTC); !from.Equal(want) {
		t.Fatalf("expected from %v, got %v", want, from)
	}
	if want := time.Date(2018, 11, 7, 2, 0, 0, 0, time.UTC); !to.Equal(want) {
		t.Fatalf("expected to %v, got %v", want, to)
	}
}
