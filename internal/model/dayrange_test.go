package model

import (
	"testing"
	"time"
)

// Day windows follow the date column's own timezone: a UI range of
// 2026-01-01..2026-01-04 on an Asia/Shanghai column is three Shanghai days,
// starting at Shanghai midnight — not at UTC midnight.
func TestSliceWindowsLocalMidnight(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	windows := SliceWindows(utc(2026, 1, 1), utc(2026, 1, 4), 24, shanghai)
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
	windows := SliceWindows(utc(2026, 3, 7), utc(2026, 3, 10), 24, ny)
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
