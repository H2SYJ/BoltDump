//go:build windows

package app

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/model"
)

// New schedules must not persist a date range that fails the zero-aligned
// contract — only the UI's date-only input (UTC midnight) is accepted, so
// an API caller cannot smuggle a sub-day range into the scheduler.
func TestScheduleSaveRejectsNonMidnightRange(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("APPDATA", dir)
	a, e := New()
	if e != nil {
		t.Fatal(e)
	}
	destination := filepath.Join(dir, "out")
	if runtime := os.Getenv("GOOS"); runtime == "windows" {
		destination = dir + `\out`
	}
	post := func(from, to time.Time) int {
		schedules := []model.Schedule{{
			ID: "s1", Enabled: true, Hour: 3, Minute: 30,
			Backup: model.BackupRequest{
				Database: "default", Destination: destination,
				DateRange: &model.DateRange{Column: "created", From: from, To: to},
			},
		}}
		body, _ := json.Marshal(schedules)
		req := httptest.NewRequest("POST", "/api/schedules", strings.NewReader(string(body)))
		w := httptest.NewRecorder()
		a.api(w, req)
		return w.Code
	}
	midnight := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if code := post(midnight.Add(6*time.Hour), midnight.AddDate(0, 0, 3)); code == 200 {
		t.Fatal("non-midnight from must be rejected")
	}
	if code := post(midnight, midnight.AddDate(0, 0, 3).Add(time.Hour)); code == 200 {
		t.Fatal("non-midnight to must be rejected")
	}
	if code := post(midnight, midnight.AddDate(0, 0, 3)); code != 200 {
		t.Fatalf("midnight-aligned range must be accepted, got %d", code)
	}
	// The rejected rules must never have been persisted: the accepted save
	// holds exactly one schedule.
	cfg := a.config()
	if len(cfg.Schedules) != 1 {
		t.Fatalf("exactly one schedule must be persisted, got %d", len(cfg.Schedules))
	}
}

// A persisted legacy schedule carrying time-of-day bounds (written by a
// pre-upgrade build) must normalize to the minimal UTC-midnight superset
// of its original interval — the pre-upgrade exporter used precise-instant
// literals, so compatibility means never exporting fewer rows than before.
// Pass validation and execute instead of failing.
func TestLegacyScheduleRangeNormalizesWithoutFailure(t *testing.T) {
	legacy := &model.DateRange{
		Column: "created",
		From:   time.Date(2026, 1, 1, 6, 0, 0, 0, time.UTC),
		To:     time.Date(2026, 1, 4, 18, 30, 0, 0, time.UTC),
	}
	if err := legacy.Valid(); err == nil {
		t.Fatal("fixture must start invalid (pre-upgrade shape)")
	}
	legacy.NormalizeLegacy()
	if err := legacy.Valid(); err != nil {
		t.Fatalf("normalized legacy range must validate: %v", err)
	}
	wantFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	wantTo := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC) // to = 01-04T18:30 ceils to 01-05
	if !legacy.From.Equal(wantFrom) || !legacy.To.Equal(wantTo) {
		t.Fatalf("legacy range must cover its original interval as a minimal superset [%v, %v), got [%v, %v)", wantFrom, wantTo, legacy.From, legacy.To)
	}
	// Coverage proof: the original end instant 01-04T18:30 must be inside.
	if legacy.To.Before(time.Date(2026, 1, 4, 18, 30, 0, 0, time.UTC)) {
		t.Fatal("normalized range must not drop any covered instant")
	}
}
