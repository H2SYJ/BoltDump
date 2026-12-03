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
// pre-upgrade build) normalizes into a zone-independent worst-offset
// superset: the legacy zone-less literals were interpreted in the column
// zone, so compatibility means covering the effective instant window of
// every possible column zone, not merely the stored UTC interval.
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
	wantFrom := time.Date(2025, 12, 31, 0, 0, 0, 0, time.UTC) // floor(06:00 − 14h) = floor(prev-day 16:00)
	wantTo := time.Date(2026, 1, 6, 0, 0, 0, 0, time.UTC)     // ceil(18:30 + 12h) = ceil(next-day 06:30)
	if !legacy.From.Equal(wantFrom) || !legacy.To.Equal(wantTo) {
		t.Fatalf("legacy range must widen to the worst-offset superset [%v, %v), got [%v, %v)", wantFrom, wantTo, legacy.From, legacy.To)
	}
}

// Untriggered or disabled legacy rules must not block saving new rules:
// normalization happens at load time, so the in-memory rules served back
// to the client are already midnight-aligned, and a save submitted before
// any legacy rule ever fired still validates.
func TestUntriggeredLegacyRulesDoNotBlockSaving(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("APPDATA", dir)
	destination := dir + `\out`
	cfgdir := filepath.Join(dir, "BoltDump")
	if err := os.MkdirAll(cfgdir, 0o755); err != nil {
		t.Fatal(err)
	}
	legacyRange := map[string]any{"column": "created", "from": "2026-01-01T06:00:00Z", "to": "2026-01-04T18:30:00Z"}
	seed := map[string]any{
		"schedules": []map[string]any{
			{"id": "legacy-disabled", "name": "old disabled", "enabled": false, "hour": 3, "minute": 30,
				"backup": map[string]any{"database": "default", "destination": destination, "dateRange": legacyRange}},
			{"id": "legacy-enabled", "name": "old enabled", "enabled": true, "hour": 3, "minute": 30,
				"backup": map[string]any{"database": "default", "destination": destination, "dateRange": legacyRange}},
		},
	}
	raw, _ := json.Marshal(seed)
	if err := os.WriteFile(filepath.Join(cfgdir, "config.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	a, e := New()
	if e != nil {
		t.Fatal(e)
	}
	// The loaded in-memory rules must already be midnight-aligned —
	// including the DISABLED one that can never fire.
	cfg := a.config()
	if len(cfg.Schedules) != 2 {
		t.Fatalf("expected 2 seeded schedules, got %d", len(cfg.Schedules))
	}
	for _, s := range cfg.Schedules {
		if err := s.Backup.DateRange.Valid(); err != nil {
			t.Fatalf("rule %s must be normalized at load time: %v", s.ID, err)
		}
	}
	// Saving the loaded rules unchanged (what the dashboard does when any
	// rule is edited) must succeed without waiting for a fire.
	body, _ := json.Marshal(cfg.Schedules)
	req := httptest.NewRequest("POST", "/api/schedules", strings.NewReader(string(body)))
	w := httptest.NewRecorder()
	a.api(w, req)
	if w.Code != 200 {
		t.Fatalf("re-saving normalized legacy rules must succeed, got %d: %s", w.Code, w.Body.String())
	}
	// Adding a brand-new midnight-aligned rule alongside must succeed.
	midnight := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	withNew := append(append([]model.Schedule{}, cfg.Schedules...), model.Schedule{
		ID: "new-rule", Enabled: true, Hour: 4, Minute: 0,
		Backup: model.BackupRequest{Database: "default", Destination: destination,
			DateRange: &model.DateRange{Column: "created", From: midnight, To: midnight.AddDate(0, 0, 2)}},
	})
	body, _ = json.Marshal(withNew)
	req = httptest.NewRequest("POST", "/api/schedules", strings.NewReader(string(body)))
	w = httptest.NewRecorder()
	a.api(w, req)
	if w.Code != 200 {
		t.Fatalf("adding a valid rule beside legacy rules must succeed, got %d: %s", w.Code, w.Body.String())
	}
	if got := len(a.config().Schedules); got != 3 {
		t.Fatalf("the new rule must be persisted, got %d schedules", got)
	}
	// Toggling a rule (enabled flip) must save as well.
	flipped := append([]model.Schedule{}, withNew...)
	flipped[0].Enabled = !flipped[0].Enabled
	body, _ = json.Marshal(flipped)
	req = httptest.NewRequest("POST", "/api/schedules", strings.NewReader(string(body)))
	w = httptest.NewRecorder()
	a.api(w, req)
	if w.Code != 200 {
		t.Fatalf("toggling a rule beside legacy rules must succeed, got %d: %s", w.Code, w.Body.String())
	}
	// A genuinely new non-midnight range must still be rejected.
	bad := append(append([]model.Schedule{}, cfg.Schedules...), model.Schedule{
		ID: "bad-rule", Enabled: true, Hour: 4, Minute: 0,
		Backup: model.BackupRequest{Database: "default", Destination: destination,
			DateRange: &model.DateRange{Column: "created", From: midnight.Add(6 * time.Hour), To: midnight.AddDate(0, 0, 2)}},
	})
	body, _ = json.Marshal(bad)
	req = httptest.NewRequest("POST", "/api/schedules", strings.NewReader(string(body)))
	w = httptest.NewRecorder()
	a.api(w, req)
	if w.Code == 200 {
		t.Fatal("a new non-midnight range must still be rejected")
	}
}
