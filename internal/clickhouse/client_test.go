package clickhouse

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/model"
)

// A partial diagnostic must never masquerade as the complete server reason.
func TestIncompleteDiagnostic(t *testing.T) {
	for _, tc := range []struct {
		name           string
		size, declared int
		want           string
	}{
		{"interrupted", 10, 50, "错误正文未完整接收"},
		{"oversize", 8<<20 + 1, 8<<20 + 1, "超过 8 MiB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", fmt.Sprint(tc.declared))
				w.WriteHeader(503)
				fmt.Fprint(w, strings.Repeat("z", tc.size))
			}))
			defer srv.Close()
			client, err := NewClient(Config{URL: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.ListTables(context.Background(), "qa")
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "zz") {
				t.Fatalf("expected explicit diagnostic failure, got %v", err)
			}
		})
	}
}

// System-level parameters (never user-configured ones) are dropped once and
// retried; the fallback's outcome is authoritative and later requests never
// resend the rejected key.
func TestUnknownSettingAutoRetry(t *testing.T) {
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		queries = append(queries, q.Encode())
		if q.Get("session_timezone") != "" {
			w.WriteHeader(404)
			fmt.Fprint(w, "Code: 115. DB::Exception: Unknown setting session_timezone (UNKNOWN_SETTING)")
			return
		}
		fmt.Fprint(w, `{"name":"t1"}`+"\n")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL, SystemParams: []Param{{Key: "session_timezone", Value: "UTC"}}, Params: []Param{{Key: "max_threads", Value: "4"}}})
	if err != nil {
		t.Fatal(err)
	}
	tables, err := client.ListTables(context.Background(), "qa")
	if err != nil || len(tables) != 1 {
		t.Fatalf("expected fallback success, got %v %v", tables, err)
	}
	if len(queries) != 2 {
		t.Fatalf("expected exactly one retry, got %d requests", len(queries))
	}
	if !strings.Contains(queries[0], "session_timezone=UTC") || strings.Contains(queries[1], "session_timezone") {
		t.Fatalf("rejected key not dropped on retry: %v", queries)
	}
	if !strings.Contains(queries[1], "max_threads=4") {
		t.Fatalf("healthy parameter missing on retry: %v", queries)
	}
	// The exclusion is learned: later requests must not cost another failure.
	if _, err := client.ListTables(context.Background(), "qa"); err != nil {
		t.Fatal(err)
	}
	if len(queries) != 3 || strings.Contains(queries[2], "session_timezone") {
		t.Fatalf("exclusion not learned: %v", queries)
	}
}

// A server rejection that cannot be healed by dropping a connection parameter
// reaches the user verbatim, parameter values redacted.
func TestUnknownSettingVerbatim(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
		fmt.Fprint(w, "Code: 115. DB::Exception: Unknown setting server_side_key; token=qa_secret_value")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL, Params: []Param{{Key: "token_param", Value: "qa_secret_value"}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ListTables(context.Background(), "qa")
	if err == nil {
		t.Fatal("expected failure")
	}
	msg := err.Error()
	if !strings.Contains(msg, "Unknown setting server_side_key") {
		t.Fatalf("server diagnostic not verbatim: %q", msg)
	}
	if strings.Contains(msg, "qa_secret_value") {
		t.Fatalf("parameter value leaked into diagnostic: %q", msg)
	}
}

// User-configured parameters are explicit intent: a server rejection is never
// healed silently — no retry happens and the verbatim error reaches the user,
// even when the rejected key is one of the configured parameters.
func TestUserParamNeverAutoStripped(t *testing.T) {
	attempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		w.WriteHeader(404)
		fmt.Fprint(w, "Code: 115. DB::Exception: Unknown setting session_timezone (UNKNOWN_SETTING)")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL, Params: []Param{{Key: "session_timezone", Value: "UTC"}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ListTables(context.Background(), "qa")
	if err == nil {
		t.Fatal("expected the rejection to reach the user")
	}
	if !strings.Contains(err.Error(), "Unknown setting session_timezone") {
		t.Fatalf("error not verbatim: %q", err)
	}
	if attempts != 1 {
		t.Fatalf("user parameter silently retried: %d attempts", attempts)
	}
}

// Without any configured parameters the wire carries only structural keys.
func TestNoDefaultParams(t *testing.T) {
	var raw string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw = r.URL.RawQuery
		fmt.Fprint(w, `{"name":"t1"}`+"\n")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListTables(context.Background(), "qa"); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(raw, "session_timezone") {
		t.Fatalf("built-in default parameter still sent: %s", raw)
	}
	if !strings.Contains(raw, "wait_end_of_query=1") {
		t.Fatalf("structural key missing: %s", raw)
	}
}

// Configured parameters ride on the request; structural keys win conflicts.
func TestParamInjection(t *testing.T) {
	var raw string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw = r.URL.RawQuery
		fmt.Fprint(w, `{"name":"t1"}`+"\n")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL, Params: []Param{{Key: "max_execution_time", Value: "60"}, {Key: "  spaced  ", Value: "v"}, {Key: "wait_end_of_query", Value: "0"}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListTables(context.Background(), "qa"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"max_execution_time=60", "spaced=v", "wait_end_of_query=1"} {
		if !strings.Contains(raw, want) {
			t.Fatalf("missing %s in %s", want, raw)
		}
	}
}

// Rows with an empty key are never sent (mirroring the UI rule); a repeated
// key keeps the later value.
func TestEmptyAndDuplicateParamsDropped(t *testing.T) {
	var raw string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw = r.URL.RawQuery
		fmt.Fprint(w, `{"name":"t1"}`+"\n")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL, Params: []Param{{Key: "  ", Value: "v"}, {Key: "max_threads", Value: "2"}, {Key: "max_threads", Value: "8"}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListTables(context.Background(), "qa"); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(raw, "=v") {
		t.Fatalf("empty-key parameter was sent: %s", raw)
	}
	if !strings.Contains(raw, "max_threads=8") || strings.Contains(raw, "max_threads=2") {
		t.Fatalf("duplicate key did not keep the later value: %s", raw)
	}
}

// Date-range export filters must be half-open with single-quoted datetime
// literals (>= 'YYYY-MM-DD HH:MM:SS' AND < 'YYYY-MM-DD HH:MM:SS'). The time
// component is what lets sub-day slice windows actually split: a date-only
// literal truncates to midnight and collapses same-day windows into empty
// ranges. Midnight-aligned bounds keep whole-range semantics identical.
// exportTestServer answers the metadata queries a ranged export issues
// (column type from system.columns, timeZone() for undecorated DateTime
// columns) and captures the export query itself.
func exportTestServer(t *testing.T, colType, tz string) (*httptest.Server, *string) {
	t.Helper()
	var query string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		switch {
		case strings.HasPrefix(q, "SELECT type FROM system.columns"):
			fmt.Fprintf(w, `{"type":%q}`+"\n", colType)
		case strings.HasPrefix(q, "SELECT timeZone()"):
			fmt.Fprintf(w, `{"tz":%q}`+"\n", tz)
		default:
			query = q
			fmt.Fprint(w, "")
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &query
}

func exportRangeQuery(t *testing.T, colType, tz string, from, to time.Time) string {
	t.Helper()
	srv, query := exportTestServer(t, colType, tz)
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.ExportTable(context.Background(), "qa", "events", &DateRange{Column: "created", From: from, To: to}, io.Discard); err != nil {
		t.Fatal(err)
	}
	return *query
}

func utcDate(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }

func TestExportDateLiteralFormat(t *testing.T) {
	query := exportRangeQuery(t, "DateTime", "UTC", utcDate(2026, 1, 1), utcDate(2027, 1, 1))
	for _, want := range []string{"`created` >= toDateTime('2026-01-01 00:00:00', 'UTC')", "`created` < toDateTime('2027-01-01 00:00:00', 'UTC')"} {
		if !strings.Contains(query, want) {
			t.Fatalf("missing %q in query: %s", want, query)
		}
	}
}

// Date columns hold whole days only: literals must keep the date-only
// contract, since any hour component would be a type mismatch.
func TestExportDateColumnUsesDateLiterals(t *testing.T) {
	for _, colType := range []string{"Date", "Date32", "Nullable(Date)"} {
		query := exportRangeQuery(t, colType, "UTC", utcDate(2026, 1, 1), utcDate(2027, 1, 1))
		for _, want := range []string{"`created` >= '2026-01-01'", "`created` < '2027-01-01'"} {
			if !strings.Contains(query, want) {
				t.Fatalf("%s: missing %q in query: %s", colType, want, query)
			}
		}
		if strings.Contains(query, "00:00:00") {
			t.Fatalf("%s: date-only literals must not carry time-of-day: %s", colType, query)
		}
	}
}

// On a day whose local midnight does not exist (America/Sao_Paulo
// 2018-11-04), the planner emits that day's first valid instant (01:00)
// as the boundary. Date/Date32 bounds only carry a calendar-day label, so
// these instants must be accepted and rendered as their day label —
// rejecting them as "not midnight" makes whole-day exports impossible in
// a skipped-midnight timezone, for split slices and the split-off range
// alike. DateTime/DateTime64 bounds remain instants rendered in the same
// zone.
func TestExportSkippedMidnightDayBounds(t *testing.T) {
	sp, err := time.LoadLocation("America/Sao_Paulo")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	// The planner's actual output for the day range 2018-11-04..2018-11-06
	// in Sao_Paulo: the DST day's first valid instant is 01:00.
	windows, err := model.SliceWindows(context.Background(), utcDate(2018, 11, 4), utcDate(2018, 11, 6), 24, sp)
	if err != nil {
		t.Fatal(err)
	}
	if len(windows) != 2 {
		t.Fatalf("expected 2 windows, got %+v", windows)
	}
	first := windows[0]
	if got := first[0].In(sp).Format("15:04"); got != "01:00" {
		t.Fatalf("skipped-midnight day must open at its first valid instant 01:00, got %v", first[0].In(sp))
	}
	// Split-enabled window: [11-04 first instant, 11-05 first instant).
	for _, colType := range []string{"Date", "Date32", "Nullable(Date)"} {
		query := exportRangeQueryWithZone(t, colType, sp, first[0], first[1])
		for _, want := range []string{"`created` >= '2018-11-04'", "`created` < '2018-11-05'"} {
			if !strings.Contains(query, want) {
				t.Fatalf("%s: missing %q in query: %s", colType, want, query)
			}
		}
	}
	// Split-disabled whole range: [11-04, 11-06) — same accepted bounds.
	for _, colType := range []string{"Date", "Date32"} {
		query := exportRangeQueryWithZone(t, colType, sp, first[0], windows[1][1])
		for _, want := range []string{"`created` >= '2018-11-04'", "`created` < '2018-11-06'"} {
			if !strings.Contains(query, want) {
				t.Fatalf("%s split-off: missing %q in query: %s", colType, want, query)
			}
		}
	}
	// DateTime renders instants, not day labels, for the same bounds.
	query := exportRangeQueryWithZone(t, "DateTime('America/Sao_Paulo')", sp, first[0], first[1])
	for _, want := range []string{"`created` >= '2018-11-04 01:00:00'", "`created` < '2018-11-05 00:00:00'"} {
		if !strings.Contains(query, want) {
			t.Fatalf("DateTime must keep instant literals, missing %q: %s", want, query)
		}
	}
}

// Whole skipped days (Pacific/Apia 2011-12-30) also only shift the day
// boundary instant: the day after the skip starts at a normal midnight,
// which must still be accepted.
func TestExportWholeSkippedDayBounds(t *testing.T) {
	apia, err := time.LoadLocation("Pacific/Apia")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	windows, err := model.SliceWindows(context.Background(), utcDate(2011, 12, 29), utcDate(2011, 12, 31), 24, apia)
	if err != nil {
		t.Fatal(err)
	}
	for _, colType := range []string{"Date", "Date32"} {
		query := exportRangeQueryWithZone(t, colType, apia, windows[0][0], windows[len(windows)-1][1])
		for _, want := range []string{"`created` >= '2011-12-29'", "`created` < '2011-12-31'"} {
			if !strings.Contains(query, want) {
				t.Fatalf("%s: missing %q in query: %s", colType, want, query)
			}
		}
	}
}

// Day-boundary acceptance must not weaken into "any instant truncates to
// its day": a mid-day bound is still a caller error for whole-day columns.
func TestExportDateColumnRejectsMiddayBounds(t *testing.T) {
	sp, err := time.LoadLocation("America/Sao_Paulo")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	srv, _ := exportTestServer(t, "Date", "America/Sao_Paulo")
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	mid := time.Date(2018, 11, 5, 12, 30, 0, 0, sp)
	end := time.Date(2018, 11, 6, 0, 0, 0, 0, sp)
	_, _, err = client.ExportTable(context.Background(), "qa", "events", &DateRange{Column: "created", From: mid, To: end, Zone: sp}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "day boundary") {
		t.Fatalf("mid-day bound must stay rejected, got %v", err)
	}
}

// exportRangeQueryWithZone is exportRangeQuery with the range's
// interpretation zone set, matching what toClickHouseRange produces.
func exportRangeQueryWithZone(t *testing.T, colType string, zone *time.Location, from, to time.Time) string {
	t.Helper()
	srv, query := exportTestServer(t, colType, zone.String())
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.ExportTable(context.Background(), "qa", "events", &DateRange{Column: "created", From: from, To: to, Zone: zone}, io.Discard); err != nil {
		t.Fatal(err)
	}
	return *query
}

// A DateTime column in a non-UTC zone interprets literals in its own
// zone, so UTC bounds must be converted before formatting: UTC midnight
// is 08:00 in Asia/Shanghai, not 00:00.
func TestExportConvertsBoundsIntoColumnZone(t *testing.T) {
	query := exportRangeQuery(t, "DateTime('Asia/Shanghai')", "UTC", utcDate(2026, 1, 1), utcDate(2026, 1, 2))
	for _, want := range []string{"`created` >= '2026-01-01 08:00:00'", "`created` < '2026-01-02 08:00:00'"} {
		if !strings.Contains(query, want) {
			t.Fatalf("missing %q in query: %s", want, query)
		}
	}
	// A DateTime64 with scale and explicit zone converts the same way.
	query = exportRangeQuery(t, "Nullable(DateTime64(3, 'Asia/Shanghai'))", "UTC", utcDate(2026, 1, 1), utcDate(2026, 1, 2))
	if !strings.Contains(query, "'2026-01-01 08:00:00'") {
		t.Fatalf("DateTime64 zone conversion missing: %s", query)
	}
	// Without a declared zone the comparison is explicitly bound to UTC.
	query = exportRangeQuery(t, "DateTime", "Asia/Shanghai", utcDate(2026, 1, 1), utcDate(2026, 1, 2))
	if !strings.Contains(query, "toDateTime('2026-01-01 00:00:00', 'UTC')") {
		t.Fatalf("explicit UTC bound missing: %s", query)
	}
}

// Non-date columns cannot carry a date-range export at all.
func TestExportRejectsNonDateColumn(t *testing.T) {
	srv, _ := exportTestServer(t, "UInt64", "UTC")
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = client.ExportTable(context.Background(), "qa", "events", &DateRange{Column: "created", From: utcDate(2026, 1, 1), To: utcDate(2026, 1, 2)}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "UInt64") {
		t.Fatalf("expected type rejection, got %v", err)
	}
}

// Sub-day slice windows must produce literals that carry the hour, otherwise
// consecutive same-day windows share identical literals and export nothing.
func TestExportLiteralKeepsTimeOfDay(t *testing.T) {
	from := time.Date(2026, 1, 1, 6, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	query := exportRangeQuery(t, "DateTime", "UTC", from, to)
	for _, want := range []string{"`created` >= toDateTime('2026-01-01 06:00:00', 'UTC')", "`created` < toDateTime('2026-01-01 12:00:00', 'UTC')"} {
		if !strings.Contains(query, want) {
			t.Fatalf("missing %q in query: %s", want, query)
		}
	}
}

// A ranged export against a missing column must fail fast with a clear
// message instead of issuing an unfiltered full-table scan.
func TestExportMissingColumnFailsFast(t *testing.T) {
	var query string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		if strings.HasPrefix(q, "SELECT type FROM system.columns") {
			fmt.Fprint(w, "")
			return
		}
		query = q
		fmt.Fprint(w, "")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = client.ExportTable(context.Background(), "qa", "events", &DateRange{Column: "created", From: utcDate(2026, 1, 1), To: utcDate(2026, 1, 2)}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected missing-column error, got %v", err)
	}
	if strings.Contains(query, "SELECT * FROM") {
		t.Fatalf("export query must not run when the column type is unresolved: %s", query)
	}
}
