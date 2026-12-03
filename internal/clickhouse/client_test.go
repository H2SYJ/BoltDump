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
func TestExportDateLiteralFormat(t *testing.T) {
	var query string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.Query().Get("query")
		fmt.Fprint(w, "")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, _, err := client.ExportTable(context.Background(), "qa", "events", &DateRange{Column: "created", From: from, To: to}, io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"`created` >= '2026-01-01 00:00:00'", "`created` < '2027-01-01 00:00:00'"} {
		if !strings.Contains(query, want) {
			t.Fatalf("missing %q in query: %s", want, query)
		}
	}
}

// Sub-day slice windows must produce literals that carry the hour, otherwise
// consecutive same-day windows share identical literals and export nothing.
func TestExportLiteralKeepsTimeOfDay(t *testing.T) {
	var query string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.Query().Get("query")
		fmt.Fprint(w, "")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 1, 1, 6, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := client.ExportTable(context.Background(), "qa", "events", &DateRange{Column: "created", From: from, To: to}, io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"`created` >= '2026-01-01 06:00:00'", "`created` < '2026-01-01 12:00:00'"} {
		if !strings.Contains(query, want) {
			t.Fatalf("missing %q in query: %s", want, query)
		}
	}
}
