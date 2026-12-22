package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

func TestDateColumnLegacyServerTimezone(t *testing.T) {
	for _, tc := range []struct {
		name, typ string
		params    []Param
		ticks     int64
	}{
		{"default datetime", "DateTime", nil, 1},
		{"pinned session datetime64", "DateTime64(3)", []Param{{Key: "session_timezone", Value: "Asia/Shanghai"}}, 1000},
		{"client timezone", "Nullable(DateTime64(6))", []Param{{Key: "use_client_time_zone", Value: "1"}}, 1000000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var queries []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query().Get("query")
				queries = append(queries, q)
				switch {
				case strings.Contains(q, "system.columns"):
					fmt.Fprintf(w, "{\"type\":%q}\n", tc.typ)
				case strings.Contains(q, "serverTimezone()"):
					w.WriteHeader(http.StatusNotFound)
					fmt.Fprint(w, "Code: 46. DB::Exception: Unknown function serverTimezone (UNKNOWN_FUNCTION)")
				case strings.Contains(q, "timeZone()"):
					fmt.Fprintln(w, `{"tz":"Asia/Shanghai"}`)
				default:
					t.Errorf("unexpected query: %s", q)
				}
			}))
			defer srv.Close()
			c, err := NewClient(Config{URL: srv.URL, Params: tc.params})
			if err != nil {
				t.Fatal(err)
			}
			dc, err := c.DateColumn(context.Background(), "db", "tbl", "created")
			if err != nil {
				t.Fatal(err)
			}
			if dc.Zone.String() != "Asia/Shanghai" || dc.EpochTicksPerSecond != tc.ticks {
				t.Fatalf("unexpected date column: %+v", dc)
			}
			if len(queries) != 3 {
				t.Fatalf("unexpected queries: %v", queries)
			}
			if _, err := c.DateColumn(context.Background(), "db", "tbl", "created"); err != nil || len(queries) != 3 {
				t.Fatalf("legacy timezone capability should be cached: queries=%v err=%v", queries, err)
			}
			if got := withEpochDateColumn("SELECT * FROM x", "created", tc.typ); !strings.Contains(got, " AS Decimal(19, 0)") {
				t.Fatalf("missing epoch serialization: %s", got)
			}
		})
	}
}

func TestLegacyTimezoneDoesNotMaskOtherErrors(t *testing.T) {
	for _, msg := range []string{"Code: 47. DB::Exception: Unknown function serverTimezone", "Code: 46. DB::Exception: Unknown function anotherFunction", "network error"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500); fmt.Fprint(w, msg) }))
		c, _ := NewClient(Config{URL: srv.URL})
		_, err := c.connectionZone(context.Background(), true)
		srv.Close()
		if err == nil || errors.Is(err, errServerTimezoneUnavailable) || !strings.Contains(err.Error(), msg) {
			t.Fatalf("%q: %v", msg, err)
		}
	}
}

// 22.8 renders the diagnostic as "Unknown setting name. (UNKNOWN_SETTING)":
// the parser must drop the sentence period, or the drop-and-retry can never
// match the key the client registered.
func TestUnknownSettingParser22_8(t *testing.T) {
	for raw, want := range map[string]string{
		"Code: 115. DB::Exception: Unknown setting session_timezone. (UNKNOWN_SETTING) (version 22.8.5.29)": "session_timezone",
		"Code: 115. DB::Exception: Unknown setting session_timezone (UNKNOWN_SETTING)":                      "session_timezone",
		"Code: 115. DB::Exception: Unknown setting 'session_timezone'. (UNKNOWN_SETTING)":                   "session_timezone",
		"Code: 47. DB::Exception: Unknown identifier. (UNKNOWN_IDENTIFIER)":                                 "",
	} {
		if got := unknownSetting(raw); got != want {
			t.Fatalf("%q: got %q, want %q", raw, got, want)
		}
	}
}

// When the server rejects the app-level session_timezone parameter (22.8 and
// earlier), the request is retried without it, but "one day" must stay on the
// configured data timezone instead of silently following the server default.
func TestDataTimezoneDowngradeKeepsDaySemantics(t *testing.T) {
	var mu sync.Mutex
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		mu.Lock()
		queries = append(queries, q.Encode())
		mu.Unlock()
		if q.Get("session_timezone") != "" {
			w.WriteHeader(404)
			fmt.Fprint(w, "Code: 115. DB::Exception: Unknown setting session_timezone. (UNKNOWN_SETTING)")
			return
		}
		switch query := q.Get("query"); {
		case strings.Contains(query, "system.columns"):
			fmt.Fprint(w, "{\"type\":\"DateTime\"}\n")
		case strings.Contains(query, "serverTimezone()"):
			w.WriteHeader(404)
			fmt.Fprint(w, "Code: 46. DB::Exception: Unknown function serverTimezone (UNKNOWN_FUNCTION)")
		case strings.Contains(query, "timeZone()"):
			// The server's own session zone, not the configured data timezone.
			fmt.Fprintln(w, `{"tz":"UTC"}`)
		default:
			t.Errorf("unexpected query: %s", query)
		}
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL, SessionTimezone: "Asia/Shanghai"})
	if err != nil {
		t.Fatal(err)
	}
	dc, err := client.DateColumn(context.Background(), "db", "tbl", "created")
	if err != nil {
		t.Fatal(err)
	}
	if got := dc.Zone.String(); got != "Asia/Shanghai" {
		t.Fatalf("day zone followed the downgraded session instead of the data timezone: %s", got)
	}
	if dc.EpochTicksPerSecond != 1 {
		t.Fatalf("mixed-zone export must serialize DateTime as epoch ticks: %+v", dc)
	}
	mu.Lock()
	first, rest := queries[0], append([]string(nil), queries[1:]...)
	mu.Unlock()
	if !strings.Contains(first, "session_timezone=Asia%2FShanghai") {
		t.Fatalf("data timezone not sent initially: %s", first)
	}
	for _, q := range rest {
		if strings.Contains(q, "session_timezone") {
			t.Fatalf("rejected parameter still sent: %s", q)
		}
	}
	if !strings.Contains(client.cfg.SessionTimezone, "Asia/Shanghai") {
		t.Fatal("data timezone lost from the connection config")
	}
}

// The data timezone only overrides the day zone after a real downgrade: a
// server that honours session_timezone keeps deciding the session zone.
func TestDataTimezoneDoesNotOverrideSupportedSession(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch query := r.URL.Query().Get("query"); {
		case strings.Contains(query, "system.columns"):
			fmt.Fprint(w, "{\"type\":\"DateTime\"}\n")
		case strings.Contains(query, "serverTimezone()"):
			fmt.Fprintln(w, `{"tz":"Europe/Berlin"}`)
		case strings.Contains(query, "timeZone()"):
			fmt.Fprintln(w, `{"tz":"Europe/Berlin"}`)
		default:
			t.Errorf("unexpected query: %s", query)
		}
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL, SessionTimezone: "Asia/Shanghai"})
	if err != nil {
		t.Fatal(err)
	}
	dc, err := client.DateColumn(context.Background(), "db", "tbl", "created")
	if err != nil {
		t.Fatal(err)
	}
	if got := dc.Zone.String(); got != "Europe/Berlin" {
		t.Fatalf("session zone should stand when the parameter is accepted: %s", got)
	}
}

// A session_timezone the user typed is explicit intent: it is sent alone (never
// replaced by the data timezone) and a rejection reaches the user verbatim.
func TestExplicitUserSessionTimezoneIsNotDowngraded(t *testing.T) {
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		queries = append(queries, q.Encode())
		if q.Get("session_timezone") != "" {
			w.WriteHeader(404)
			fmt.Fprint(w, "Code: 115. DB::Exception: Unknown setting session_timezone. (UNKNOWN_SETTING)")
			return
		}
		fmt.Fprintln(w, `{"name":"t1"}`)
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL, SessionTimezone: "Asia/Shanghai", Params: []Param{{Key: "session_timezone", Value: "UTC"}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListTables(context.Background(), "qa"); err == nil || !strings.Contains(err.Error(), "Unknown setting session_timezone") {
		t.Fatalf("user parameter rejection must reach the caller verbatim: %v", err)
	}
	if len(queries) != 1 {
		t.Fatalf("user parameter must not be retried away: %v", queries)
	}
	if !strings.Contains(queries[0], "session_timezone=UTC") || strings.Contains(queries[0], "Asia%2FShanghai") {
		t.Fatalf("data timezone must not replace the user's explicit parameter: %s", queries[0])
	}
	if len(client.activeParams()) != 1 {
		t.Fatalf("user parameter excluded from the wire: %+v", client.activeParams())
	}
}

func TestLegacyJSONRowEncoding(t *testing.T) {
	row, err := marshalLegacyJSONRow([]driver.ColumnType{testColumnType{name: "id"}, testColumnType{name: "name"}}, []any{uint64(7), "Ada"})
	if err != nil {
		t.Fatal(err)
	}
	if string(row) != `{"id":7,"name":"Ada"}`+"\n" {
		t.Fatalf("unexpected JSONEachRow: %s", row)
	}
}

func TestLegacyJSONDateEncoding(t *testing.T) {
	when := time.Date(2025, 2, 3, 4, 5, 6, 789000000, time.UTC)
	row, err := marshalLegacyJSONRow([]driver.ColumnType{testColumnType{name: "d", typ: "Date"}, testColumnType{name: "ts", typ: "DateTime64(3)"}}, []any{when, when})
	if err != nil {
		t.Fatal(err)
	}
	if string(row) != `{"d":"2025-02-03","ts":"2025-02-03 04:05:06.789"}`+"\n" {
		t.Fatalf("unexpected date JSON: %s", row)
	}
}

type testColumnType struct {
	name string
	typ  string
}

func (t testColumnType) Name() string         { return t.name }
func (testColumnType) Nullable() bool         { return false }
func (testColumnType) ScanType() reflect.Type { return reflect.TypeOf(uint64(0)) }
func (t testColumnType) DatabaseTypeName() string {
	if t.typ != "" {
		return t.typ
	}
	return "UInt64"
}

func TestLegacyFormatQuery(t *testing.T) {
	query := "INSERT INTO target SELECT * FROM format(JSONEachRow,base64Decode({schema:String}),base64Decode({payload:String}))"
	got := legacyFormatQuery(query)
	if strings.Contains(got, "schema:String") || !strings.Contains(got, "payload:String") {
		t.Fatalf("legacy format query dropped the wrong arguments: %s", got)
	}
}

func TestNativeExportLegacyError(t *testing.T) {
	c := &Client{}
	original := c.nativeError(&ch.Exception{Code: 46, Message: "Unknown function formatRow (UNKNOWN_FUNCTION)"})
	err := nativeExportError(original)
	if !errors.Is(err, original) || !strings.Contains(err.Error(), "HTTP/HTTPS") {
		t.Fatal(err)
	}
	other := c.nativeError(&ch.Exception{Code: 46, Message: "Unknown function other"})
	if nativeExportError(other) != other || nativeExportError(nil) != nil {
		t.Fatal("unrelated errors changed")
	}
}
