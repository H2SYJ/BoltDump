package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	ch "github.com/ClickHouse/clickhouse-go/v2"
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
