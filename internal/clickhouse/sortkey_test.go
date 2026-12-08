package clickhouse

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// boundsTestServer emulates the ClickHouse HTTP endpoint for SliceBounds:
// it answers the sorting-key metadata query with sortingKey, the key
// column's type with colType, the date column's type with dateType, the
// timezone probe, min/max bound queries from the minMax map, and quantile
// queries from quantiles (keyed by the toString(arrayJoin(quantiles(...)))
// prefix). Every captured query is appended to queries.
func boundsTestServer(t *testing.T, sortingKey, colType, dateType string, minMax map[string]string, quantiles map[string]string) (*httptest.Server, *[]string) {
	t.Helper()
	return boundsTestServerWithFloats(t, sortingKey, colType, dateType, minMax, quantiles, nil)
}

// boundsTestServerWithFloats additionally answers the single-scan Float
// bounds query (lo/hi/nf columns) from floats, matched by prefix.
func boundsTestServerWithFloats(t *testing.T, sortingKey, colType, dateType string, minMax, quantiles, floats map[string]string) (*httptest.Server, *[]string) {
	t.Helper()
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		queries = append(queries, q)
		switch {
		case strings.HasPrefix(q, "SELECT sorting_key AS v FROM system.tables"):
			fmt.Fprintf(w, `{"v":%q}`+"\n", sortingKey)
		case strings.Contains(q, "system.columns") && strings.Contains(q, `'created'`):
			fmt.Fprintf(w, `{"type":%q}`+"\n", dateType)
		case strings.Contains(q, "system.columns"):
			fmt.Fprintf(w, `{"type":%q}`+"\n", colType)
		case strings.HasPrefix(q, "SELECT timeZone()"):
			fmt.Fprint(w, `{"tz":"UTC"}`+"\n")
		default:
			matched := false
			for prefix, v := range floats {
				if strings.Contains(q, prefix) {
					fmt.Fprintln(w, v)
					matched = true
					break
				}
			}
			if !matched {
				for prefix, v := range minMax {
					if strings.Contains(q, prefix) {
						fmt.Fprintf(w, `{"v":%q}`+"\n", v)
						matched = true
						break
					}
				}
			}
			if !matched {
				for prefix, v := range quantiles {
					if strings.Contains(q, prefix) {
						fmt.Fprintf(w, `{"v":%q}`+"\n", v)
						matched = true
						break
					}
				}
			}
			if !matched {
				fmt.Fprint(w, "")
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &queries
}

func dayRangeForBounds() *DateRange {
	return &DateRange{Column: "created", From: utcDate(2026, 1, 1), To: utcDate(2026, 1, 4)}
}

// An integer sorting key produces parts+1 boundaries by dividing
// [min, max] into equal steps, each rendered as a bare numeric literal —
// quoting would turn the band predicate into a string comparison and the
// primary index would stop pruning.
func TestSliceBoundsIntegerKey(t *testing.T) {
	srv, queries := boundsTestServer(t, "id", "UInt64", "DateTime",
		map[string]string{"min(`id`)": "0", "max(`id`)": "3000"}, nil)
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if key == nil || key.Column != "id" || len(key.Bounds) != 4 {
		t.Fatalf("unexpected bounds: %+v", key)
	}
	want := []string{"0", "1000", "2000", "3000"}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
	}
	// Bound queries carry the residual date filter so slices reflect the
	// exported window, not the whole table.
	joined := strings.Join(*queries, " ")
	if !strings.Contains(joined, "`created` >= toDateTime('2026-01-01") {
		t.Fatalf("bound queries missing residual date filter: %s", joined)
	}
}

// A Date sorting key divides by day numbers and renders 'YYYY-MM-DD'
// literals — the Date column's own literal shape.
func TestSliceBoundsDateKey(t *testing.T) {
	srv, _ := boundsTestServer(t, "created", "Date", "Date",
		map[string]string{"min(toInt32(`created`))": "20454", "max(toInt32(`created`))": "20457"}, nil) // 2026-01-01..2026-01-04
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 2)
	if err != nil {
		t.Fatal(err)
	}
	// span 3 days / 2 parts: floor step 1 + remainder 1 goes to the first
	// slice, so the interior boundary lands on day 20456 (2026-01-03).
	want := []string{"'2026-01-01'", "'2026-01-03'", "'2026-01-04'"}
	if len(key.Bounds) != 3 {
		t.Fatalf("unexpected bounds: %+v", key.Bounds)
	}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
	}
}

// A DateTime sorting key divides by epoch seconds and renders toDateTime()
// expressions: the comparison is epoch-to-epoch, so the bound carries the
// exact instant whatever timezone the column declares (a 'HH:MM:SS' string
// would be re-parsed in the column zone and shift the band edges).
func TestSliceBoundsDateTimeKey(t *testing.T) {
	// 2026-01-01 00:00:00 UTC = 1767225600; +3 days.
	srv, _ := boundsTestServer(t, "created", "DateTime", "DateTime",
		map[string]string{"min(toInt64(`created`))": "1767225600", "max(toInt64(`created`))": "1767484800"}, nil)
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"toDateTime(1767225600)", "toDateTime(1767355200)", "toDateTime(1767484800)"}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
	}
}

// A DateTime64 sorting key is divided on its epoch integer, never on a
// formatted wall-clock string. During a DST fall-back 01:30 local occurs
// twice in the zone, so toString() maps two distinct instants to one
// boundary and the closed band drops the second occurrence. The two
// timestamps below are exactly that pair in America/New_York
// (2025-11-02 01:30 EDT = …400123, 01:30 EST = …000123 +1h).
func TestSliceBoundsDateTime64KeyUsesEpoch(t *testing.T) {
	srv, queries := boundsTestServer(t, "created", "DateTime64(3, 'America/New_York')", "DateTime64(3, 'America/New_York')",
		map[string]string{
			"min(toUnixTimestamp64Milli(`created`))": "1762061400123",
			"max(toUnixTimestamp64Milli(`created`))": "1762065000123",
		}, nil)
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if key == nil {
		t.Fatal("DateTime64 key must be band-sliced, got date fallback")
	}
	want := []string{
		"fromUnixTimestamp64Milli(1762061400123)",
		"fromUnixTimestamp64Milli(1762063200123)",
		"fromUnixTimestamp64Milli(1762065000123)",
	}
	if len(key.Bounds) != len(want) {
		t.Fatalf("bounds: got %v want %v", key.Bounds, want)
	}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
	}
	if key.Bounds[0] == key.Bounds[2] {
		t.Fatalf("distinct instants collapsed to one boundary: %v", key.Bounds)
	}
	for _, q := range *queries {
		if strings.Contains(q, "toString(`created`)") || strings.Contains(q, "toString(min(`created`)") {
			t.Fatalf("DateTime64 bounds must not come from a wall-clock string: %s", q)
		}
	}
}

// Every DateTime64 precision maps to the epoch unit that represents it
// exactly; a scale that cannot be parsed degrades to date slicing instead of
// guessing a unit (which would shift every boundary).
func TestDateTime64ScaleBuckets(t *testing.T) {
	for _, tc := range []struct {
		typ  string
		kind keyKind
		expr string
		lit  string
	}{
		{"DateTime64(0)", keyDateTime64Milli, "toUnixTimestamp64Milli(`ts`)", "fromUnixTimestamp64Milli(-1)"},
		{"DateTime64(3, 'UTC')", keyDateTime64Milli, "toUnixTimestamp64Milli(`ts`)", "fromUnixTimestamp64Milli(-1)"},
		{"DateTime64(6)", keyDateTime64Micro, "toUnixTimestamp64Micro(`ts`)", "fromUnixTimestamp64Micro(-1)"},
		{"DateTime64(9, 'Asia/Shanghai')", keyDateTime64Nano, "toUnixTimestamp64Nano(`ts`)", "fromUnixTimestamp64Nano(-1)"},
	} {
		if got := boundKind(unwrapType(tc.typ)); got != tc.kind {
			t.Fatalf("%s: kind %v want %v", tc.typ, got, tc.kind)
		}
		if got := tc.kind.numericBoundExpr("`ts`"); got != tc.expr {
			t.Fatalf("%s: expr %q want %q", tc.typ, got, tc.expr)
		}
		lit, err := tc.kind.boundLiteral(tc.typ, "-1")
		if err != nil || lit != tc.lit {
			t.Fatalf("%s: literal %q (%v) want %q", tc.typ, lit, err, tc.lit)
		}
	}
	for _, typ := range []string{"DateTime64", "DateTime64(x)", "DateTime64(12)", "DateTime64(3, 'UTC'"} {
		if got := boundKind(unwrapType(typ)); got != keyUnsupported {
			t.Fatalf("%s: unparsable scale must fall back to date slicing, got kind %v", typ, got)
		}
	}
}

// min()/max() skip NaN, so a Float key holding NaN would produce bands that
// cover [0,1] while the NaN row matches none of them — a silent row loss.
// ±Inf bounds would render as literals ClickHouse rejects. Both cases must
// degrade to date slicing, which keeps the backup complete.
func TestSliceBoundsFloatNonFiniteFallsBack(t *testing.T) {
	for _, tc := range []struct {
		name string
		line string
	}{
		{"NaN present", `{"lo":"0","hi":"1","nf":"3"}`},
		{"infinite bounds", `{"lo":"-Inf","hi":"+Inf","nf":"0"}`},
		{"all NaN", `{"lo":"nan","hi":"nan","nf":"3"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := boundsTestServerWithFloats(t, "score", "Float64", "DateTime", nil, nil,
				map[string]string{"countIf(NOT isFinite(": tc.line})
			client, err := NewClient(Config{URL: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 3)
			if err != nil {
				t.Fatal(err)
			}
			if key != nil {
				t.Fatalf("non-finite Float key must degrade to date slicing, got %+v", key)
			}
		})
	}
}

// A finite Float key still divides arithmetically, and its bounds are bare
// numeric literals so the primary index keeps pruning.
func TestSliceBoundsFloatFinite(t *testing.T) {
	srv, _ := boundsTestServerWithFloats(t, "score", "Float64", "DateTime", nil, nil,
		map[string]string{"countIf(NOT isFinite(": `{"lo":"0","hi":"100","nf":"0"}`})
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 4)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"0", "25", "50", "75", "100"}
	if len(key.Bounds) != len(want) {
		t.Fatalf("bounds: got %v want %v", key.Bounds, want)
	}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
	}
}

// Decimal keys keep the float64 interval path (Decimal cannot hold NaN).
// A Float64 key whose min/max are finite but overflow the float64 range
// when subtracted ([-1e308, 1e308]) must still produce finite boundaries:
// big.Float interpolation stays inside [min, max] where a float64
// difference would overflow to +Inf and poison every interior bound with
// NaN. Regression: nf=0 with a +Inf step used to emit 'NaN'/'+Inf' bounds
// and fail the whole export.
func TestSliceBoundsFloatExtremeRange(t *testing.T) {
	srv, _ := boundsTestServerWithFloats(t, "x", "Float64", "DateTime",
		nil, nil,
		map[string]string{
			"isFinite(": `{"lo":"-1e308","hi":"1e308","nf":"0"}`,
		})
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if key == nil {
		t.Fatal("finite extreme Float64 bounds must keep band slicing, got date fallback")
	}
	want := []string{"-1e+308", "0", "1e+308"}
	if len(key.Bounds) != len(want) {
		t.Fatalf("bounds: got %v want %v", key.Bounds, want)
	}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
		if strings.Contains(b, "NaN") || strings.Contains(b, "Inf") {
			t.Fatalf("bound %d non-finite: %q", i, b)
		}
	}
}

// Wide integer keys (Int128/Int256/UInt128/UInt256) cannot render bare
// literals: ClickHouse parses a literal past the UInt64 range as Float64,
// losing precision, so a band built from 18446744073709551617 matches 0
// rows. Bounds render as to<Type>('v') casts with a quoted exact decimal —
// a bare argument inside the cast still parses as Float64 first.
func TestSliceBoundsWideIntegerKey(t *testing.T) {
	srv, _ := boundsTestServer(t, "v", "UInt128", "DateTime",
		map[string]string{
			"min(`v`)": "18446744073709551617",
			"max(`v`)": "18446744073709551619",
		}, nil)
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"toUInt128('18446744073709551617')",
		"toUInt128('18446744073709551618')",
		"toUInt128('18446744073709551619')",
	}
	if key == nil || len(key.Bounds) != len(want) {
		t.Fatalf("bounds: got %+v want %v", key, want)
	}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
	}

	// Signed wide integer: bounds cross zero and stay exact.
	srv2, _ := boundsTestServer(t, "v", "Int128", "DateTime",
		map[string]string{
			"min(`v`)": "-170141183460469231731687303715884105728",
			"max(`v`)": "170141183460469231731687303715884105727",
		}, nil)
	client2, err := NewClient(Config{URL: srv2.URL})
	if err != nil {
		t.Fatal(err)
	}
	key2, err := client2.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 2)
	if err != nil {
		t.Fatal(err)
	}
	want2 := []string{
		"toInt128('-170141183460469231731687303715884105728')",
		"toInt128('0')",
		"toInt128('170141183460469231731687303715884105727')",
	}
	if key2 == nil || len(key2.Bounds) != len(want2) {
		t.Fatalf("bounds: got %+v want %v", key2, want2)
	}
	for i, b := range key2.Bounds {
		if b != want2[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want2[i])
		}
	}
}

func TestSliceBoundsDecimalKey(t *testing.T) {
	srv, _ := boundsTestServer(t, "amount", "Decimal(18, 4)", "DateTime",
		map[string]string{"min(toFloat64(`amount`))": "0", "max(toFloat64(`amount`))": "10"}, nil)
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"0", "5", "10"}
	if len(key.Bounds) != len(want) {
		t.Fatalf("bounds: got %v want %v", key.Bounds, want)
	}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
	}
}

// A Nullable sorting key cannot be band-sliced: NULL rows match no value
// interval, so the whole table falls back to date slicing instead of
// dropping them silently.
func TestSliceBoundsNullableKeyFallsBack(t *testing.T) {
	srv, _ := boundsTestServer(t, "id", "Nullable(UInt64)", "DateTime",
		map[string]string{"min(`id`)": "0", "max(`id`)": "9"}, nil)
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if key != nil {
		t.Fatalf("Nullable key must degrade to date slicing, got %+v", key)
	}
}

// An empty string is a legitimate String bound (” at rank 1): it must
// be emitted, not mistaken for a missing rank row and collapsed away.
func TestSliceBoundsStringKeyEmptyBound(t *testing.T) {
	var sample string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		switch {
		case strings.HasPrefix(q, "SELECT sorting_key AS v FROM system.tables"):
			fmt.Fprint(w, `{"v":"name"}`+"\n")
		case strings.Contains(q, "system.columns") && strings.Contains(q, `'name'`):
			fmt.Fprint(w, `{"type":"String"}`+"\n")
		case strings.Contains(q, "system.columns") && strings.Contains(q, `'created'`):
			fmt.Fprint(w, `{"type":"DateTime"}`+"\n")
		case strings.HasPrefix(q, "SELECT timeZone()"):
			fmt.Fprint(w, `{"tz":"UTC"}`+"\n")
		case strings.Contains(q, "count()"):
			fmt.Fprint(w, `{"v":"3"}`+"\n")
		case strings.Contains(q, "row_number() OVER"):
			sample = q
			// parts=2, total=3 -> ranks 1,2,3 -> values '', 'm', 'z'
			fmt.Fprint(w, `{"v":"","i":1}`+"\n"+`{"v":"m","i":2}`+"\n"+`{"v":"z","i":3}`+"\n")
		default:
			fmt.Fprint(w, "")
		}
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"''", "'m'", "'z'"}
	if len(key.Bounds) != len(want) {
		t.Fatalf("empty-string bound must not collapse: %+v (sample %s)", key.Bounds, sample)
	}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
	}
}

// String sorting keys cannot be divided arithmetically, and ClickHouse's
// quantiles() rejects String arguments (ILLEGAL_TYPE_OF_ARGUMENT): bounds
// come from one count() plus a single ordered pass — row_number() OVER
// (ORDER BY key) filtered to the evenly spread ranks — so planning reads
// the key column roughly once instead of once per slice.
func TestSliceBoundsStringKeySamplesByRank(t *testing.T) {
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		queries = append(queries, q)
		switch {
		case strings.HasPrefix(q, "SELECT sorting_key AS v FROM system.tables"):
			fmt.Fprint(w, `{"v":"name"}`+"\n")
		case strings.Contains(q, "system.columns") && strings.Contains(q, `'name'`):
			fmt.Fprint(w, `{"type":"String"}`+"\n")
		case strings.Contains(q, "system.columns") && strings.Contains(q, `'created'`):
			fmt.Fprint(w, `{"type":"DateTime"}`+"\n")
		case strings.HasPrefix(q, "SELECT timeZone()"):
			fmt.Fprint(w, `{"tz":"UTC"}`+"\n")
		case strings.Contains(q, "count()"):
			fmt.Fprint(w, `{"v":"400"}`+"\n")
		case strings.Contains(q, "row_number() OVER"):
			// parts=4, total=400 -> ranks 1,100,200,300,400. Quoted ints
			// mimic a server emitting UInt64 i uncast: the client must
			// decode both shapes.
			fmt.Fprint(w, `{"v":"aaa","i":"1"}`+"\n"+`{"v":"bee","i":100}`+"\n"+`{"v":"cee","i":"200"}`+"\n"+`{"v":"dee","i":300}`+"\n"+`{"v":"zzz","i":"400"}`+"\n")
		default:
			fmt.Fprint(w, "")
		}
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 4)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"'aaa'", "'bee'", "'cee'", "'dee'", "'zzz'"}
	if len(key.Bounds) != len(want) {
		t.Fatalf("unexpected bounds: %+v", key.Bounds)
	}
	for i, b := range key.Bounds {
		if b != want[i] {
			t.Fatalf("bound %d: got %q want %q", i, b, want[i])
		}
	}
	joined := strings.Join(queries, " ")
	if strings.Contains(joined, "quantile") || strings.Contains(joined, "UNION ALL") {
		t.Fatalf("string keys must sample in one ordered pass: %s", joined)
	}
	if !strings.Contains(joined, "row_number() OVER (ORDER BY `name`)") {
		t.Fatalf("expected a window-function sample: %s", joined)
	}
	if !strings.Contains(joined, "toInt64(i) AS i") {
		t.Fatalf("UInt64 rank must be cast to Int64 so JSON emits it unquoted: %s", joined)
	}
	if !strings.Contains(joined, "i IN (1, 100, 200, 300, 400)") {
		t.Fatalf("expected evenly spread ranks in: %s", joined)
	}
}

// Tables without a usable sorting key — tuple(), expression keys, or no
// system.tables row — return nil so the planner falls back to date
// slicing.
func TestSliceBoundsFallbacks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		key   string
		found bool
	}{
		{"empty sorting key", "", true},
		{"tuple()", "tuple()", true},
		{"expression key", "toDate(created)", true},
		{"table not in system.tables", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.found {
				return // covered by the dedicated server below
			}
			srv, _ := boundsTestServer(t, tc.key, "UInt64", "DateTime",
				map[string]string{"min(`id`)": "0", "max(`id`)": "9"}, nil)
			client, err := NewClient(Config{URL: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 3)
			if err != nil {
				t.Fatal(err)
			}
			if key != nil {
				t.Fatalf("expected nil sort key for %q, got %+v", tc.key, key)
			}
		})
	}

	// No row at all (table absent from system.tables): dedicated server.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "ghost", dayRangeForBounds(), 3)
	if err != nil || key != nil {
		t.Fatalf("expected nil sort key, got %+v, %v", key, err)
	}
}

// An empty (or NULL-only) table reports no min bound; the caller must see
// nil, not a degenerate boundary set.
func TestSliceBoundsEmptyTable(t *testing.T) {
	srv, _ := boundsTestServer(t, "id", "UInt64", "DateTime", nil, nil)
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.SliceBounds(context.Background(), "qa", "events", dayRangeForBounds(), 3)
	if err != nil || key != nil {
		t.Fatalf("expected nil sort key, got %+v, %v", key, err)
	}
}

// The band predicate must be half-open on the key with bare numeric
// bounds untouched, so adjacent slices tile [from, to) with no overlap.
func TestKeyRangePredicate(t *testing.T) {
	p, err := (&KeyRange{Column: "id", From: "0", To: "1000"}).predicate()
	if err != nil {
		t.Fatal(err)
	}
	if p != "`id` >= 0 AND `id` < 1000" {
		t.Fatalf("unexpected predicate: %s", p)
	}
	p, err = (&KeyRange{Column: "name", From: "'a'", To: "'m'"}).predicate()
	if err != nil {
		t.Fatal(err)
	}
	if p != "`name` >= 'a' AND `name` < 'm'" {
		t.Fatalf("unexpected predicate: %s", p)
	}
	// Quoted bounds may legally contain semicolons, single quotes and
	// backslashes — SliceBounds renders exactly these through quoteLiteral,
	// and a value-shape check must not reject a real sorted string.
	for _, good := range []KeyRange{
		{Column: "name", From: "'a;b'", To: "'m;n'"},     // semicolons inside quotes
		{Column: "name", From: "'it\\'s'", To: "'m\\''"}, // escaped quotes
		{Column: "name", From: "'a\\b'", To: "'c\\d'"},   // escaped backslashes
		{Column: "name", From: "''", To: "'z'"},          // empty-string bound
		{Column: "created", From: "toDateTime(1767225600)", To: "toDateTime(1767484800)"},
		{Column: "ts", From: "fromUnixTimestamp64Milli(1762061400123)", To: "fromUnixTimestamp64Micro(1762065000123456)"}, // DateTime64 epochs
		{Column: "ts", From: "fromUnixTimestamp64Nano(1762061400123456789)", To: "fromUnixTimestamp64Nano(-1)"},
		{Column: "ratio", From: "1.5e+30", To: "-2.5E-3"}, // scientific float
		{Column: "v", From: "toUInt128('18446744073709551617')", To: "toUInt128('18446744073709551619')"},
		{Column: "v", From: "toInt256('-57896044618658097711785492504343953926634992332820282019728792003956564819968')", To: "toInt256('0')"},
	} {
		if _, err := good.predicate(); err != nil {
			t.Fatalf("expected acceptance for %+v: %v", good, err)
		}
	}
	for _, bad := range []KeyRange{
		{Column: "id % 10", From: "0", To: "1"},
		{Column: "id", From: "", To: "1"},
		{Column: "id", From: "0; DROP TABLE x", To: "1"}, // bare bound with SQL
		{Column: "name", From: "'a", To: "'m'"},          // unterminated quote
		{Column: "name", From: "'a'x'", To: "'m'"},       // quote mid-literal
		{Column: "name", From: "a'", To: "'m'"},          // unquoted head
		{Column: "id", From: "toDateTime(1); DROP TABLE x", To: "1"},
		{Column: "id", From: "fromUnixTimestamp64Milli(1); DROP TABLE x", To: "1"},
		{Column: "id", From: "fromUnixTimestamp64Milli('1')", To: "1"},               // quoted epoch arg
		{Column: "id", From: "fromUnixTimestamp64Seconds(1)", To: "1"},               // unknown unit
		{Column: "v", From: "toUInt128(18446744073709551617)", To: "toUInt128('1')"}, // bare cast arg = Float64 trap
		{Column: "v", From: "toUInt128('1'); DROP TABLE x", To: "1"},
		{Column: "v", From: "toInt64x('1')", To: "1"},    // unknown int width
		{Column: "v", From: "toUInt128('1.5')", To: "1"}, // non-integer inside cast
		{Column: "id", From: "1abc", To: "2"},            // malformed number
	} {
		if _, err := bad.predicate(); err == nil {
			t.Fatalf("expected rejection for %+v", bad)
		}
	}
}

// A ranged export carrying a Key band emits `key >= a AND key < b AND
// <date predicate>` — the index predicate leads so granule pruning applies.
func TestExportPrependsKeyBand(t *testing.T) {
	srv, query := exportTestServer(t, "DateTime", "UTC")
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	r := dayRangeForBounds()
	r.Key = &KeyRange{Column: "id", From: "0", To: "1000"}
	if _, _, err := client.ExportTable(context.Background(), "qa", "events", r, io.Discard); err != nil {
		t.Fatal(err)
	}
	want := "`id` >= 0 AND `id` < 1000 AND `created` >= toDateTime('2026-01-01 00:00:00', 'UTC')"
	if !strings.Contains(*query, want) {
		t.Fatalf("export query missing key band: %s", *query)
	}
}

// Export requests stream: wait_end_of_query must be absent (metadata
// queries keep it), and remote endpoints must ask for server compression.
func TestExportRequestStreamingAndCompression(t *testing.T) {
	var exportQuery, metaQuery url.Values
	var exportEncoding string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if strings.HasPrefix(q.Get("query"), "SELECT type FROM system.columns") {
			metaQuery = q
			fmt.Fprint(w, `{"type":"DateTime"}`+"\n")
			return
		}
		if strings.HasPrefix(q.Get("query"), "SELECT timeZone()") {
			metaQuery = q
			fmt.Fprint(w, `{"tz":"UTC"}`+"\n")
			return
		}
		exportQuery = q
		exportEncoding = r.Header.Get("Accept-Encoding")
		fmt.Fprint(w, "{\"id\":1}\n")
	}))
	defer srv.Close()

	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	// Route the "remote" host at the local test server: remoteEndpoint()
	// must see a non-loopback hostname to enable compression.
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, _, _ := net.SplitHostPort(addr)
			if host == "clickhouse.example.com" {
				addr = srv.Listener.Addr().String()
			}
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	}
	client.http.Transport = transport
	client.baseURL.Host = "clickhouse.example.com:8123"

	_, _, err = client.ExportTable(context.Background(), "qa", "events", dayRangeForBounds(), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if exportQuery.Get("wait_end_of_query") != "" {
		t.Fatalf("export request must not wait for query end: %s", exportQuery.Encode())
	}
	// enable_http_compression requests a gzip-framed HTTP body; compress=1
	// would be ClickHouse's internal block compression instead.
	if exportQuery.Get("enable_http_compression") != "1" {
		t.Fatalf("remote export must request server compression: %s", exportQuery.Encode())
	}
	if exportQuery.Get("compress") != "" {
		t.Fatalf("internal block compression must not be enabled: %s", exportQuery.Encode())
	}
	if exportEncoding != "gzip" {
		t.Fatalf("remote export must accept gzip: %q", exportEncoding)
	}
	if metaQuery.Get("wait_end_of_query") != "1" {
		t.Fatalf("metadata query must keep wait_end_of_query: %s", metaQuery.Encode())
	}
}

// A compressed export stream is transparently inflated: the destination
// receives plain JSONL while the wire carries gzip bytes.
func TestExportDecodesGzipBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		if strings.HasPrefix(q, "SELECT type FROM system.columns") {
			fmt.Fprint(w, `{"type":"DateTime"}`+"\n")
			return
		}
		if strings.HasPrefix(q, "SELECT timeZone()") {
			fmt.Fprint(w, `{"tz":"UTC"}`+"\n")
			return
		}
		if r.URL.Query().Get("enable_http_compression") != "1" || r.Header.Get("Accept-Encoding") != "gzip" {
			w.WriteHeader(500)
			fmt.Fprint(w, "compression not negotiated")
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		gz := gzip.NewWriter(w)
		fmt.Fprint(gz, "{\"id\":1}\n{\"id\":2}\n")
		gz.Close()
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, srv.Listener.Addr().String())
		},
	}
	client.http.Transport = transport
	client.baseURL.Host = "clickhouse.example.com:8123"
	var buf strings.Builder
	rows, bytes, err := client.ExportTable(context.Background(), "qa", "events", dayRangeForBounds(), &buf)
	if err != nil {
		t.Fatal(err)
	}
	if rows != 2 || buf.String() != "{\"id\":1}\n{\"id\":2}\n" {
		t.Fatalf("decoded body mismatch: rows=%d bytes=%d body=%q", rows, bytes, buf.String())
	}
}

// A mid-stream query failure cannot surface as an HTTP status — the 200
// was already sent — so ClickHouse appends the exception to the body. The
// export must fail instead of counting a truncated slice as success, in
// both tail shapes: a one-key {"exception": "..."} record and plain text.
func TestExportFailsOnMidStreamException(t *testing.T) {
	for _, tc := range []struct {
		name string
		tail string
	}{
		{"json exception", `{"exception":"Code: 60. DB::Exception: Table missing"}` + "\n"},
		{"plain text", "Code: 81. DB::Exception: Database 'x' doesn't exist\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := exportErrServer(t, "{\"id\":1}\n"+tc.tail)
			client, err := NewClient(Config{URL: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			var buf strings.Builder
			_, _, err = client.ExportTable(context.Background(), "qa", "events", dayRangeForBounds(), &buf)
			if err == nil {
				t.Fatalf("mid-stream exception must fail the export; body: %q", buf.String())
			}
			if !strings.Contains(err.Error(), "中断") {
				t.Fatalf("expected interruption error, got %v", err)
			}
		})
	}
}

// A data row that happens to hold a single "exception" key is not a
// mid-stream failure: only the ClickHouse Code-prefix marks the server
// tail, otherwise a table whose only column is named exception could
// never be exported.
func TestExportDataRowWithExceptionColumn(t *testing.T) {
	// "world" is plainly not a server exception; "Code: 7. ordinary data"
	// wears the numeric prefix but not the DB:: component — both are data.
	srv := exportErrServer(t, "{\"exception\":\"hello\"}\n{\"exception\":\"world\"}\n{\"exception\":\"Code: 7. ordinary data\"}\n")
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	var buf strings.Builder
	rows, _, err := client.ExportTable(context.Background(), "qa", "events", dayRangeForBounds(), &buf)
	if err != nil {
		t.Fatalf("exception-named column must export normally: %v", err)
	}
	if rows != 3 {
		t.Fatalf("expected 3 rows, got %d", rows)
	}
}

// The mid-stream exception tail is inspected after gzip decoding, so a
// compressed failure ends the export the same way an uncompressed one does.
func TestExportFailsOnMidStreamExceptionGzip(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		if strings.HasPrefix(q, "SELECT type FROM system.columns") {
			fmt.Fprint(w, `{"type":"DateTime"}`+"\n")
			return
		}
		if strings.HasPrefix(q, "SELECT timeZone()") {
			fmt.Fprint(w, `{"tz":"UTC"}`+"\n")
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		gz := gzip.NewWriter(w)
		fmt.Fprint(gz, "{\"id\":1}\n{\"exception\":\"Code: 60. DB::Exception: Table missing\"}\n")
		gz.Close()
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, srv.Listener.Addr().String())
		},
	}
	client.http.Transport = transport
	client.baseURL.Host = "clickhouse.example.com:8123"
	var buf strings.Builder
	_, _, err = client.ExportTable(context.Background(), "qa", "events", dayRangeForBounds(), &buf)
	if err == nil || !strings.Contains(err.Error(), "中断") {
		t.Fatalf("gzipped mid-stream exception must fail the export, got %v", err)
	}
}

// A stream cut inside a row (no trailing newline) is truncation, not an
// empty-but-successful export.
func TestExportFailsOnTruncatedLastLine(t *testing.T) {
	srv := exportErrServer(t, "{\"id\":1}\n{\"id\":2")
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	var buf strings.Builder
	_, _, err = client.ExportTable(context.Background(), "qa", "events", dayRangeForBounds(), &buf)
	if err == nil || !strings.Contains(err.Error(), "截断") {
		t.Fatalf("truncated tail must fail the export, got %v", err)
	}
}

// The top key band closes inclusively: [from, to] with <= keeps rows whose
// key equals the column maximum instead of dropping them from every slice.
func TestKeyRangeInclusiveEnd(t *testing.T) {
	p, err := (&KeyRange{Column: "id", From: "0", To: "3000", EndInclusive: true}).predicate()
	if err != nil {
		t.Fatal(err)
	}
	if p != "`id` >= 0 AND `id` <= 3000" {
		t.Fatalf("unexpected predicate: %s", p)
	}
}

func exportErrServer(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		switch {
		case strings.Contains(q, "system.columns"):
			fmt.Fprint(w, `{"type":"DateTime"}`+"\n")
		case strings.HasPrefix(q, "SELECT timeZone()"):
			fmt.Fprint(w, `{"tz":"UTC"}`+"\n")
		default:
			fmt.Fprint(w, body)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// Loopback endpoints skip compression: local traffic gains nothing from
// gzip and the request must stay uncompressed.
func TestExportSkipsCompressionOnLoopback(t *testing.T) {
	var exportQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if strings.HasPrefix(q.Get("query"), "SELECT") && strings.Contains(q.Get("query"), "system.columns") {
			fmt.Fprint(w, `{"type":"DateTime"}`+"\n")
			return
		}
		if strings.HasPrefix(q.Get("query"), "SELECT timeZone()") {
			fmt.Fprint(w, `{"tz":"UTC"}`+"\n")
			return
		}
		exportQuery = q
		fmt.Fprint(w, "")
	}))
	defer srv.Close()
	client, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.ExportTable(context.Background(), "qa", "events", dayRangeForBounds(), io.Discard); err != nil {
		t.Fatal(err)
	}
	if exportQuery.Get("enable_http_compression") != "" || exportQuery.Get("compress") != "" {
		t.Fatalf("loopback export must not request compression: %s", exportQuery.Encode())
	}
	if exportQuery.Get("wait_end_of_query") != "" {
		t.Fatalf("export must still stream on loopback: %s", exportQuery.Encode())
	}
}
