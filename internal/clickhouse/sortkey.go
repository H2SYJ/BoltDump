package clickhouse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/H2SYJ/BoltDump/internal/logging"
)

// Sort-key-aware slicing.
//
// A date-range backup split only on a non-keyed date column forces every
// slice query to scan the whole table: the primary index cannot prune
// granules it is not ordered by. When system.tables reports a sorting key
// whose first entry is a plain column, SliceBounds renders parts+1 boundary
// literals on that column so each slice exports one contiguous key band with
// the user's date predicate kept as a residual filter — the index then prunes
// each slice to its own band. Tables without a usable sorting key (tuple(),
// expression keys, non-MergeTree engines) get no bounds and the planner falls
// back to the original date-only slicing.

// keyKind names the boundary strategies a sort column supports.
type keyKind int

const (
	keyUnsupported     keyKind = iota
	keyInteger                 // Int*/UInt*: exact big-int interval math, bare literals
	keyFloat                   // Float32/64: float64 interval math, non-finite guard, bare literals
	keyDecimal                 // Decimal*: float64 interval math (no NaN/Inf possible), bare literals
	keyDateDays                // Date/Date32: toInt32 days, 'YYYY-MM-DD' literals
	keyDateSeconds             // DateTime (any zone): toInt64 epoch seconds, toDateTime(epoch) literals
	keyDateTime64Milli         // DateTime64(0..3): epoch milliseconds, fromUnixTimestamp64Milli literals
	keyDateTime64Micro         // DateTime64(4..6): epoch microseconds, fromUnixTimestamp64Micro literals
	keyDateTime64Nano          // DateTime64(7..9): epoch nanoseconds, fromUnixTimestamp64Nano literals
	keyText                    // everything else: min/max + ordered offset sample, quoted literals
)

// boundKind classifies an unwrapped type for boundary computation.
//
// DateTime64 is divided on its underlying epoch integer, NOT on a formatted
// local-time string: during a DST fall-back the same wall-clock reading
// occurs twice in a zone, so toString() collapses two distinct instants to
// one boundary and the closed interval drops the second occurrence. An
// epoch integer keeps the instant (and the type's sub-second precision) —
// see dateTime64Unit for the precision bucket. A DateTime64 whose scale
// cannot be parsed degrades to date slicing rather than guessing.
func boundKind(unwrapped string) keyKind {
	switch baseDateType(unwrapped) {
	case "Date", "Date32":
		return keyDateDays
	case "DateTime":
		return keyDateSeconds
	case "DateTime64":
		switch dateTime64Unit(unwrapped) {
		case time.Millisecond:
			return keyDateTime64Milli
		case time.Microsecond:
			return keyDateTime64Micro
		case time.Nanosecond:
			return keyDateTime64Nano
		}
		return keyUnsupported
	}
	if strings.HasPrefix(unwrapped, "Int") && validIntSize(unwrapped[3:]) {
		return keyInteger
	}
	if strings.HasPrefix(unwrapped, "UInt") && validIntSize(unwrapped[4:]) {
		return keyInteger
	}
	if strings.HasPrefix(unwrapped, "Float32") || strings.HasPrefix(unwrapped, "Float64") {
		return keyFloat
	}
	if strings.HasPrefix(unwrapped, "Decimal") {
		return keyDecimal
	}
	return keyText
}

// dateTime64Unit buckets a DateTime64 precision into the epoch unit that
// can represent every value of that precision exactly: 0..3 → ms, 4..6 → µs,
// 7..9 → ns. Returns 0 when the scale is missing or unparsable.
func dateTime64Unit(unwrapped string) time.Duration {
	switch scale := dateTime64Scale(unwrapped); {
	case scale < 0:
		return 0
	case scale <= 3:
		return time.Millisecond
	case scale <= 6:
		return time.Microsecond
	default:
		return time.Nanosecond
	}
}

func dateTime64Scale(unwrapped string) int {
	open := strings.IndexByte(unwrapped, '(')
	close := strings.IndexByte(unwrapped, ')')
	if open < 0 || close <= open {
		return -1
	}
	spec := unwrapped[open+1 : close]
	if comma := strings.IndexByte(spec, ','); comma >= 0 {
		spec = spec[:comma]
	}
	scale, err := strconv.Atoi(strings.TrimSpace(spec))
	if err != nil || scale < 0 || scale > 9 {
		return -1
	}
	return scale
}

func validIntSize(s string) bool {
	switch s {
	case "8", "16", "32", "64", "128", "256":
		return true
	}
	return false
}

// isWideIntType reports integer types whose values can exceed the UInt64
// range ClickHouse caps bare integer literals at.
func isWideIntType(t string) bool {
	switch t {
	case "Int128", "Int256", "UInt128", "UInt256":
		return true
	}
	return false
}

// numericBoundExpr returns the expression whose min/max SliceBounds
// divides. The ordering must be the column's own, so integers keep the raw
// column (toString-ing first would order '9' > '10000'), Date converts to
// day numbers, DateTime to epoch seconds, Float/Decimal to float64. The
// caller wraps min/max(expr) in toString, so every kind yields one scalar
// string per bound.
func (k keyKind) numericBoundExpr(col string) string {
	switch k {
	case keyDateDays:
		return "toInt32(" + col + ")"
	case keyDateSeconds:
		return "toInt64(" + col + ")"
	case keyFloat, keyDecimal:
		return "toFloat64(" + col + ")"
	case keyDateTime64Milli:
		return "toUnixTimestamp64Milli(" + col + ")"
	case keyDateTime64Micro:
		return "toUnixTimestamp64Micro(" + col + ")"
	case keyDateTime64Nano:
		return "toUnixTimestamp64Nano(" + col + ")"
	}
	return col
}

// boundLiteral renders one computed boundary as a ClickHouse literal of the
// column's comparison type. Narrow integer and float bounds render bare
// (never quoted: quoting would change a UInt64 band predicate into a string
// comparison and void the index pruning this exists for); 128/256-bit
// integer bounds render as to<Type>('v') calls because ClickHouse parses a
// bare literal past the UInt64 range as Float64 — precision-lossy AND
// invalid as a toUInt128 argument (toUInt128(2^64+1) rounds to 2^64+2 via
// Float64), so the cast argument must be a quoted exact decimal. Date
// bounds are 'YYYY-MM-DD' literals (whole days, no zone); DateTime bounds
// are toDateTime(epoch) calls — a formatted string would be re-interpreted
// in the column's timezone and shift the instant, while epoch conversion
// cannot.
func (k keyKind) boundLiteral(typeName, v string) (string, error) {
	switch k {
	case keyInteger:
		if _, ok := new(big.Int).SetString(v, 10); !ok {
			return "", fmt.Errorf("invalid integer bound %q", v)
		}
		if isWideIntType(typeName) {
			return "to" + typeName + "('" + v + "')", nil
		}
		return v, nil
	case keyFloat, keyDecimal:
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return "", fmt.Errorf("invalid float bound %q", v)
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", fmt.Errorf("non-finite float bound %q", v)
		}
		return strconv.FormatFloat(f, 'g', -1, 64), nil
	case keyDateTime64Milli, keyDateTime64Micro, keyDateTime64Nano:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return "", fmt.Errorf("invalid datetime64 bound %q", v)
		}
		// A fromUnixTimestamp64* call is an instant, not a wall-clock
		// string: it cannot be re-interpreted in the column's zone and
		// cannot collapse across a DST fall-back. The unit matches the
		// column precision bucket, so the value is exact.
		fn := map[keyKind]string{
			keyDateTime64Milli: "fromUnixTimestamp64Milli",
			keyDateTime64Micro: "fromUnixTimestamp64Micro",
			keyDateTime64Nano:  "fromUnixTimestamp64Nano",
		}[k]
		return fn + "(" + strconv.FormatInt(n, 10) + ")", nil
	case keyDateDays:
		days, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return "", fmt.Errorf("invalid date bound %q", v)
		}
		return quoteLiteral(time.Unix(days*86400, 0).UTC().Format("2006-01-02")), nil
	case keyDateSeconds:
		secs, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return "", fmt.Errorf("invalid datetime bound %q", v)
		}
		// Render as toDateTime(epoch), not a 'YYYY-MM-DD HH:MM:SS' string:
		// a string is interpreted in the column's timezone, so a UTC
		// formatted bound would shift by that offset on DateTime('Zone')
		// columns and silently drop rows at the band edges. The integer
		// expression compares epoch-to-epoch, zone-free and exact.
		return "toDateTime(" + strconv.FormatInt(secs, 10) + ")", nil
	}
	return quoteLiteral(v), nil
}

// firstKeyColumn extracts the first entry of a system.tables.sorting_key
// expression. Only a plain column name is usable: an expression key (e.g.
// `toDate(created)`, `a % 10`) cannot carry a range predicate with index
// pruning, so it is reported as absent.
func firstKeyColumn(sortingKey string) string {
	first := strings.TrimSpace(strings.SplitN(sortingKey, ",", 2)[0])
	if !validIdentifier(first) {
		return ""
	}
	return first
}

// queryStringColumn runs a metadata query returning exactly one string
// column ("v"), tolerant of missing rows. It works on both transports: HTTP
// returns JSONEachRow, the native path marshals its single column the same
// way (see nativeMetadata).
func (c *Client) queryStringColumn(ctx context.Context, query string) ([]string, error) {
	var out []string
	err := c.queryJSONLines(ctx, query, func(line []byte) error {
		var row struct {
			V string `json:"v"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		out = append(out, row.V)
		return nil
	})
	return out, err
}

// SliceBounds computes parts+1 ordered boundary literals for slicing an
// export of database.table on its first sorting-key column, filtered to
// dateRange's residual predicate. It returns nil when the table has no
// usable plain-column sorting key (the caller then falls back to date-only
// slicing) and when the bound set cannot be computed.
//
// Bounds are restricted to the date range so slice sizes reflect the rows
// actually exported, not the whole table's key space. Integer, date and
// DateTime64 keys divide [min, max] arithmetically — DateTime64 on its epoch
// integer, so a DST fall-back cannot collapse two distinct instants into one
// wall-clock boundary; 128/256-bit integer bounds render as to<Type>('v')
// casts because a bare literal past UInt64 parses as Float64 and rounds.
// Float/Decimal keys divide on big.Float (no overflow to ±Inf inside
// [min, max]), and a Float key holding NaN or ±Inf falls back to date
// slicing (min/max skip NaN, so a band plan would silently drop those
// rows). All other types are sampled by rank
// (see sampledBounds). Boundary literals are exact at the band ends: interior
// points may repeat (a skewed or low-cardinality column), which yields empty
// slices but never lost or duplicated rows.
func (c *Client) SliceBounds(ctx context.Context, database, table string, dateRange *DateRange, parts int) (*SortKey, error) {
	if dateRange == nil || parts < 1 {
		return nil, errors.New("SliceBounds requires a date range and at least one part")
	}
	if !validIdentifier(database) || !validIdentifier(table) {
		return nil, errors.New("invalid identifier")
	}
	keyColumn, err := c.sortingKeyColumn(ctx, database, table)
	if err != nil || keyColumn == "" {
		return nil, err
	}
	keyType, err := c.columnType(ctx, database, table, keyColumn)
	if err != nil {
		return nil, fmt.Errorf("resolve sorting key column %s: %w", keyColumn, err)
	}
	// A Nullable first key cannot be sliced by value bands: NULL matches no
	// `key >= a AND key < b` band, so its rows would drop out of every
	// slice. Fall back to date slicing for the whole table rather than
	// trying to bolt a NULL slice onto the band plan — a special NULL
	// slice would need its own non-overlap rule against every band and
	// buys little, since MergeTree rejects Nullable keys by default
	// anyway (allow_nullable_key opt-in only).
	if strings.HasPrefix(strings.TrimSpace(keyType), "Nullable(") {
		logging.Default().Infof("clickhouse", "表 %s.%s 首排序键 %s 为 Nullable，回退日期切片以避免遗漏 NULL 行", database, table, keyColumn)
		return nil, nil
	}
	kind := boundKind(unwrapType(keyType))
	if kind == keyUnsupported {
		return nil, nil
	}
	filter, err := c.residualPredicate(ctx, database, table, dateRange)
	if err != nil {
		return nil, err
	}
	bounds, err := c.keyBounds(ctx, database, table, keyColumn, kind, unwrapType(keyType), filter, parts)
	if err != nil || len(bounds) < 2 {
		return nil, err
	}
	return &SortKey{Column: keyColumn, Bounds: bounds}, nil
}

// sortingKeyColumn reads system.tables.sorting_key and returns its first
// plain column name, or "" when the table has no usable sorting key.
func (c *Client) sortingKeyColumn(ctx context.Context, database, table string) (string, error) {
	rows, err := c.queryStringColumn(ctx, "SELECT sorting_key AS v FROM system.tables WHERE database="+quoteLiteral(database)+" AND name="+quoteLiteral(table))
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", nil
	}
	return firstKeyColumn(rows[0]), nil
}

// residualPredicate renders the date-range filter used both to scope the
// bound queries and (by ExportTable) as the export's own residual predicate.
func (c *Client) residualPredicate(ctx context.Context, database, table string, r *DateRange) (string, error) {
	columnType, err := c.columnType(ctx, database, table, r.Column)
	if err != nil {
		return "", fmt.Errorf("resolve type of %s.%s: %w", table, r.Column, err)
	}
	return datePredicate(r, columnType)
}

// keyBounds produces parts+1 ordered literals. Numeric and date kinds take
// the metadata-index-only [min, max] and divide it evenly (DateTime64 on its
// epoch integer); text kinds fetch min/max plus interior points sampled at
// row ranks total/parts apart.
func (c *Client) keyBounds(ctx context.Context, database, table, col string, kind keyKind, typeName, filter string, parts int) ([]string, error) {
	name, err := qualified(database, table)
	if err != nil {
		return nil, err
	}
	key := quoteIdentifier(col)
	where := " WHERE " + filter
	if kind == keyText {
		bounds, err := c.sampledBounds(ctx, name, key, where, parts)
		if err != nil {
			// The window-function sample needs ClickHouse 23+. On an older
			// server, degrade this table to date slicing rather than fail
			// the whole backup — the cost is documented: each slice scans
			// the full table because the date predicate cannot prune.
			logging.Default().Warnf("clickhouse", "表 %s 排序键 %s 采样失败，回退日期切片：%v", name, col, err)
			return nil, nil
		}
		return bounds, nil
	}
	return c.intervalBounds(ctx, name, key, where, kind, typeName, parts)
}

// intervalBounds computes boundaries by dividing [min, max] into equal
// steps. min/max on an integer or date column are served from the part
// index, so this adds no table scan. Exact integer math keeps UInt64+
// boundaries precise; float bounds interpolate with big.Float — a float64
// difference between two finite extremes would overflow to ±Inf and poison
// every interior bound with NaN (band ends stay the exact min/max).
func (c *Client) intervalBounds(ctx context.Context, name, key, where string, kind keyKind, typeName string, parts int) ([]string, error) {
	expr := kind.numericBoundExpr(key)
	bound := func(agg string) (string, bool, error) {
		rows, err := c.queryStringColumn(ctx, "SELECT toString("+agg+"("+expr+")) AS v FROM "+name+where)
		if err != nil || len(rows) == 0 || rows[0] == "" {
			return "", false, err
		}
		return rows[0], true, nil
	}
	var lo, hi string
	if kind == keyFloat {
		// Float keys need the non-finite guard in finiteFloatBounds; an
		// empty result there means "fall back", not "no rows".
		var err error
		lo, hi, err = c.finiteFloatBounds(ctx, name, expr, where)
		if err != nil {
			return nil, err
		}
		if lo == "" || hi == "" {
			return nil, nil
		}
	} else {
		var ok bool
		var err error
		if lo, ok, err = bound("min"); err != nil || !ok {
			return nil, err
		}
		if hi, ok, err = bound("max"); err != nil || !ok {
			return nil, err
		}
	}
	var out []string
	if kind == keyFloat || kind == keyDecimal {
		// big.Float, not float64: the gap between two finite float64 bounds
		// can exceed the float64 range ([-1e308, 1e308] gives a +Inf step)
		// and every interior bound would collapse to NaN — an export that
		// fails outright rather than slices poorly. big.Float interpolation
		// stays inside [lo, hi], so each result converts back into the
		// finite float64 range losslessly.
		loF, ok := new(big.Float).SetString(lo)
		if !ok || loF.IsInf() {
			return nil, fmt.Errorf("invalid lower bound %q", lo)
		}
		hiF, ok := new(big.Float).SetString(hi)
		if !ok || hiF.IsInf() {
			return nil, fmt.Errorf("invalid upper bound %q", hi)
		}
		step := new(big.Float).Sub(hiF, loF)
		step.Quo(step, new(big.Float).SetInt64(int64(parts)))
		cur := new(big.Float).Copy(loF)
		for i := 0; i <= parts; i++ {
			v := new(big.Float).Copy(cur)
			if i == parts {
				v.Copy(hiF) // keep the band end exact
			}
			f64, _ := v.Float64()
			out = append(out, strconv.FormatFloat(f64, 'g', -1, 64))
			cur.Add(cur, step)
		}
		return out, nil
	}
	loI, ok := new(big.Int).SetString(lo, 10)
	if !ok {
		return nil, fmt.Errorf("invalid lower bound %q", lo)
	}
	hiI, ok := new(big.Int).SetString(hi, 10)
	if !ok {
		return nil, fmt.Errorf("invalid upper bound %q", hi)
	}
	span := new(big.Int).Sub(hiI, loI)
	if span.Sign() < 0 {
		return nil, fmt.Errorf("inverted bounds %q..%q", lo, hi)
	}
	step, rem := new(big.Int).QuoRem(span, big.NewInt(int64(parts)), new(big.Int))
	// Distribute the remainder across the earliest slices (floor + one extra
	// each), so boundaries stay strictly increasing whenever span >= parts.
	extra := int(rem.Int64())
	cur := new(big.Int).Set(loI)
	for i := 0; i <= parts; i++ {
		v := new(big.Int).Set(cur)
		if i == parts {
			v.Set(hiI) // keep the band end exact regardless of remainder
		}
		lit, err := kind.boundLiteral(typeName, v.String())
		if err != nil {
			return nil, err
		}
		out = append(out, lit)
		cur.Add(cur, step)
		if i < extra {
			cur.Add(cur, big.NewInt(1))
		}
	}
	return out, nil
}

// finiteFloatBounds returns the min/max of a Float key column, or empty
// strings when the column holds any NaN or ±Inf value.
//
// min()/max() skip NaN, so a column of [0, 1, NaN] reports 0..1 and the NaN
// row falls outside every closed band — a silent row loss. ±Inf would render
// as "-Inf"/"+Inf" literals that ClickHouse rejects. Both cases are detected
// in the same aggregate scan that computes the bounds, and the caller then
// degrades to date slicing, which keeps the backup complete at the documented
// cost instead of dropping rows.
func (c *Client) finiteFloatBounds(ctx context.Context, name, expr, where string) (string, string, error) {
	var lo, hi, nonFinite string
	query := "SELECT toString(min(" + expr + ")) AS lo, toString(max(" + expr + ")) AS hi, " +
		"toString(countIf(NOT isFinite(" + expr + "))) AS nf FROM " + name + where
	err := c.queryJSONLines(ctx, query, func(line []byte) error {
		var row struct {
			Lo string `json:"lo"`
			Hi string `json:"hi"`
			NF string `json:"nf"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		lo, hi, nonFinite = row.Lo, row.Hi, row.NF
		return nil
	})
	if err != nil || lo == "" || hi == "" {
		return "", "", err
	}
	if n := strings.TrimSpace(nonFinite); n != "" && n != "0" {
		logging.Default().Infof("clickhouse", "表 %s 排序键含 %s 个 NaN/Inf 值，回退日期切片以避免遗漏行", name, n)
		return "", "", nil
	}
	for _, v := range []string{lo, hi} {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			logging.Default().Infof("clickhouse", "表 %s 排序键边界 %q 非有限，回退日期切片", name, v)
			return "", "", nil
		}
	}
	return lo, hi, nil
}

// sampledBounds renders boundaries for kinds without ordered arithmetic.
// The quantile family (quantiles, quantileExact, ...) rejects String
// arguments with ILLEGAL_TYPE_OF_ARGUMENT, and sampling each interior point
// with its own ORDER BY key LIMIT 1 OFFSET branch rescans the key column
// once per slice (read_rows grows with parts×rows — measured 888k reads
// for 200k rows at 8 slices). Instead one count() fixes the row ranks and
// a single window query — SELECT key, row_number() OVER (ORDER BY key)
// filtered by i IN (ranks) — walks the key column once, emitting every
// boundary in server key order, which is never the client's lexicographic
// order for UUID/IPv4. Window functions are GA in ClickHouse 23+; if the
// query fails (old server), SliceBounds degrades to date slicing at the
// documented cost rather than failing the backup.
func (c *Client) sampledBounds(ctx context.Context, name, key, where string, parts int) ([]string, error) {
	counts, err := c.queryStringColumn(ctx, "SELECT toString(count()) AS v FROM "+name+where)
	if err != nil || len(counts) == 0 || counts[0] == "" {
		return nil, err
	}
	total, ok := new(big.Int).SetString(counts[0], 10)
	if !ok {
		return nil, fmt.Errorf("invalid row count %q", counts[0])
	}
	if total.Sign() == 0 {
		return nil, nil
	}
	// rank_i = 1 + floor((total-1) * i / parts) spreads parts+1 positions
	// evenly across [1, total]; big.Int keeps multi-billion-row tables
	// exact. Duplicate ranks only appear when total < parts+1 — then
	// several bands share a bound (empty slices), which still tiles.
	ranks := make([]int64, parts+1)
	one := big.NewInt(1)
	list := make([]string, 0, parts+1)
	seen := map[int64]bool{}
	for i := 0; i <= parts; i++ {
		r := new(big.Int).Sub(total, one)
		r.Mul(r, big.NewInt(int64(i)))
		r.Quo(r, big.NewInt(int64(parts)))
		r.Add(r, one)
		if !r.IsInt64() {
			return nil, fmt.Errorf("row rank %s overflows int64", r.String())
		}
		ranks[i] = r.Int64()
		if !seen[ranks[i]] {
			seen[ranks[i]] = true
			list = append(list, strconv.FormatInt(ranks[i], 10))
		}
	}
	// toInt64(i) matters: row_number() is UInt64, which ClickHouse JSON
	// serializes quoted ("i":"25000") unless a setting is flipped; Int64
	// is emitted as a plain number, and the client also tolerates the
	// quoted form so neither depends on server output settings.
	q := "SELECT toString(" + key + ") AS v, toInt64(i) AS i FROM (SELECT " + key + ", row_number() OVER (ORDER BY " + key + ") AS i FROM " + name + where + ") WHERE i IN (" + strings.Join(list, ", ") + ") ORDER BY i"
	rows, err := c.queryIndexedStrings(ctx, q)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, parts+1)
	last := ""
	have := false
	for i := 0; i <= parts; i++ {
		// The map must be presence-checked, not value-checked: '' is a
		// legitimate String key (bound ''), distinct from a rank that
		// returned no row because it vanished between count() and sample.
		v, ok := rows[ranks[i]]
		if !ok {
			v = last // row vanished between count() and sample: reuse the previous point
		} else {
			have = true
		}
		if !have {
			continue
		}
		last = v
		out = append(out, quoteLiteral(v))
	}
	if len(out) < 2 {
		return nil, nil
	}
	return out, nil
}

// queryIndexedStrings runs a query returning (v, i) pairs — toString(v)
// plus a rank ordinal — and returns them as i -> v. The ordinal may arrive
// either as a JSON number or, when the server serializes a 64-bit integer
// quoted, as a JSON string of digits; both are decoded as exact int64
// (never float64, which would silently round ranks above 2^53). Rows with
// unexpected shape fail the scan rather than silently shifting the
// boundary map.
func (c *Client) queryIndexedStrings(ctx context.Context, query string) (map[int64]string, error) {
	out := map[int64]string{}
	err := c.queryJSONLines(ctx, query, func(line []byte) error {
		var row struct {
			V string          `json:"v"`
			I json.RawMessage `json:"i"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		i, err := decodeQuotedInt(row.I)
		if err != nil {
			return err
		}
		out[i] = row.V
		return nil
	})
	return out, err
}

// decodeQuotedInt parses a JSON integer that may be either a number
// (12345) or a quoted string ("12345"). Int64 only — no float path.
func decodeQuotedInt(raw json.RawMessage) (int64, error) {
	s := string(bytes.TrimSpace(raw))
	if strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`) && len(s) > 1 {
		var inner string
		if err := json.Unmarshal(raw, &inner); err != nil {
			return 0, err
		}
		s = inner
	}
	return strconv.ParseInt(s, 10, 64)
}

// predicate renders the band predicate for export. Bounds arrive as literals
// already rendered for the column's type by SliceBounds; they are trusted as
// manifest state (the manifest is the task's own persisted plan), so a
// structural check guards against a hand-edited or corrupted manifest —
// but the check is by SHAPE, not content: a quoted bound may legally hold
// semicolons, quotes and backslashes ('a;b', 'it\'s'), while a bare bound
// may only be a number or toDateTime(<n>). Anything malformed fails fast
// instead of silently widening a slice into a full scan.
func (k *KeyRange) predicate() (string, error) {
	if !validIdentifier(k.Column) || k.From == "" || k.To == "" {
		return "", errors.New("invalid sort-key slice bounds")
	}
	for _, bound := range []string{k.From, k.To} {
		if !validBoundLiteral(bound) {
			return "", fmt.Errorf("invalid sort-key bound literal %q", bound)
		}
	}
	key := quoteIdentifier(k.Column)
	upper := " < "
	if k.EndInclusive {
		upper = " <= "
	}
	return key + " >= " + k.From + " AND " + key + upper + k.To, nil
}

var (
	// bareBoundRE covers every unquoted literal SliceBounds renders:
	// signed integers, float64 (incl. exponent), toDateTime(epoch), the
	// DateTime64 epoch constructors (milli/micro/nano), and the wide-integer
	// casts toInt*/toUInt*('n') — the cast argument is a QUOTED exact
	// decimal: a bare argument past UInt64 is parsed as Float64 before the
	// cast runs and silently rounds the boundary.
	bareBoundRE = regexp.MustCompile(`^(?:toDateTime\(-?\d+\)|fromUnixTimestamp64(?:Milli|Micro|Nano)\(-?\d+\)|toU?Int(?:8|16|32|64|128|256)\('-?\d+'\)|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)$`)
)

// validBoundLiteral accepts a bare numeric/toDateTime literal or a
// well-formed single-quoted string produced by quoteLiteral: any character
// may appear inside — semicolons included — with backslash escapes and no
// unescaped quote. The grammar is exactly what quoteLiteral can emit, so a
// rendered bound always validates and a tampered manifest field cannot
// smuggle raw SQL through.
func validBoundLiteral(bound string) bool {
	if bareBoundRE.MatchString(bound) {
		return true
	}
	if len(bound) < 2 || bound[0] != '\'' || bound[len(bound)-1] != '\'' {
		return false
	}
	inner := bound[1 : len(bound)-1]
	for i := 0; i < len(inner); i++ {
		switch inner[i] {
		case '\\':
			i++ // escape consumes the next byte, whatever it is
		case '\'':
			return false // a raw quote inside a quoted literal is malformed
		}
	}
	return true
}
