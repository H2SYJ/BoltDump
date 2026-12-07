package clickhouse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"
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
	keyUnsupported keyKind = iota
	keyInteger             // Int*/UInt*: exact big-int interval math, bare literals
	keyFloat               // Float*/Decimal*: float64 interval math, bare literals
	keyDateDays            // Date/Date32: toInt32 days, 'YYYY-MM-DD' literals
	keyDateSeconds         // DateTime (any zone): toInt64 epoch seconds, 'YYYY-MM-DD HH:MM:SS' literals
	keyText                // everything else: min/max + ordered offset sample, quoted literals
)

// boundKind classifies an unwrapped type for boundary computation.
// DateTime64 stays text: its subsecond precision does not survive an
// epoch-integer round trip, so its bounds come from rank sampling.
func boundKind(unwrapped string) keyKind {
	switch baseDateType(unwrapped) {
	case "Date", "Date32":
		return keyDateDays
	case "DateTime":
		return keyDateSeconds
	case "DateTime64":
		return keyText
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
		return keyFloat
	}
	return keyText
}

func validIntSize(s string) bool {
	switch s {
	case "8", "16", "32", "64", "128", "256":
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
	case keyFloat:
		return "toFloat64(" + col + ")"
	}
	return col
}

// boundLiteral renders one computed boundary as a ClickHouse literal of the
// column's comparison type. Integer/float bounds render bare (never quoted:
// quoting would change a UInt64 band predicate into a string comparison and
// void the index pruning this exists for); date-family and text bounds are
// quoted strings, which ClickHouse converts against the column type in the
// column's own timezone — the same rule datePredicate relies on.
func (k keyKind) boundLiteral(v string) (string, error) {
	switch k {
	case keyInteger:
		if _, ok := new(big.Int).SetString(v, 10); !ok {
			return "", fmt.Errorf("invalid integer bound %q", v)
		}
		return v, nil
	case keyFloat:
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return "", fmt.Errorf("invalid float bound %q", v)
		}
		return strconv.FormatFloat(f, 'g', -1, 64), nil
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
		return quoteLiteral(time.Unix(secs, 0).UTC().Format("2006-01-02 15:04:05")), nil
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
// actually exported, not the whole table's key space. Integer and date keys
// divide [min, max] arithmetically; Float/Decimal keys divide on float64;
// all other types are sampled by rank (see sampledBounds). Boundary literals
// are exact at the band ends: interior points may repeat (a skewed or
// low-cardinality column), which yields empty slices but never lost or
// duplicated rows.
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
	kind := boundKind(unwrapType(keyType))
	if kind == keyUnsupported {
		return nil, nil
	}
	filter, err := c.residualPredicate(ctx, database, table, dateRange)
	if err != nil {
		return nil, err
	}
	bounds, err := c.keyBounds(ctx, database, table, keyColumn, kind, filter, parts)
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
	return c.datePredicate(ctx, r, columnType)
}

// keyBounds produces parts+1 ordered literals. Numeric and date kinds take
// the metadata-index-only [min, max] and divide it evenly; text kinds fetch
// min/max plus interior points sampled at row ranks total/parts apart.
func (c *Client) keyBounds(ctx context.Context, database, table, col string, kind keyKind, filter string, parts int) ([]string, error) {
	name, err := qualified(database, table)
	if err != nil {
		return nil, err
	}
	key := quoteIdentifier(col)
	where := " WHERE " + filter
	if kind == keyText {
		return c.sampledBounds(ctx, name, key, where, parts)
	}
	return c.intervalBounds(ctx, name, key, where, kind, parts)
}

// intervalBounds computes boundaries by dividing [min, max] into equal
// steps. min/max on an integer or date column are served from the part
// index, so this adds no table scan. Exact integer math keeps UInt64+
// boundaries precise; float bounds accept float64 rounding at interior
// points (band ends stay the exact min/max).
func (c *Client) intervalBounds(ctx context.Context, name, key, where string, kind keyKind, parts int) ([]string, error) {
	expr := kind.numericBoundExpr(key)
	bound := func(agg string) (string, bool, error) {
		rows, err := c.queryStringColumn(ctx, "SELECT toString("+agg+"("+expr+")) AS v FROM "+name+where)
		if err != nil || len(rows) == 0 || rows[0] == "" {
			return "", false, err
		}
		return rows[0], true, nil
	}
	lo, ok, err := bound("min")
	if err != nil || !ok {
		return nil, err
	}
	hi, ok, err := bound("max")
	if err != nil || !ok {
		return nil, err
	}
	var out []string
	if kind == keyFloat {
		loF, err := strconv.ParseFloat(lo, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid lower bound %q", lo)
		}
		hiF, err := strconv.ParseFloat(hi, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid upper bound %q", hi)
		}
		step := (hiF - loF) / float64(parts)
		for i := 0; i <= parts; i++ {
			v := loF + step*float64(i)
			if i == parts {
				v = hiF // keep the band end exact
			}
			out = append(out, strconv.FormatFloat(v, 'g', -1, 64))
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
		lit, err := kind.boundLiteral(v.String())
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

// sampledBounds renders boundaries for kinds without ordered arithmetic:
// exact min/max for the band ends plus interior points sampled by rank. The
// quantile family (quantiles, quantileExact, ...) rejects String arguments
// with ILLEGAL_TYPE_OF_ARGUMENT, so text keys cannot use it; instead one
// count() fixes the row offsets and a single UNION ALL of (SELECT ... ORDER
// BY key LIMIT 1 OFFSET o) branches fetches every interior boundary in one
// round trip, ORDER BY i making each position unambiguous. Ordering inside
// each branch keeps the sample deterministic and ascending, so the caller
// never has to re-sort literals (lexicographic order is not the column's
// order for UUID/IPv4 etc.).
func (c *Client) sampledBounds(ctx context.Context, name, key, where string, parts int) ([]string, error) {
	bound := func(agg string) (string, bool, error) {
		rows, err := c.queryStringColumn(ctx, "SELECT toString("+agg+"("+key+")) AS v FROM "+name+where)
		if err != nil || len(rows) == 0 || rows[0] == "" {
			return "", false, err
		}
		return rows[0], true, nil
	}
	lo, ok, err := bound("min")
	if err != nil || !ok {
		return nil, err
	}
	hi, ok, err := bound("max")
	if err != nil || !ok {
		return nil, err
	}
	out := []string{quoteLiteral(lo)}
	if parts > 1 {
		counts, err := c.queryStringColumn(ctx, "SELECT toString(count()) AS v FROM "+name+where)
		if err != nil {
			return nil, err
		}
		if len(counts) == 0 || counts[0] == "" {
			return nil, nil
		}
		total, ok := new(big.Int).SetString(counts[0], 10)
		if !ok {
			return nil, fmt.Errorf("invalid row count %q", counts[0])
		}
		branches := make([]string, 0, parts-1)
		for i := 1; i < parts; i++ {
			// offset_i = floor(total * i / parts), computed with big.Int so
			// multi-billion-row tables stay exact; duplicates are harmless
			// (an empty band keeps the tiling, never loses a row).
			off := new(big.Int).Mul(total, big.NewInt(int64(i)))
			off.Quo(off, big.NewInt(int64(parts)))
			branches = append(branches, fmt.Sprintf(
				"(SELECT %d AS i, %s AS v FROM %s%s ORDER BY %s LIMIT 1 OFFSET %s)",
				i, key, name, where, key, off.String()))
		}
		q := "SELECT toString(v) AS v, i FROM (" + strings.Join(branches, " UNION ALL ") + ") ORDER BY i"
		rows, err := c.queryIndexedStrings(ctx, q)
		if err != nil {
			return nil, err
		}
		last := ""
		for i := 1; i < parts; i++ {
			v := rows[i]
			if v == "" {
				v = last // row vanished between count() and sample: reuse the previous point
			}
			if v == "" {
				continue
			}
			last = v
			out = append(out, quoteLiteral(v))
		}
	}
	out = append(out, quoteLiteral(hi))
	if len(out) < 2 {
		return nil, nil
	}
	return out, nil
}

// queryIndexedStrings runs a query returning (v, i) pairs — toString(v) plus
// an ordinal literal — and returns them as i -> v. Rows with unexpected
// shape fail the scan rather than silently shifting the boundary map.
func (c *Client) queryIndexedStrings(ctx context.Context, query string) (map[int]string, error) {
	out := map[int]string{}
	err := c.queryJSONLines(ctx, query, func(line []byte) error {
		var row struct {
			V string `json:"v"`
			I int    `json:"i"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		out[row.I] = row.V
		return nil
	})
	return out, err
}

// predicate renders the band predicate for export. Bounds arrive as literals
// already rendered for the column's type by SliceBounds; they are trusted as
// manifest state (the manifest is the task's own persisted plan), so only a
// structural check — identifier column and non-empty, non-triple-quoted
// bounds — is applied here. Anything malformed fails fast instead of
// silently widening a slice into a full scan.
func (k *KeyRange) predicate() (string, error) {
	if !validIdentifier(k.Column) || k.From == "" || k.To == "" {
		return "", errors.New("invalid sort-key slice bounds")
	}
	for _, bound := range []string{k.From, k.To} {
		if strings.ContainsAny(bound, ";") {
			return "", errors.New("invalid sort-key bound literal")
		}
	}
	key := quoteIdentifier(k.Column)
	upper := " < "
	if k.EndInclusive {
		upper = " <= "
	}
	return key + " >= " + k.From + " AND " + key + upper + k.To, nil
}
