package clickhouse

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/H2SYJ/BoltDump/internal/logging"
)

// Source is the data-source boundary. Backup and restore services depend on
// this interface, not on ClickHouse HTTP details, so another source can be
// added without changing desktop or scheduling code.
type Source interface {
	Name() string
	ListTables(context.Context, string) ([]string, error)
	CreateStatement(context.Context, string, string) (string, error)
	ExportTable(context.Context, string, string, *DateRange, io.Writer) (int64, int64, error)
	// DateColumn reports the resolved day semantics of a date-range column:
	// its base type and the timezone whose natural days define "one day" —
	// the declared zone of DateTime('Zone')/DateTime64(P,'Zone'), else the
	// source session timezone. It also reports whether the range column
	// needs timezone-independent serialization.
	DateColumn(context.Context, string, string, string) (*DateColumn, error)
	ExistingTables(context.Context, string) (map[string]bool, error)
	Execute(context.Context, string) error
	InsertJSONEachRow(context.Context, string, string, io.Reader) error
}

type DateRange struct {
	Column string
	From   time.Time
	To     time.Time
	// Zone is the calendar zone for interpreting Date/Date32 bounds. A nil
	// Zone keeps the legacy UTC interpretation. DateTime bounds represent
	// instants independently of Zone.
	Zone *time.Location
	// EpochDateColumn serializes the range column as integer epoch ticks
	// when the session and stored column use different wall clocks.
	EpochDateColumn bool
}

// Param is a connection-level key/value pair sent with every request of its
// connection. Values may be sensitive: they are never written to logs and are
// redacted from diagnostics. The unexported system flag marks parameters the
// client itself registered (see Config.SystemParams): only those may be
// dropped and retried when the server reports them as unknown settings.
type Param struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	system bool
}

type Config struct {
	TLS      bool   `json:"tls,omitempty"`
	Verify   bool   `json:"verify,omitempty"`
	URL      string `json:"url"`
	Database string `json:"database"`
	Username string `json:"username"`
	Password string `json:"password"`
	// Params are user-configured connection parameters: explicit user
	// intent. A server rejection (Code 115 unknown setting) reaches the user
	// verbatim — these parameters are never silently dropped.
	Params []Param `json:"params,omitempty"`
	// SessionTimezone is the 数据时区 (data timezone): the app-level
	// session_timezone sent with every request of this connection so that
	// natural-day slicing, literal interpretation and exported wall clocks
	// all share one consistent zone. It is a system-level parameter: a
	// server that predates the setting (22.8 and earlier) drops it and
	// retries instead of failing the task. A session_timezone the user
	// configured is explicit intent and wins over it — that parameter is
	// kept verbatim and its rejection reaches the user.
	SessionTimezone string `json:"-"`
	// SystemParams is the architectural hook for parameters the client
	// itself must send (never the UI): when the server rejects one as an
	// unknown setting it is dropped and the request retried once, so an
	// instance that lacks the setting stays usable. The app registers one
	// today — session_timezone from SessionTimezone — and the field is
	// never serialized or persisted.
	SystemParams []Param `json:"-"`
}

type Client struct {
	cfg      Config
	baseURL  *url.URL
	username string
	password string
	params   []Param
	http     *http.Client

	mu       sync.Mutex
	excluded map[string]bool
	// Metadata cached for the lifetime of this connection. Session and
	// server timezones can differ even on the same connection.
	colTypes            map[string]string
	sessionTZ           *time.Location
	serverTZ            *time.Location
	serverTZUnavailable bool
	// dataTZ is Config.SessionTimezone as a location, and sessionTZDropped
	// records that the server rejected the auto-appended session_timezone
	// parameter. Together they keep "one day" on the configured data
	// timezone after that downgrade instead of silently following the
	// server's session default.
	dataTZ           *time.Location
	sessionTZDropped bool
}

func Normalize(cfg Config) (Config, error) {
	raw := strings.TrimSpace(cfg.URL)
	if raw == "" {
		raw = "http://127.0.0.1:8123"
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return Config{}, errors.New("连接地址无效，请检查协议、主机与端口")
	}
	if u.Scheme == "clickhouse" {

		if u.User != nil {
			cfg.Username = u.User.Username()
			if p, ok := u.User.Password(); ok {
				cfg.Password = p
			}
			u.User = nil
		}
		if db := strings.TrimPrefix(u.Path, "/"); db != "" {
			if !validIdentifier(db) {
				return Config{}, errors.New("数据库名称无效")
			}
			cfg.Database = db
		}
		u.Path = ""
		u.RawPath = ""
	}
	if (u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "clickhouse") || u.User != nil {
		return Config{}, errors.New("请使用 HTTP、HTTPS 或 clickhouse:// 地址")
	}
	clean := func(in []Param) []Param {
		// nil (the key absent from the request) is distinct from an explicit
		// empty list: absence inherits the preset's parameters at the API
		// boundary, emptiness is user intent and never inherits.
		if in == nil {
			return nil
		}
		out := make([]Param, 0, len(in))
		// Rows with an empty or duplicate key are left out of every request,
		// mirroring the UI rule that such rows are never sent; a repeated key
		// keeps the later value.
		for _, p := range in {
			key := strings.TrimSpace(p.Key)
			if key == "" {
				continue
			}
			kept := false
			for i, prev := range out {
				if strings.EqualFold(prev.Key, key) {
					out[i] = Param{Key: key, Value: p.Value}
					kept = true
					break
				}
			}
			if !kept {
				out = append(out, Param{Key: key, Value: p.Value})
			}
		}
		return out
	}
	cfg.Params = clean(cfg.Params)
	cfg.SystemParams = clean(cfg.SystemParams)
	cfg.URL = u.String()
	return cfg, nil
}
func NewClient(cfg Config) (*Client, error) {
	cfg, err := Normalize(cfg)
	if err != nil {
		return nil, err
	}
	u, _ := url.Parse(cfg.URL)
	var params []Param
	params = append(params, slices.Clone(cfg.Params)...)
	var dataTZ *time.Location
	if cfg.SessionTimezone != "" {
		if loc, err := time.LoadLocation(cfg.SessionTimezone); err == nil {
			dataTZ = loc
		}
		// 数据时区 is an app-level setting, so its parameter is registered at
		// system level: only that kind may be dropped and retried when a
		// server predating session_timezone (22.8 and earlier) rejects it
		// with Code 115. A session_timezone the user typed is explicit
		// intent — it stays on the wire untouched, and a rejection reaches
		// the user verbatim — so the automatic parameter is added only when
		// the user did not configure one.
		userSessionZone := false
		for _, p := range params {
			if strings.EqualFold(p.Key, "session_timezone") {
				userSessionZone = true
				break
			}
		}
		if !userSessionZone {
			params = append(params, Param{Key: "session_timezone", Value: cfg.SessionTimezone, system: true})
		}
	}
	for _, p := range cfg.SystemParams {
		params = append(params, Param{Key: p.Key, Value: p.Value, system: true})
	}
	return &Client{cfg: cfg, baseURL: u, username: cfg.Username, password: cfg.Password, params: params, excluded: map[string]bool{}, dataTZ: dataTZ, http: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

var unknownSettingRE = regexp.MustCompile(`(?i)unknown setting\s+'?([A-Za-z0-9_.]+)'?`)

// unknownSetting extracts the rejected parameter name from a ClickHouse
// "Unknown setting" error (Code 115). It reports the empty string when the
// error carries another cause.
func unknownSetting(message string) string {
	match := unknownSettingRE.FindStringSubmatch(message)
	if match == nil {
		return ""
	}
	// Some servers (22.8 included) format the diagnostic as
	// "Unknown setting session_timezone. (UNKNOWN_SETTING)", so the greedy
	// capture keeps the sentence-ending period. A setting name never ends in
	// punctuation; without trimming, the drop-and-retry would not recognise
	// the key it registered and the compatibility downgrade would never run.
	return strings.TrimRight(match[1], ".")
}

// exclude marks a system-level connection parameter as unsupported by this
// server. Once excluded the key is left out of every later request of this
// client, so a learned exclusion never costs another failure. User-configured
// parameters are explicit user intent: they are never excluded, their errors
// reach the user verbatim.
func (c *Client) exclude(key string) bool {
	for _, p := range c.params {
		if !strings.EqualFold(p.Key, key) || !p.system {
			continue
		}
		isSessionZone := strings.EqualFold(p.Key, "session_timezone")
		c.mu.Lock()
		already := c.excluded[p.Key]
		c.excluded[p.Key] = true
		if isSessionZone {
			c.sessionTZDropped = true
		}
		dataTZ := c.dataTZ
		c.mu.Unlock()
		if isSessionZone && !already && dataTZ != nil {
			// One line per connection: exclude runs once per key, so a
			// resumed task does not repeat the warning for every slice.
			logging.Default().Warnf("ClickHouse", "服务端不支持 session_timezone 参数（22.8 及更早版本），本次连接已降级：自然日仍按数据时区 %s 划分，无时区 DateTime 列按 epoch 数值导出以保证恢复后数值一致。实例 %s", c.cfg.SessionTimezone, c.endpointID())
		}
		return true
	}
	return false
}

func (c *Client) activeParams() []Param {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []Param
	for _, p := range c.params {
		if !c.excluded[p.Key] {
			out = append(out, p)
		}
	}
	return out
}

func (c *Client) RequireAtomicDatabase(ctx context.Context, db string) error {
	if !validIdentifier(db) {
		return errors.New("invalid database name")
	}
	var engine string
	err := c.queryJSONLines(ctx, "SELECT engine FROM system.databases WHERE name="+quoteLiteral(db), func(line []byte) error {
		var row struct {
			Engine string `json:"engine"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		engine = row.Engine
		return nil
	})
	if err != nil {
		return err
	}
	if engine == "" {
		return fmt.Errorf("target database %q does not exist", db)
	}
	if engine != "Atomic" {
		return fmt.Errorf("restore requires Atomic database, target database %q has engine %s", db, engine)
	}
	return nil
}

func (c *Client) TableUUID(ctx context.Context, db, table string) (string, error) {
	if !validIdentifier(db) || !validIdentifier(table) {
		return "", errors.New("invalid identifier")
	}
	var uuid string
	err := c.queryJSONLines(ctx, "SELECT toString(uuid) AS id FROM system.tables WHERE database="+quoteLiteral(db)+" AND name="+quoteLiteral(table), func(line []byte) error {
		var row struct{ ID string }
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		uuid = row.ID
		return nil
	})
	if err == nil && (uuid == "" || uuid == "00000000-0000-0000-0000-000000000000") {
		err = errors.New("restore requires Atomic database")
	}
	return uuid, err
}
func (c *Client) endpointID() string {
	if c.baseURL.Scheme == "clickhouse" && c.cfg.TLS {
		return c.baseURL.String() + "?tls=true"
	}
	return c.baseURL.String()
}
func (c *Client) Name() string {
	if c.baseURL.Scheme == "clickhouse" {
		return fmt.Sprintf("clickhouse-native:%x", sha256.Sum256([]byte(c.endpointID())))
	}
	return fmt.Sprintf("clickhouse-http:%x", sha256.Sum256([]byte(c.baseURL.String())))
}

// BackupOrigin identifies a saved profile, endpoint and account. Passwords are
// deliberately excluded: rotation doesn't change the principal or publish a verifier.
func (c *Client) BackupOrigin(profileID string) string {
	if profileID == "" {
		return ""
	}
	return fmt.Sprintf("profile-v1:%x", sha256.Sum256([]byte(profileID+"\x00"+c.endpointID()+"\x00"+c.username)))
}

func quoteIdentifier(value string) string {
	return "`" + strings.ReplaceAll(value, "`", "``") + "`"
}

func quoteLiteral(value string) string {
	// Backslashes escape first: a literal 'a\b' must keep its byte value,
	// not become a CH escape sequence. Single quotes then escape as \'.
	v := strings.ReplaceAll(value, "\\", "\\\\")
	return "'" + strings.ReplaceAll(v, "'", "\\'") + "'"
}

var identifierRE = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

func validIdentifier(value string) bool { return identifierRE.MatchString(value) }

// columnType returns the declared type of a column, cached per client.
// The lookup runs through the same transport as every other metadata
// query (HTTP JSONEachRow or native), so it works for both protocols.
func (c *Client) columnType(ctx context.Context, database, table, column string) (string, error) {
	key := database + "." + table + "." + column
	c.mu.Lock()
	if c.colTypes == nil {
		c.colTypes = map[string]string{}
	}
	if cached, ok := c.colTypes[key]; ok {
		c.mu.Unlock()
		return cached, nil
	}
	c.mu.Unlock()
	query := "SELECT type FROM system.columns WHERE database=" + quoteLiteral(database) + " AND table=" + quoteLiteral(table) + " AND name=" + quoteLiteral(column)
	var types []string
	err := c.queryJSONLines(ctx, query, func(line []byte) error {
		var row struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		if row.Type != "" {
			types = append(types, row.Type)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if len(types) == 0 {
		return "", fmt.Errorf("column %s.%s.%s not found", database, table, column)
	}
	colType := types[0]
	c.mu.Lock()
	c.colTypes[key] = colType
	c.mu.Unlock()
	return colType, nil
}

// Classify the server's error before redaction: even a password can overlap
// a function name. Only the sanitized diagnostic may reach the caller.
var unknownFunctionHTTP = regexp.MustCompile(`(?i)^Code:\s*46\.\s*DB::Exception:`)
var unknownFunctionName = regexp.MustCompile(`(?i)\bunknown function\s+['\x60"]?(\w+)`)
var errServerTimezoneUnavailable = errors.New("serverTimezone is unavailable")
var errFormatRowUnavailable = errors.New("formatRow is unavailable")

func classifyUnknownFunction(message string, diagnostic error) error {
	match := unknownFunctionName.FindStringSubmatch(message)
	if match != nil {
		switch strings.ToLower(match[1]) {
		case "servertimezone":
			return fmt.Errorf("%w: %w", errServerTimezoneUnavailable, diagnostic)
		case "formatrow":
			return fmt.Errorf("%w: %w", errFormatRowUnavailable, diagnostic)
		}
	}
	return diagnostic
}

// connectionZone resolves and caches either the session's natural-day zone
// or the server's zone used by stored DateTime columns without a declaration.
func (c *Client) connectionZone(ctx context.Context, server bool) (*time.Location, error) {
	cache, query := &c.sessionTZ, "SELECT timeZone() AS tz"
	if server {
		cache, query = &c.serverTZ, "SELECT serverTimezone() AS tz"
	}
	c.mu.Lock()
	loc := *cache
	unavailable := server && c.serverTZUnavailable
	c.mu.Unlock()
	if unavailable {
		return nil, errServerTimezoneUnavailable
	}
	if loc != nil {
		return loc, nil
	}
	var name string
	err := c.queryJSONLines(ctx, query, func(line []byte) error {
		var row struct {
			TZ string `json:"tz"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		if row.TZ != "" {
			name = row.TZ
		}
		return nil
	})
	if err != nil {
		// serverTimezone was introduced after 22.8. timeZone() can reflect
		// session settings or a user profile, so it is not proof of the
		// stored column's timezone. Signal the caller to serialize as epochs.
		if server && errors.Is(err, errServerTimezoneUnavailable) {
			c.mu.Lock()
			c.serverTZUnavailable = true
			c.mu.Unlock()
			return nil, errServerTimezoneUnavailable
		}
		return nil, fmt.Errorf("%s: %w", query, err)
	}
	if name == "" {
		return nil, fmt.Errorf("%s: empty timezone", query)
	}
	loc, err = time.LoadLocation(name)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	*cache = loc
	c.mu.Unlock()
	return loc, nil
}

// unwrapType strips Nullable/LowCardinality wrappers, returning the
// underlying declared type.
func unwrapType(declared string) string {
	t := strings.TrimSpace(declared)
	for {
		if strings.HasPrefix(t, "Nullable(") && strings.HasSuffix(t, ")") {
			t = t[len("Nullable(") : len(t)-1]
			continue
		}
		if strings.HasPrefix(t, "LowCardinality(") && strings.HasSuffix(t, ")") {
			t = t[len("LowCardinality(") : len(t)-1]
			continue
		}
		break
	}
	return t
}

// baseDateType reports the date-family classification of an unwrapped
// type: Date, Date32, DateTime or DateTime64. Anything else is reported
// as "", letting the caller reject it.
func baseDateType(t string) string {
	if t == "Date" || t == "Date32" {
		return t
	}
	if t == "DateTime" || strings.HasPrefix(t, "DateTime(") {
		return "DateTime"
	}
	if t == "DateTime64" || strings.HasPrefix(t, "DateTime64(") {
		return "DateTime64"
	}
	return ""
}

var datetimeZoneRE = regexp.MustCompile(`^DateTime(?:64)?\(\s*(?:\d+\s*,\s*)?'([A-Za-z0-9_./+-]+)'\s*\)`)

// declaredZone extracts the explicit timezone of DateTime('Zone') or
// DateTime64(P,'Zone'); returns "" when the type declares none, in which
// case the server timezone applies.
func declaredZone(unwrapped string) string {
	m := datetimeZoneRE.FindStringSubmatch(unwrapped)
	if m == nil {
		return ""
	}
	return m[1]
}

// datePredicate builds the WHERE predicate for a ranged export. The
// literal shape and its interpretation zone both depend on the column's
// declared type:
//   - Date/Date32 columns hold whole days only, so each bound only
//     supplies a calendar-day label; the literal is 'YYYY-MM-DD' rendered
//     in the interpretation zone. A bound must still sit on a day boundary
//     in that zone — the first valid instant of a local day. That is a
//     local midnight normally, but on a day whose midnight is skipped by a
//     timezone shift (America/Sao_Paulo 2018-11-04) it is the first
//     surviving instant, matching the planner's day windows.
//   - For an explicitly zoned DateTime/DateTime64, keep rendering in the
//     column's declared zone — a bare wall literal is already unambiguous
//     there, the stored column never re-interprets it through the session
//     or server zone.
//   - Unzoned DateTime/DateTime64 columns store server-zone walls; the
//     instant is bound through an explicit toDateTime/toDateTime64 call
//     whose zone argument is the data timezone (r.Zone — the app-level
//     session_timezone every request runs under), never a bare literal
//     the server could reinterpret in another zone.
func datePredicate(r *DateRange, declaredType string) (string, error) {
	col := quoteIdentifier(r.Column)
	unwrapped := unwrapType(declaredType)
	base := baseDateType(unwrapped)
	switch base {
	case "Date", "Date32":
		loc := r.Zone
		if loc == nil {
			loc = time.UTC
		}
		if !localDayStart(r.From, loc) || !localDayStart(r.To, loc) {
			return "", fmt.Errorf("column %s is %s (whole days); range bounds must sit on a day boundary of the interpretation zone", r.Column, declaredType)
		}
		return col + " >= " + quoteLiteral(r.From.In(loc).Format("2006-01-02")) + " AND " + col + " < " + quoteLiteral(r.To.In(loc).Format("2006-01-02")), nil
	case "DateTime", "DateTime64":
		const layout = "2006-01-02 15:04:05"
		if zone := declaredZone(unwrapped); zone != "" {
			loc, err := time.LoadLocation(zone)
			if err != nil {
				return "", fmt.Errorf("resolve timezone for %s (%s): %w", r.Column, declaredType, err)
			}
			return col + " >= " + quoteLiteral(r.From.In(loc).Format(layout)) + " AND " + col + " < " + quoteLiteral(r.To.In(loc).Format(layout)), nil
		}
		loc := r.Zone
		if loc == nil {
			loc = time.UTC
		}
		zoneLiteral := quoteLiteral(loc.String())
		literal := func(t time.Time) string {
			wall := quoteLiteral(t.In(loc).Format(layout))
			if base == "DateTime" {
				return "toDateTime(" + wall + ", " + zoneLiteral + ")"
			}
			scale := dateTime64Scale(unwrapped)
			if scale < 0 {
				scale = 0
			}
			return "toDateTime64(" + wall + ", " + strconv.Itoa(scale) + ", " + zoneLiteral + ")"
		}
		return col + " >= " + literal(r.From) + " AND " + col + " < " + literal(r.To), nil
	default:
		return "", fmt.Errorf("column %s has type %s, expected Date/Date32/DateTime/DateTime64 for date-range export", r.Column, declaredType)
	}
}

// dateTime64Scale extracts the declared precision of DateTime64(P[, 'Zone']);
// -1 reports a malformed spec.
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

// localDayStart reports whether t is the first valid instant of its
// calendar day in loc: rendering the instant just before it in the same
// zone must land on a different calendar day. Unlike a 00:00 check this
// accepts a day whose local midnight does not exist — Sao_Paulo 2018-11-04
// starts at 01:00, Apia 2011-12-31 (after the whole skipped day) still
// starts at 00:00 — while still rejecting a mid-day instant that would
// silently truncate a caller's bound to a day label.
func localDayStart(t time.Time, loc *time.Location) bool {
	ly, lm, ld := t.In(loc).Date()
	py, pm, pd := t.Add(-time.Nanosecond).In(loc).Date()
	return ly != py || lm != pm || ld != pd
}

// DateColumn is the resolved day semantics of a date-range column: Base is
// Date/Date32/DateTime/DateTime64 and Zone is the timezone whose natural
// days define the file a row belongs to (declared DateTime zone, else the
// session timezone; for Date/Date32 only the 'YYYY-MM-DD' value matters).
type DateColumn struct {
	Base string
	Zone *time.Location
	// EpochTicksPerSecond is nonzero for mixed-zone exports, where the
	// range column is serialized as an integer in its native precision.
	EpochTicksPerSecond int64
}

// dayZone resolves the timezone whose natural days own an unzoned
// DateTime column. It is normally the session timezone. After the server
// rejected the auto-appended session_timezone parameter, the session zone
// fell back to the server default while 数据时区 still defines the user's
// day boundaries, so the configured data timezone is used instead: the
// compatibility downgrade must never move a row into another day.
func (c *Client) dayZone(ctx context.Context) (*time.Location, error) {
	c.mu.Lock()
	dataTZ, dropped := c.dataTZ, c.sessionTZDropped
	c.mu.Unlock()
	if dropped && dataTZ != nil {
		return dataTZ, nil
	}
	return c.connectionZone(ctx, false)
}

// DateColumn resolves the declared type and its day and value timezones.
// The column type and connection timezone lookups are cached on the client.
func (c *Client) DateColumn(ctx context.Context, database, table, column string) (*DateColumn, error) {
	declared, err := c.columnType(ctx, database, table, column)
	if err != nil {
		return nil, err
	}
	unwrapped := unwrapType(declared)
	base := baseDateType(unwrapped)
	if base == "" {
		return nil, fmt.Errorf("column %s has type %s, expected Date/Date32/DateTime/DateTime64 for date-range export", column, declared)
	}
	zone := declaredZone(unwrapped)
	var loc *time.Location
	if zone != "" {
		loc, err = time.LoadLocation(zone)
	} else {
		loc, err = c.dayZone(ctx)
	}
	if err != nil {
		return nil, fmt.Errorf("resolve timezone for %s (%s): %w", column, declared, err)
	}
	dc := &DateColumn{Base: base, Zone: loc}
	if zone == "" && (base == "DateTime" || base == "DateTime64") {
		valueZone, err := c.connectionZone(ctx, true)
		if err != nil && !errors.Is(err, errServerTimezoneUnavailable) {
			return nil, fmt.Errorf("resolve value timezone for %s (%s): %w", column, declared, err)
		}
		if errors.Is(err, errServerTimezoneUnavailable) || valueZone.String() != loc.String() {
			scale := 0
			if base == "DateTime64" {
				scale = dateTime64Scale(unwrapped)
				if scale < 0 {
					return nil, fmt.Errorf("invalid datetime precision for %s (%s)", column, declared)
				}
			}
			dc.EpochTicksPerSecond = 1
			for i := 0; i < scale; i++ {
				dc.EpochTicksPerSecond *= 10
			}
		}
	}
	return dc, nil
}

func qualified(db, table string) (string, error) {
	if !validIdentifier(db) || !validIdentifier(table) {
		return "", errors.New("database and table names must contain only letters, digits and underscore")
	}
	return quoteIdentifier(db) + "." + quoteIdentifier(table), nil
}

func (c *Client) request(ctx context.Context, query string, body io.Reader, export bool) (*http.Response, error) {
	resp, err := c.roundtrip(ctx, query, body, export)
	if err == nil {
		return resp, nil
	}
	// Availability first: when the server rejects a system-level connection
	// parameter as an unknown setting, drop that key and retry once, provided
	// the request body can be replayed. The retry outcome — success or its own
	// verbatim error — is authoritative. User-configured parameters never take
	// this path: exclude refuses them and the original error reaches the user.
	var failure *paramFailure
	if errors.As(err, &failure) && c.exclude(failure.key) {
		if body == nil {
			return c.roundtrip(ctx, query, nil, export)
		}
		if seeker, ok := body.(io.Seeker); ok {
			if _, seekErr := seeker.Seek(0, io.SeekStart); seekErr == nil {
				return c.roundtrip(ctx, query, body, export)
			}
		}
	}
	return nil, err
}

// paramFailure marks a server diagnostic that names an unknown setting. The
// key is the raw name the server reported; param values never appear in it.
type paramFailure struct {
	key string
	err error
}

func (f *paramFailure) Error() string { return f.err.Error() }
func (f *paramFailure) Unwrap() error { return f.err }

func (c *Client) roundtrip(ctx context.Context, query string, body io.Reader, export bool) (*http.Response, error) {
	u := *c.baseURL
	q := u.Query()
	for _, p := range c.activeParams() {
		q.Set(p.Key, p.Value)
	}
	if export {
		// Streaming export: wait_end_of_query is deliberately absent so the
		// server sends rows as it computes them and transfer overlaps
		// computation. enable_http_compression=1 asks the server to gzip the
		// HTTP response body (compress=1 would be ClickHouse's internal block
		// compression, not gzip framing); the reader side inflates it
		// transparently (see decodedBody), so the bytes written to disk stay
		// plain .jsonl while the wire shrinks. Only remote endpoints pay for
		// compression; localhost traffic gains nothing from it.
		if c.remoteEndpoint() {
			q.Set("enable_http_compression", "1")
		}
	} else {
		q.Set("wait_end_of_query", "1")
	}
	q.Set("query", query)
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if export && c.remoteEndpoint() {
		// Set explicitly (not via the transport's automatic negotiation) so
		// the gzip framing is deterministic and decoded by decodedBody below.
		req.Header.Set("Accept-Encoding", "gzip")
	}
	if c.username != "" {
		req.SetBasicAuth(c.username, c.password)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if errors.Is(err, http.ErrSchemeMismatch) {
			return nil, errors.New("HTTPS 请求收到 HTTP 响应；请检查协议和端口")
		}
		var ue *url.Error
		if errors.As(err, &ue) {
			return nil, fmt.Errorf("连接失败：%w", ue.Err)
		}
		return nil, errors.New("ClickHouse 连接失败")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		// Do not apply the toast's display limit to the diagnostic. Keep a
		// separate resource guard for malformed or unbounded HTTP responses;
		// never present a partial (potentially unredactable) body as complete.
		const maxDiagnostic = 8 << 20
		bodyReader, decErr := decodedBody(resp)
		if decErr != nil {
			return nil, fmt.Errorf("ClickHouse HTTP %d：错误正文解码失败", resp.StatusCode)
		}
		if bodyReader != resp.Body {
			defer bodyReader.Close()
		}
		raw, readErr := io.ReadAll(io.LimitReader(bodyReader, maxDiagnostic+1))
		if readErr != nil {
			return nil, fmt.Errorf("ClickHouse HTTP %d：错误正文未完整接收", resp.StatusCode)
		}
		if len(raw) > maxDiagnostic {
			return nil, fmt.Errorf("ClickHouse HTTP %d：错误正文超过 8 MiB 安全上限，未保存正文", resp.StatusCode)
		}
		diagnostic := fmt.Errorf("ClickHouse HTTP %d %s: %s", resp.StatusCode, http.StatusText(resp.StatusCode), c.safeMessage(strings.TrimSpace(string(raw))))
		if unknownFunctionHTTP.Match(bytes.TrimSpace(raw)) {
			return nil, classifyUnknownFunction(string(raw), diagnostic)
		}
		if key := unknownSetting(string(raw)); key != "" {
			return nil, &paramFailure{key: key, err: diagnostic}
		}
		return nil, diagnostic
	}
	return resp, nil
}

// remoteEndpoint reports whether the connection targets a non-loopback
// host. Export compression is only worth its CPU cost when the wire between
// the client and the server is a real network.
func (c *Client) remoteEndpoint() bool {
	host := strings.ToLower(c.baseURL.Hostname())
	return host != "" && host != "localhost" && host != "127.0.0.1" && host != "::1"
}

// decodedBody unwraps a gzip-framed response body. Requests set
// Accept-Encoding explicitly rather than relying on the transport's
// automatic negotiation, so decompression is this side's own job: the
// returned reader inflates the stream while Close still releases both
// layers. An uncompressed body is returned unchanged.
func decodedBody(resp *http.Response) (io.ReadCloser, error) {
	if !strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		return resp.Body, nil
	}
	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		return nil, err
	}
	return struct {
		io.Reader
		io.Closer
	}{Reader: gz, Closer: multiCloser{gz, resp.Body}}, nil
}

type multiCloser []io.Closer

func (m multiCloser) Close() error {
	var first error
	for _, c := range m {
		if err := c.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (c *Client) queryJSONLines(ctx context.Context, query string, decode func([]byte) error) error {
	if c.baseURL.Scheme == "clickhouse" {
		return c.nativeMetadata(ctx, query, decode)
	}
	resp, err := c.request(ctx, query+" FORMAT JSONEachRow", nil, false)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(strings.TrimSpace(string(line))) == 0 {
			continue
		}
		if err := decode(line); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func (c *Client) ListTables(ctx context.Context, database string) ([]string, error) {
	if !validIdentifier(database) {
		return nil, errors.New("invalid database name")
	}
	query := "SELECT name FROM system.tables WHERE database = " + quoteLiteral(database) + " AND is_temporary = 0 ORDER BY name"
	var result []string
	err := c.queryJSONLines(ctx, query, func(line []byte) error {
		var row struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		if row.Name != "" {
			result = append(result, row.Name)
		}
		return nil
	})
	return result, err
}

func (c *Client) CreateStatement(ctx context.Context, database, table string) (string, error) {
	qualifiedName, err := qualified(database, table)
	if err != nil {
		return "", err
	}
	query := "SHOW CREATE TABLE " + qualifiedName
	var statement string
	err = c.queryJSONLines(ctx, query, func(line []byte) error {
		var row map[string]any
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		for _, key := range []string{"statement", "create_table_query", "create_table_query_finish"} {
			if value, ok := row[key].(string); ok && value != "" {
				statement = value
				break
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if statement == "" {
		return "", fmt.Errorf("ClickHouse returned no CREATE statement for %s.%s", database, table)
	}
	return statement, nil
}

// withEpochDateColumn changes only the exported range column, after WHERE
// has filtered on the original typed column. JSONEachRow reads numeric
// DateTime64 values as native ticks, including before the Unix epoch.
// Decimal(19,0) keeps JSON integer tokens unquoted regardless of the
// output_format_json_quote_64bit_integers setting.
func withEpochDateColumn(query, column, declaredType string) string {
	name := quoteIdentifier(column)
	value := "toUnixTimestamp(" + name + ")"
	if baseDateType(unwrapType(declaredType)) == "DateTime64" {
		value = "reinterpretAsInt64(" + name + ")"
	}
	return "SELECT * REPLACE (CAST(" + value + " AS Decimal(19, 0)) AS " + name + ") FROM (" + query + ")"
}

func (c *Client) ExportTable(ctx context.Context, database, table string, dateRange *DateRange, destination io.Writer) (int64, int64, error) {
	qualifiedName, err := qualified(database, table)
	if err != nil {
		return 0, 0, err
	}
	query := "SELECT * FROM " + qualifiedName
	if dateRange != nil {
		if !validIdentifier(dateRange.Column) || dateRange.From.IsZero() || dateRange.To.IsZero() || !dateRange.To.After(dateRange.From) {
			return 0, 0, errors.New("invalid date range")
		}
		columnType, typeErr := c.columnType(ctx, database, table, dateRange.Column)
		if typeErr != nil {
			return 0, 0, fmt.Errorf("resolve type of %s.%s: %w", table, dateRange.Column, typeErr)
		}
		predicate, predErr := datePredicate(dateRange, columnType)
		if predErr != nil {
			return 0, 0, predErr
		}
		query += " WHERE " + predicate
		if dateRange.EpochDateColumn {
			query = withEpochDateColumn(query, dateRange.Column, columnType)
		}
	}
	if c.baseURL.Scheme == "clickhouse" {
		return c.nativeExport(ctx, query, destination)
	}
	query += " FORMAT JSONEachRow"
	resp, err := c.request(ctx, query, nil, true)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	source, err := decodedBody(resp)
	if err != nil {
		return 0, 0, exportReadError(err, fmt.Errorf("decode compressed export stream: %w", err))
	}
	if source != resp.Body {
		defer source.Close()
	}
	var rows, written int64
	reader := bufio.NewReaderSize(source, 64*1024)
	var lastLine []byte
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			n, writeErr := destination.Write(line)
			written += int64(n)
			if line[len(line)-1] == '\n' {
				rows++
				if trimmed := bytes.TrimSpace(line); len(trimmed) > 0 {
					lastLine = append(lastLine[:0], trimmed...)
				}
			}
			if writeErr != nil {
				return rows, written, writeErr
			}
			if n != len(line) {
				return rows, written, io.ErrShortWrite
			}
		}
		if errors.Is(readErr, io.EOF) {
			if len(line) > 0 {
				// JSONEachRow terminates every row with a newline; a trailing
				// partial line means the stream was cut mid-row.
				return rows, written, &StreamBreak{errors.New("ClickHouse 流式响应在最后一行中途截断")}
			}
			break
		}
		if readErr != nil {
			return rows, written, exportReadError(readErr, readErr)
		}
	}
	// Without wait_end_of_query the server reports 200 before computing, so a
	// query that fails mid-export ends its stream with an exception instead
	// of a status code. Detect that tail rather than count the failed stream
	// as a successful slice. Two shapes are possible: plain error text (the
	// last line is then not valid JSONEachRow — a real data row always is),
	// or a one-key {"exception": "Code: <n>. DB::..."} record. The JSON
	// shape demands the ClickHouse exception format — Code:<digits>. DB:: —
	// on purpose: {"exception": "world"} or {"exception": "Code: 7.
	// ordinary data"} is legitimate data from a table whose only column is
	// named exception. A row forged to the exact server format cannot be
	// distinguished on bytes alone; the DB:: requirement keeps ordinary
	// values out of the failure path.
	if len(lastLine) > 0 {
		var probe map[string]json.RawMessage
		if err := json.Unmarshal(lastLine, &probe); err != nil {
			return rows, written, fmt.Errorf("ClickHouse 流式响应在 %d 行后中断：%s", rows, tailSnippet(lastLine))
		}
		if len(probe) == 1 {
			var msg string
			if raw, ok := probe["exception"]; ok && json.Unmarshal(raw, &msg) == nil && exceptionCodePrefix.MatchString(msg) {
				return rows, written, fmt.Errorf("ClickHouse 流式响应在 %d 行后中断：%s", rows, c.safeMessage(msg))
			}
		}
	}
	return rows, written, nil
}

// exceptionCodePrefix matches ClickHouse's exception text ("Code: <num>.
// DB::Exception: ..." — server-generated). Requiring the DB:: component is
// what keeps data like {"exception": "Code: 7. ordinary data"} out of
// the failure path while still recognizing every real server exception.
var exceptionCodePrefix = regexp.MustCompile(`^Code:\s*\d+\.\s*DB::`)

// tailSnippet caps a non-JSON stream tail for error text without leaking a
// large payload into the toast.
func tailSnippet(line []byte) string {
	const max = 512
	s := string(line)
	if len(s) > max {
		s = s[:max] + "…"
	}
	return s
}

// CountRows observes the named target, not the backup or staging table.
func (c *Client) CountRows(ctx context.Context, db, table string) (int64, error) {
	name, err := qualified(db, table)
	if err != nil {
		return 0, err
	}
	if c.baseURL.Scheme == "clickhouse" {
		return c.nativeCount(ctx, name)
	}
	resp, err := c.request(ctx, "SELECT count() FROM "+name+" FORMAT TabSeparated", nil, false)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 128))
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(body)), 10, 64)
}

func (c *Client) ExistingTables(ctx context.Context, database string) (map[string]bool, error) {
	tables, err := c.ListTables(ctx, database)
	if err != nil {
		return nil, err
	}
	result := make(map[string]bool, len(tables))
	for _, table := range tables {
		result[table] = true
	}
	return result, nil
}

func (c *Client) Execute(ctx context.Context, query string) error {
	if c.baseURL.Scheme == "clickhouse" {
		return c.nativeRetry(func() error {
			db := c.nativeDB()
			defer db.Close()
			return c.nativeError(db.Exec(ctx, query))
		})
	}
	resp, err := c.request(ctx, query, nil, false)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func (c *Client) InsertJSONEachRow(ctx context.Context, database, table string, source io.Reader) error {
	qualifiedName, err := qualified(database, table)
	if err != nil {
		return err
	}
	if c.baseURL.Scheme == "clickhouse" {
		return c.nativeInsert(ctx, database, table, qualifiedName, source)
	}
	resp, err := c.request(ctx, "INSERT INTO "+qualifiedName+" FORMAT JSONEachRow", source, false)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func ParsePort(value string) int {
	port, err := strconv.Atoi(value)
	if err != nil || port < 1 || port > 65535 {
		return 8123
	}
	return port
}
