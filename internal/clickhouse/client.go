package clickhouse

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Source is the data-source boundary. Backup and restore services depend on
// this interface, not on ClickHouse HTTP details, so another source can be
// added without changing desktop or scheduling code.
type Source interface {
	Name() string
	ListTables(context.Context, string) ([]string, error)
	CreateStatement(context.Context, string, string) (string, error)
	ExportTable(context.Context, string, string, *DateRange, io.Writer) (int64, int64, error)
	ExistingTables(context.Context, string) (map[string]bool, error)
	Execute(context.Context, string) error
	InsertJSONEachRow(context.Context, string, string, io.Reader) error
}

type DateRange struct {
	Column string
	From   time.Time
	To     time.Time
}

type Config struct {
	TLS      bool   `json:"tls,omitempty"`
	Verify   bool   `json:"verify,omitempty"`
	URL      string `json:"url"`
	Database string `json:"database"`
	Username string `json:"username"`
	Password string `json:"password"`
}

type Client struct {
	cfg      Config
	baseURL  *url.URL
	username string
	password string
	http     *http.Client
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
	cfg.URL = u.String()
	return cfg, nil
}
func NewClient(cfg Config) (*Client, error) {
	cfg, err := Normalize(cfg)
	if err != nil {
		return nil, err
	}
	u, _ := url.Parse(cfg.URL)
	return &Client{cfg: cfg, baseURL: u, username: cfg.Username, password: cfg.Password, http: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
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
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

var identifierRE = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

func validIdentifier(value string) bool { return identifierRE.MatchString(value) }

func qualified(db, table string) (string, error) {
	if !validIdentifier(db) || !validIdentifier(table) {
		return "", errors.New("database and table names must contain only letters, digits and underscore")
	}
	return quoteIdentifier(db) + "." + quoteIdentifier(table), nil
}

func (c *Client) request(ctx context.Context, query string, body io.Reader) (*http.Response, error) {
	u := *c.baseURL
	q := u.Query()
	q.Set("wait_end_of_query", "1")
	q.Set("session_timezone", "UTC")
	q.Set("query", query)
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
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
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxDiagnostic+1))
		if readErr != nil {
			return nil, fmt.Errorf("ClickHouse HTTP %d：错误正文未完整接收", resp.StatusCode)
		}
		if len(body) > maxDiagnostic {
			return nil, fmt.Errorf("ClickHouse HTTP %d：错误正文超过 8 MiB 安全上限，未保存正文", resp.StatusCode)
		}
		return nil, fmt.Errorf("ClickHouse HTTP %d %s: %s", resp.StatusCode, http.StatusText(resp.StatusCode), c.safeMessage(strings.TrimSpace(string(body))))
	}
	return resp, nil
}

func (c *Client) queryJSONLines(ctx context.Context, query string, decode func([]byte) error) error {
	if c.baseURL.Scheme == "clickhouse" {
		return c.nativeMetadata(ctx, query, decode)
	}
	resp, err := c.request(ctx, query+" FORMAT JSONEachRow", nil)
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
		query += " WHERE " + quoteIdentifier(dateRange.Column) + " >= " + quoteLiteral(dateRange.From.UTC().Format("2006-01-02 15:04:05")) + " AND " + quoteIdentifier(dateRange.Column) + " < " + quoteLiteral(dateRange.To.UTC().Format("2006-01-02 15:04:05"))
	}
	if c.baseURL.Scheme == "clickhouse" {
		return c.nativeExport(ctx, query, destination)
	}
	query += " FORMAT JSONEachRow"
	resp, err := c.request(ctx, query, nil)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	var rows, bytes int64
	reader := bufio.NewReaderSize(resp.Body, 64*1024)
	buffer := make([]byte, 64*1024)
	for {
		n, readErr := reader.Read(buffer)
		if n > 0 {
			written, writeErr := destination.Write(buffer[:n])
			bytes += int64(written)
			for _, b := range buffer[:written] {
				if b == '\n' {
					rows++
				}
			}
			if writeErr != nil {
				return rows, bytes, writeErr
			}
			if written != n {
				return rows, bytes, io.ErrShortWrite
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return rows, bytes, readErr
		}
	}
	return rows, bytes, nil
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
	resp, err := c.request(ctx, "SELECT count() FROM "+name+" FORMAT TabSeparated", nil)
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
		db := c.nativeDB()
		defer db.Close()
		return c.nativeError(db.Exec(ctx, query))
	}
	resp, err := c.request(ctx, query, nil)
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
	resp, err := c.request(ctx, "INSERT INTO "+qualifiedName+" FORMAT JSONEachRow", source)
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
