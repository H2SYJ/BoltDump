package clickhouse

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

func (c *Client) nativeOptions() *ch.Options {
	host, port := c.baseURL.Hostname(), c.baseURL.Port()
	if port == "" {
		port = "9000"
		if c.cfg.TLS {
			port = "9440"
		}
	}
	opt := &ch.Options{Addr: []string{net.JoinHostPort(host, port)}, Auth: ch.Auth{Database: c.cfg.Database, Username: c.username, Password: c.password}, DialTimeout: 10 * time.Second}
	settings := ch.Settings{}
	for _, p := range c.activeParams() {
		settings[p.Key] = p.Value
	}
	if len(settings) > 0 {
		opt.Settings = settings
	}
	if c.cfg.TLS {
		opt.TLS = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host, InsecureSkipVerify: !c.cfg.Verify}
	}
	return opt
}

func (c *Client) nativeDB() driver.Conn {
	conn, _ := ch.Open(c.nativeOptions()) // Open constructs a pool; dialing is deferred until query.
	return conn
}
func (c *Client) nativeError(err error) error {
	if err == nil {
		return nil
	}
	var cert *tls.CertificateVerificationError
	var unknown x509.UnknownAuthorityError
	detail := c.safeMessage(err.Error())
	if errors.As(err, &cert) || errors.As(err, &unknown) {
		return fmt.Errorf("无法验证服务器身份，连接已停止。请检查证书是否受信任，以及连接地址是否与证书中的主机名匹配。\n%s", detail)
	}
	diagnostic := errors.New(detail)
	var ex *ch.Exception
	if errors.As(err, &ex) && ex.Code == 46 {
		return classifyUnknownFunction(ex.Message, diagnostic)
	}
	return diagnostic
}

// nativeRetry mirrors the HTTP fallback: when the server rejects a system-
// level connection parameter as an unknown setting, exclude the key and let
// the caller rerun its operation once. Each call builds a fresh pool, so a
// retry re-dials with the reduced settings and its outcome replaces the
// original failure. User-configured parameters are explicit intent: exclude
// refuses them, so their errors reach the user verbatim without any retry.
func (c *Client) nativeRetry(op func() error) error {
	err := op()
	if err == nil {
		return nil
	}
	if key := unknownSetting(err.Error()); key != "" && c.exclude(key) {
		return op()
	}
	return err
}

// Metadata queries each return one String column, including SHOW CREATE TABLE.
func (c *Client) nativeMetadata(ctx context.Context, q string, decode func([]byte) error) error {
	return c.nativeRetry(func() error {
		db := c.nativeDB()
		defer db.Close()
		rows, e := db.Query(ctx, q)
		if e != nil {
			return c.nativeError(e)
		}
		defer rows.Close()
		for rows.Next() {
			var s string
			if e = rows.Scan(&s); e != nil {
				return c.nativeError(e)
			}
			b, e := json.Marshal(map[string]string{rows.Columns()[0]: s})
			if e != nil {
				return e
			}
			if e = decode(b); e != nil {
				return e
			}
		}
		return c.nativeError(rows.Err())
	})
}
func (c *Client) nativeCount(ctx context.Context, name string) (int64, error) {
	var n uint64
	err := c.nativeRetry(func() error {
		db := c.nativeDB()
		defer db.Close()
		return c.nativeError(db.QueryRow(ctx, "SELECT count() FROM "+name).Scan(&n))
	})
	return int64(n), err
}
func (c *Client) nativeExport(ctx context.Context, q string, w io.Writer) (int64, int64, error) {
	var count, size int64
	err := c.nativeRetry(func() error {
		db := c.nativeDB()
		defer db.Close()
		rows, e := db.Query(ctx, "SELECT formatRow('JSONEachRow', *) FROM ("+q+")")
		if e != nil {
			return c.nativeError(e)
		}
		defer rows.Close()
		for rows.Next() {
			var line string
			if e = rows.Scan(&line); e != nil {
				return c.nativeError(e)
			}
			n, e := io.WriteString(w, line)
			size += int64(n)
			if e != nil {
				return e
			}
			if n != len(line) {
				return io.ErrShortWrite
			}
			count++
		}
		return exportReadError(rows.Err(), c.nativeError(rows.Err()))
	})
	// Test the actual capability, not a version threshold: some 22.8
	// builds have formatRow. HTTP uses FORMAT JSONEachRow directly.
	return count, size, nativeExportError(err)
}

func nativeExportError(err error) error {
	if errors.Is(err, errFormatRowUnavailable) {
		return fmt.Errorf("当前 ClickHouse 不支持 native 导出所需的 formatRow；请改用 HTTP/HTTPS 连接后重试：%w", err)
	}
	return err
}

// Let ClickHouse parse its own JSONEachRow with the destination's exact types.
// Keep each insert bounded by a batch or a single large row. The caller writes
// only to its private staging table and owns the final atomic rename.
func (c *Client) nativeInsert(ctx context.Context, database, table, name string, r io.Reader) error {
	// The exclusion probe already runs on the restore's earlier queries; retry
	// here covers only a setting first exercised by this call. The batch reader
	// is single-pass, so the retry must not have consumed data: the probe below
	// is the first server contact and is replayable before any batch is read.
	// Probe once before reading any data: an unknown setting fails at the
	// handshake, so this absorbs the exclusion while the retry can still run.
	// After the probe the single-pass reader is never replayed.
	probe := c.nativeRetry(func() error {
		db := c.nativeDB()
		defer db.Close()
		return c.nativeError(db.Exec(ctx, "SELECT 1"))
	})
	if probe != nil {
		return probe
	}
	return c.nativeInsertOnce(ctx, database, table, name, r)
}

func (c *Client) nativeInsertOnce(ctx context.Context, database, table, name string, r io.Reader) error {
	db := c.nativeDB()
	defer db.Close()
	rows, e := db.Query(ctx, "SELECT name,type FROM system.columns WHERE database=? AND table=? AND default_kind NOT IN ('ALIAS','MATERIALIZED','EPHEMERAL') ORDER BY position", database, table)
	if e != nil {
		return c.nativeError(e)
	}
	defer rows.Close()
	var cols, fields []string
	for rows.Next() {
		var n, t string
		if e = rows.Scan(&n, &t); e != nil {
			return c.nativeError(e)
		}
		cols = append(cols, quoteIdentifier(n))
		fields = append(fields, quoteIdentifier(n)+" "+t)
	}
	if e = rows.Err(); e != nil {
		return c.nativeError(e)
	}
	if len(cols) == 0 {
		return errors.New("目标表没有可写列")
	}
	q := "INSERT INTO " + name + " (" + strings.Join(cols, ",") + ") SELECT * FROM format(JSONEachRow,base64Decode({schema:String}),base64Decode({payload:String}))"
	br := bufio.NewReader(r)
	for {
		var batch strings.Builder
		var end bool
		for batch.Len() < 256*1024 {
			line, e := br.ReadString('\n')
			if e != nil && e != io.EOF {
				return e
			}
			batch.WriteString(line)
			if e == io.EOF {
				end = true
				break
			}
		}
		if batch.Len() > 0 {
			params := ch.Parameters{"schema": base64.StdEncoding.EncodeToString([]byte(strings.Join(fields, ","))), "payload": base64.StdEncoding.EncodeToString([]byte(batch.String()))}
			if e = db.Exec(ch.Context(ctx, ch.WithParameters(params)), q); e != nil {
				var ex *ch.Exception
				if errors.As(e, &ex) {
					return fmt.Errorf("目标表拒绝 JSONEachRow 数据，恢复已停止（%s, %d）", ex.Name, ex.Code)
				}
				return errors.New("目标表拒绝 JSONEachRow 数据，恢复已停止")
			}
		}
		if end {
			return nil
		}
	}
}
