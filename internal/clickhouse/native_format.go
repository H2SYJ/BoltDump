package clickhouse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"

	chproto "github.com/ClickHouse/ch-go/proto"
	chcolumn "github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	chblock "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// These limits keep malformed Native input from turning validation or restore
// into an unbounded allocation. ClickHouse normally emits blocks much smaller
// than these limits.
const (
	nativeMaxColumns = 1_000_000
	nativeMaxRows    = 1_000_000
	nativeMaxString  = 1 << 20
	nativeTailLimit  = 512
)

// exportQuery builds the SELECT shared by JSONL and Native exports. It retains
// the source column types so Native output can be restored without conversions.
func (c *Client) exportQuery(ctx context.Context, database, table string, dateRange *DateRange) (string, error) {
	qualifiedName, err := qualified(database, table)
	if err != nil {
		return "", err
	}
	query := "SELECT * FROM " + qualifiedName
	if dateRange == nil {
		return query, nil
	}
	if !validIdentifier(dateRange.Column) || dateRange.From.IsZero() || dateRange.To.IsZero() || !dateRange.To.After(dateRange.From) {
		return "", errors.New("invalid date range")
	}
	columnType, typeErr := c.columnType(ctx, database, table, dateRange.Column)
	if typeErr != nil {
		return "", fmt.Errorf("resolve type of %s.%s: %w", table, dateRange.Column, typeErr)
	}
	predicate, predErr := datePredicate(dateRange, columnType)
	if predErr != nil {
		return "", predErr
	}
	return query + " WHERE " + predicate, nil
}

// ExportNative streams ClickHouse Native binary data to destination. HTTP and
// HTTPS use FORMAT Native directly. The clickhouse:// path uses the TCP native
// protocol and rewrites each received block as a revision-zero Native file
// block, which is the portable representation consumed by InsertNative.
func (c *Client) ExportNative(ctx context.Context, database, table string, dateRange *DateRange, destination io.Writer) (int64, int64, error) {
	if destination == nil {
		return 0, 0, errors.New("destination is nil")
	}
	query, err := c.exportQuery(ctx, database, table, dateRange)
	if err != nil {
		return 0, 0, err
	}
	if c.baseURL.Scheme != "clickhouse" {
		resp, err := c.request(ctx, query+" FORMAT Native", nil, true)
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
		tee := &nativeTeeReader{source: source, destination: destination}
		rows, err := ValidateNative(tee)
		if err != nil {
			safeErr := errors.New(c.safeMessage(err.Error()))
			return rows, tee.written, exportReadError(safeErr, safeErr)
		}
		return rows, tee.written, nil
	}
	return c.nativeExportBinary(ctx, query, destination)
}

type nativeTeeReader struct {
	source      io.Reader
	destination io.Writer
	written     int64
}

func (r *nativeTeeReader) Read(p []byte) (int, error) {
	n, err := r.source.Read(p)
	if n == 0 {
		return 0, err
	}
	written, writeErr := r.destination.Write(p[:n])
	if written > 0 {
		r.written += int64(written)
	}
	if writeErr != nil {
		return written, writeErr
	}
	if written != n {
		return written, io.ErrShortWrite
	}
	return n, err
}

func (c *Client) nativeExportBinary(ctx context.Context, query string, destination io.Writer) (int64, int64, error) {
	// Resolve unknown connection settings before opening the streaming query.
	// Once bytes reach destination a retry would duplicate the export.
	if err := c.nativeRetry(func() error {
		db := c.nativeDB()
		defer db.Close()
		return c.nativeError(db.Exec(ctx, "SELECT 1"))
	}); err != nil {
		return 0, 0, err
	}
	db := c.nativeDB()
	defer db.Close()
	rows, err := db.Query(ctx, query)
	if err != nil {
		return 0, 0, c.nativeError(err)
	}
	defer rows.Close()

	types := rows.ColumnTypes()
	block := chblock.NewBlock()
	for _, columnType := range types {
		if err := block.AddColumn(columnType.Name(), chcolumn.Type(columnType.DatabaseTypeName())); err != nil {
			return 0, 0, c.nativeError(err)
		}
	}
	var totalRows, written int64
	writeBlock := func() error {
		if block.Rows() == 0 {
			return nil
		}
		var buffer chproto.Buffer
		if err := block.Encode(&buffer, 0); err != nil {
			return err
		}
		n, err := destination.Write(buffer.Buf)
		written += int64(n)
		if err != nil {
			return err
		}
		if n != len(buffer.Buf) {
			return io.ErrShortWrite
		}
		totalRows += int64(block.Rows())
		block.Reset()
		return nil
	}
	for rows.Next() {
		values, err := scanNativeRow(rows, types)
		if err != nil {
			return totalRows, written, c.nativeError(err)
		}
		if err := block.Append(values...); err != nil {
			return totalRows, written, c.nativeError(err)
		}
		if block.Rows() >= nativeBlockRows {
			if err := writeBlock(); err != nil {
				return totalRows, written, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return totalRows, written, c.nativeError(err)
	}
	if err := writeBlock(); err != nil {
		return totalRows, written, err
	}
	// Native files end at a block boundary. A trailing (0,0) block is accepted
	// by ValidateNative for producers that emit one, but is not required.
	return totalRows, written, nil
}

const nativeBlockRows = 65_536

func scanNativeRow(rows driver.Rows, types []driver.ColumnType) ([]any, error) {
	values := make([]any, len(types))
	destinations := make([]any, len(types))
	for i, columnType := range types {
		scanType := columnType.ScanType()
		if scanType == nil {
			return nil, fmt.Errorf("column %q has no scan type", columnType.Name())
		}
		pointer := reflect.New(scanType)
		destinations[i] = pointer.Interface()
		values[i] = pointer.Elem().Interface()
	}
	if err := rows.Scan(destinations...); err != nil {
		return nil, err
	}
	for i := range destinations {
		values[i] = reflect.ValueOf(destinations[i]).Elem().Interface()
	}
	return values, nil
}

// InsertNative restores a revision-zero Native stream. HTTP and HTTPS let
// ClickHouse consume FORMAT Native directly. TCP decodes one bounded block at a
// time and sends it through the native protocol, keeping file memory bounded.
func (c *Client) InsertNative(ctx context.Context, database, table string, source io.Reader) (err error) {
	if source == nil {
		return errors.New("source is nil")
	}
	qualifiedName, err := qualified(database, table)
	if err != nil {
		return err
	}
	if c.baseURL.Scheme != "clickhouse" {
		resp, err := c.request(ctx, "INSERT INTO "+qualifiedName+" FORMAT Native", source, false)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}

	// Probe before consuming a single-pass source. nativeRetry can remove an
	// unknown connection setting and retry this replayable operation safely.
	if err := c.nativeRetry(func() error {
		db := c.nativeDB()
		defer db.Close()
		return c.nativeError(db.Exec(ctx, "SELECT 1"))
	}); err != nil {
		return err
	}

	reader := chproto.NewReader(source)
	db := c.nativeDB()
	defer db.Close()
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("invalid Native stream: %v", recovered)
		}
	}()
	for {
		decoded, end, err := decodeNativeBlock(reader)
		if err != nil {
			return err
		}
		if end {
			if err := ensureNativeEOF(reader); err != nil {
				return err
			}
			return nil
		}
		if decoded.block == nil || decoded.block.Rows() == 0 {
			continue
		}
		if err := insertNativeBlock(ctx, db, qualifiedName, decoded.block); err != nil {
			return c.nativeError(err)
		}
	}
}

type decodedNativeBlock struct {
	block *chblock.Block
}

// decodeNativeBlock decodes one revision-zero file block. It performs its own
// bounded header parsing because clickhouse-go's Block.Decode allocates based on
// untrusted column and string lengths.
func decodeNativeBlock(reader *chproto.Reader) (decodedNativeBlock, bool, error) {
	columns, err := reader.UVarInt()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return decodedNativeBlock{}, true, nil
		}
		return decodedNativeBlock{}, false, fmt.Errorf("decode Native columns: %w", err)
	}
	rows, err := reader.UVarInt()
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return decodedNativeBlock{}, false, fmt.Errorf("decode Native rows: %w", err)
	}
	if columns == 0 && rows == 0 {
		return decodedNativeBlock{}, true, nil
	}
	if columns == 0 {
		return decodedNativeBlock{}, false, errors.New("Native block has rows but no columns")
	}
	if columns > nativeMaxColumns {
		return decodedNativeBlock{}, false, fmt.Errorf("Native block has too many columns: %d", columns)
	}
	if rows > nativeMaxRows {
		return decodedNativeBlock{}, false, fmt.Errorf("Native block has too many rows: %d", rows)
	}
	block := chblock.NewBlock()
	for i := uint64(0); i < columns; i++ {
		name, err := readNativeString(reader, "column name")
		if err != nil {
			return decodedNativeBlock{}, false, fmt.Errorf("decode Native column %d name: %w", i, err)
		}
		typeName, err := readNativeString(reader, "column type")
		if err != nil {
			return decodedNativeBlock{}, false, fmt.Errorf("decode Native column %d type: %w", i, err)
		}
		if name == "" {
			return decodedNativeBlock{}, false, fmt.Errorf("decode Native column %d: empty name", i)
		}
		if err := block.AddColumn(name, chcolumn.Type(typeName)); err != nil {
			return decodedNativeBlock{}, false, fmt.Errorf("decode Native column %q type %q: %w", name, typeName, err)
		}
		if rows == 0 {
			continue
		}
		column := block.Columns[len(block.Columns)-1]
		if serialize, ok := column.(chcolumn.CustomSerialization); ok {
			if err := serialize.ReadStatePrefix(reader); err != nil {
				return decodedNativeBlock{}, false, fmt.Errorf("decode Native column %q state: %w", name, err)
			}
		}
		if err := column.Decode(reader, int(rows)); err != nil {
			return decodedNativeBlock{}, false, fmt.Errorf("decode Native column %q values: %w", name, err)
		}
	}
	return decodedNativeBlock{block: block}, false, nil
}

func readNativeString(reader *chproto.Reader, label string) (string, error) {
	length, err := reader.StrLen()
	if err != nil {
		return "", fmt.Errorf("read %s length: %w", label, err)
	}
	if length < 0 || length > nativeMaxString {
		return "", fmt.Errorf("%s length %d exceeds limit", label, length)
	}
	data, err := reader.ReadRaw(length)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", label, err)
	}
	return string(data), nil
}

func insertNativeBlock(ctx context.Context, db driver.Conn, qualifiedName string, block *chblock.Block) error {
	if block == nil || block.Rows() == 0 {
		return nil
	}
	columns := block.ColumnsNames()
	quoted := make([]string, len(columns))
	for i, name := range columns {
		if name == "" {
			return errors.New("Native block has an empty column name")
		}
		quoted[i] = quoteIdentifier(name)
	}
	batch, err := db.PrepareBatch(ctx, "INSERT INTO "+qualifiedName+" ("+strings.Join(quoted, ",")+") FORMAT Native")
	if err != nil {
		return err
	}
	defer batch.Close()
	for row := 0; row < block.Rows(); row++ {
		for col := range block.Columns {
			if err := batch.Column(col).AppendRow(block.Columns[col].Row(row, false)); err != nil {
				_ = batch.Abort()
				return fmt.Errorf("append Native row %d column %q: %w", row, columns[col], err)
			}
		}
	}
	return batch.Send()
}

func ensureNativeEOF(reader *chproto.Reader) error {
	var extra []byte
	buf := make([]byte, nativeTailLimit)
	n, err := reader.Read(buf)
	if n > 0 {
		extra = append(extra, buf[:n]...)
		for n == len(buf) && len(extra) < nativeTailLimit {
			next, nextErr := reader.Read(buf)
			if next > 0 {
				remaining := nativeTailLimit - len(extra)
				if next > remaining {
					next = remaining
				}
				extra = append(extra, buf[:next]...)
			}
			if nextErr != nil {
				break
			}
			n = next
		}
		return fmt.Errorf("Native stream has trailing data, possibly a ClickHouse HTTP error: %s", tailSnippet(extra))
	}
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read Native stream terminator: %w", err)
	}
	return nil
}

// ValidateNative validates a revision-zero ClickHouse Native stream and
// returns its row count. It decodes one block at a time and drops each block
// immediately, so memory use is bounded by the largest accepted block.
func ValidateNative(source io.Reader) (rows int64, err error) {
	if source == nil {
		return 0, errors.New("source is nil")
	}
	capture := &nativeCaptureReader{source: source, limit: nativeTailLimit}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("invalid Native stream: %v", recovered)
		}
		if err != nil {
			if snippet := capture.errorSnippet(); snippet != "" {
				err = fmt.Errorf("%w (stream tail: %s)", err, snippet)
			}
		}
	}()
	reader := chproto.NewReader(capture)
	for {
		block, end, decodeErr := decodeNativeBlock(reader)
		if decodeErr != nil {
			return rows, decodeErr
		}
		if end {
			if err := ensureNativeEOF(reader); err != nil {
				return rows, err
			}
			return rows, nil
		}
		if block.block == nil || block.block.Rows() == 0 {
			continue
		}
		rows += int64(block.block.Rows())
		block.block = nil
	}
}

type nativeCaptureReader struct {
	source io.Reader
	buf    []byte
	tail   []byte
	limit  int
}

func (r *nativeCaptureReader) Read(p []byte) (int, error) {
	n, err := r.source.Read(p)
	if n > 0 && r.limit > 0 {
		combined := append(r.buf, p[:n]...)
		if len(combined) > r.limit {
			combined = combined[len(combined)-r.limit:]
		}
		r.buf = append(r.buf[:0], combined...)
		if len(r.tail) == 0 {
			if index := bytes.Index(p[:n], []byte("Code:")); index >= 0 {
				r.tail = append(r.tail, p[index:n]...)
			}
		} else {
			r.tail = append(r.tail, p[:n]...)
		}
		if len(r.tail) > r.limit {
			r.tail = r.tail[:r.limit]
		}
	}
	return n, err
}

func (r *nativeCaptureReader) errorSnippet() string {
	if len(r.tail) > 0 {
		return tailSnippet(r.tail)
	}
	if len(r.buf) == 0 {
		return ""
	}
	text := string(r.buf)
	if index := strings.Index(text, "Code:"); index >= 0 {
		return tailSnippet([]byte(text[index:]))
	}
	if index := strings.Index(text, "DB::Exception"); index >= 0 {
		start := index
		if start > 16 {
			start -= 16
		}
		return tailSnippet([]byte(text[start:]))
	}
	return ""
}
