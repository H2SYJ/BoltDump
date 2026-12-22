package clickhouse

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	chproto "github.com/ClickHouse/ch-go/proto"
	chcolumn "github.com/ClickHouse/clickhouse-go/v2/lib/column"
	chblock "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

func nativeTestBlock(t *testing.T, values ...uint64) []byte {
	t.Helper()
	block := chblock.NewBlock()
	if err := block.AddColumn("id", chcolumn.Type("UInt64")); err != nil {
		t.Fatal(err)
	}
	for _, value := range values {
		if err := block.Append(value); err != nil {
			t.Fatal(err)
		}
	}
	var buffer chproto.Buffer
	if err := block.Encode(&buffer, 0); err != nil {
		t.Fatal(err)
	}
	return append([]byte(nil), buffer.Buf...)
}

func TestExportNativeDateRangeKeepsSourceTypes(t *testing.T) {
	block := nativeTestBlock(t, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		switch {
		case strings.Contains(query, "system.columns"):
			_, _ = w.Write([]byte(`{"type":"DateTime"}` + "\n"))
		case strings.Contains(query, "FORMAT Native"):
			if strings.Contains(query, "REPLACE") || strings.Contains(query, "CAST(") {
				t.Errorf("Native export changed source type: %s", query)
			}
			_, _ = w.Write(block)
		default:
			t.Errorf("unexpected query: %s", query)
		}
	}))
	defer server.Close()
	client, err := NewClient(Config{URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	rows, size, err := client.ExportNative(context.Background(), "db", "tbl", &DateRange{
		Column: "created",
		From:   time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		To:     time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC),
	}, &output)
	if err != nil || rows != 1 || size != int64(len(block)) || !bytes.Equal(output.Bytes(), block) {
		t.Fatalf("rows=%d size=%d err=%v output=%d", rows, size, err, output.Len())
	}
}
func TestValidateNativeStream(t *testing.T) {
	first := nativeTestBlock(t, 1, 2)
	second := nativeTestBlock(t, 3)
	rows, err := ValidateNative(bytes.NewReader(append(first, second...)))
	if err != nil || rows != 3 {
		t.Fatalf("rows=%d err=%v", rows, err)
	}
	rows, err = ValidateNative(bytes.NewReader(append(first, 0, 0)))
	if err != nil || rows != 2 {
		t.Fatalf("optional terminator rows=%d err=%v", rows, err)
	}
}

func TestValidateNativeEmptyAndTruncated(t *testing.T) {
	rows, err := ValidateNative(strings.NewReader(""))
	if err != nil || rows != 0 {
		t.Fatalf("empty rows=%d err=%v", rows, err)
	}
	block := nativeTestBlock(t, 1)
	for i := 1; i < len(block); i++ {
		if rows, err := ValidateNative(bytes.NewReader(block[:i])); err == nil {
			t.Fatalf("truncated stream at %d accepted with %d rows", i, rows)
		}
	}
}

func TestValidateNativeBoundsAndHTTPErrorTail(t *testing.T) {
	var huge [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(huge[:], ^uint64(0))
	if _, err := ValidateNative(bytes.NewReader(huge[:n])); err == nil {
		t.Fatal("huge column count accepted")
	}
	stream := append(nativeTestBlock(t, 1), []byte("Code: 241. DB::Exception: rejected")...)
	if _, err := ValidateNative(bytes.NewReader(stream)); err == nil || !strings.Contains(err.Error(), "Code: 241") {
		t.Fatalf("HTTP error tail was not reported: %v", err)
	}
}
