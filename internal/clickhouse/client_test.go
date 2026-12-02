package clickhouse

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A partial diagnostic must never masquerade as the complete server reason.
func TestIncompleteDiagnostic(t *testing.T) {
	for _, tc := range []struct {
		name           string
		size, declared int
		want           string
	}{
		{"interrupted", 10, 50, "错误正文未完整接收"},
		{"oversize", 8<<20 + 1, 8<<20 + 1, "超过 8 MiB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", fmt.Sprint(tc.declared))
				w.WriteHeader(503)
				fmt.Fprint(w, strings.Repeat("z", tc.size))
			}))
			defer srv.Close()
			client, err := NewClient(Config{URL: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.ListTables(context.Background(), "qa")
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "zz") {
				t.Fatalf("expected explicit diagnostic failure, got %v", err)
			}
		})
	}
}
