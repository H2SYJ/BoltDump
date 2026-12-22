package app

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/model"
)

func TestExportDefaultsMigrationAndConfirmation(t *testing.T) {
	for _, old := range []string{"", `{}`, `{"exportFormat":"native"}`, `{"compression":"zstd"}`} {
		t.Run("old="+old, func(t *testing.T) {
			base := t.TempDir()
			t.Setenv("APPDATA", base)
			t.Setenv("XDG_CONFIG_HOME", base)
			want := model.ExportConfig{ExportFormat: "native", Compression: "zstd"}
			if old != "" {
				want = model.ExportConfig{ExportFormat: "jsonl", Compression: "none"}
				dir := filepath.Join(base, "BoltDump")
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(old), 0600); err != nil {
					t.Fatal(err)
				}
			}
			a, err := New()
			if err != nil {
				t.Fatal(err)
			}
			defer a.cancel()
			do := func(method, path, body string) *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				a.api(w, httptest.NewRequest(method, path, strings.NewReader(body)))
				return w
			}
			var cfg Config
			if err := json.Unmarshal(do("GET", "/api/config", "").Body.Bytes(), &cfg); err != nil || cfg.ExportConfig != want {
				t.Fatalf("initial %+v: %v", cfg.ExportConfig, err)
			}
			for _, invalid := range []string{`{"exportOnly":true,"exportFormat":"xml","compression":"zstd"}`, `{"exportOnly":true,"exportFormat":"jsonl","compression":"gzip"}`, `{"exportOnly":true,"exportFormat":"native","compression":"none"}`} {
				if w := do("POST", "/api/config", invalid); w.Code == 200 || a.config().ExportConfig != want {
					t.Fatal("unexpected settings change", invalid)
				}
			}
			for _, format := range []string{"jsonl", "native"} {
				for _, comp := range []string{"zstd", "none"} {
					want = model.ExportConfig{ExportFormat: format, Compression: comp}
					data, _ := json.Marshal(map[string]any{"exportOnly": true, "exportFormat": format, "compression": comp, "nativeConfirmed": want.UncompressedNative()})
					if w := do("POST", "/api/config", string(data)); w.Code != 200 {
						t.Fatal(w.Body.String())
					}
					if w := do("POST", "/api/config", `{"verifyOnly":true,"verify":{"concurrency":2}}`); w.Code != 200 {
						t.Fatal(w.Body.String())
					}
					b, err := New()
					if err != nil {
						t.Fatal(err)
					}
					b.cancel()
					if b.config().ExportConfig != want {
						t.Fatal("restart lost settings", want)
					}
					svc, _, err := a.servicesFor(a.config(), a.config().Active)
					if err != nil || svc.Export != want {
						t.Fatal("scheduled/manual service mismatch", err)
					}
				}
			}
			if w := do("POST", "/api/backups", `{"exportFormat":"jsonl","compression":"zstd"}`); w.Code == 200 || !strings.Contains(w.Body.String(), "Native") {
				t.Fatalf("manual launch must confirm: %d %s", w.Code, w.Body.String())
			}
		})
	}
}
