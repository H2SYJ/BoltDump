package clickhouse

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNativeAddressAndIdentity(t *testing.T) {
	cfg, err := Normalize(Config{URL: "clickhouse://reader:" + "fixture" + "@[::1]/analytics"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.URL != "clickhouse://[::1]" || cfg.Database != "analytics" || cfg.Username != "reader" || cfg.Password != "fixture" {
		t.Fatal("DSN was not separated into fields")
	}
	plain, _ := NewClient(cfg)
	cfg.TLS = true
	enc, _ := NewClient(cfg)
	if plain.nativeOptions().Addr[0] != "[::1]:9000" || enc.nativeOptions().Addr[0] != "[::1]:9440" || plain.BackupOrigin("p") == enc.BackupOrigin("p") {
		t.Fatal("native endpoints not distinguished")
	}
}

func TestNativeTLSIdentity(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	cfg := Config{URL: strings.Replace(srv.URL, "https:", "clickhouse:", 1), TLS: true}
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	for _, tc := range []struct {
		name                        string
		verify, trust, mismatch, ok bool
	}{{"default encrypted", false, false, false, true}, {"unknown CA", true, false, false, false}, {"trusted", true, true, false, true}, {"wrong host", true, true, true, false}} {
		t.Run(tc.name, func(t *testing.T) {
			cfg.Verify = tc.verify
			c, e := NewClient(cfg)
			if e != nil {
				t.Fatal(e)
			}
			opt := c.nativeOptions()
			if tc.trust {
				opt.TLS.RootCAs = roots
			}
			if tc.mismatch {
				opt.TLS.ServerName = "wrong.invalid"
			}
			conn, e := tls.Dial("tcp", opt.Addr[0], opt.TLS)
			if conn != nil {
				conn.Close()
			}
			if (e == nil) != tc.ok {
				t.Fatalf("unexpected handshake result: %v", e)
			}
		})
	}
}
