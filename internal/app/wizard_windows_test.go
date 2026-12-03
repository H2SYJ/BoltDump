//go:build windows

package app

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
)

// Exercise secret resolution at the API boundary, independent of DOM events.
func TestWizardPasswordIsBoundToProfileAndTarget(t *testing.T) {
	t.Setenv("APPDATA", t.TempDir())
	a, e := New()
	if e != nil {
		t.Fatal(e)
	}
	received := make(chan string, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, p, _ := r.BasicAuth()
		received <- p
		fmt.Fprintln(w, `{"name":"events"}`)
	})
	one := httptest.NewServer(handler)
	defer one.Close()
	two := httptest.NewServer(handler)
	defer two.Close()
	save := func(name, endpoint string) string {
		c, e := a.changeProfile(a.config(), profileCommand{Action: "save", Name: name, Remember: true, Connection: clickhouse.Config{URL: endpoint, Username: "reader", Password: name, Database: "default"}})
		if e != nil {
			t.Fatal(e)
		}
		return c.Active
	}
	first := save("first", one.URL)
	second := save("second", two.URL)
	for _, tc := range []struct{ id, url, want string }{{first, one.URL, "first"}, {second, two.URL, "second"}, {first, two.URL, ""}, {"", two.URL, ""}} {
		body, _ := json.Marshal(map[string]string{"profileId": tc.id, "url": tc.url, "username": "reader", "database": "default"})
		req := httptest.NewRequest("POST", "/api/tables", strings.NewReader(string(body)))
		w := httptest.NewRecorder()
		a.api(w, req)
		if w.Code != 200 {
			t.Fatal(w.Code)
		}
		if <-received != tc.want {
			t.Fatal("credential crossed target or profile boundary")
		}
	}
}

// The wizard never edits connection parameters: a connection test through a
// saved preset must carry the preset's parameters, exactly like its password.
func TestWizardParamsAreBoundToProfile(t *testing.T) {
	t.Setenv("APPDATA", t.TempDir())
	a, e := New()
	if e != nil {
		t.Fatal(e)
	}
	received := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.URL.Query().Get("max_threads")
		fmt.Fprintln(w, `{"name":"events"}`)
	}))
	defer srv.Close()
	c, e := a.changeProfile(a.config(), profileCommand{Action: "save", Name: "tuned", Connection: clickhouse.Config{URL: srv.URL, Username: "reader", Database: "default", Params: []clickhouse.Param{{Key: "max_threads", Value: "4"}}}})
	if e != nil {
		t.Fatal(e)
	}
	// Wizard body carries no params at all.
	body, _ := json.Marshal(map[string]string{"profileId": c.Active, "url": srv.URL, "username": "reader", "database": "default"})
	req := httptest.NewRequest("POST", "/api/tables", strings.NewReader(string(body)))
	w := httptest.NewRecorder()
	a.api(w, req)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	if got := <-received; got != "4" {
		t.Fatalf("preset parameters not applied to connection test: %q", got)
	}
	// Hand-entered connection without a profile: nothing is invented.
	body, _ = json.Marshal(map[string]string{"profileId": "", "url": srv.URL, "username": "reader", "database": "default"})
	req = httptest.NewRequest("POST", "/api/tables", strings.NewReader(string(body)))
	w = httptest.NewRecorder()
	a.api(w, req)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	if got := <-received; got != "" {
		t.Fatalf("parameters leaked across the profile boundary: %q", got)
	}
}

// Parameters live and die with their connection in storage, never encrypted
// like a password and never written to the journal.
func TestProfileParamsAcrossRestart(t *testing.T) {
	t.Setenv("APPDATA", t.TempDir())
	a, e := New()
	if e != nil {
		t.Fatal(e)
	}
	if _, e = a.changeProfile(a.config(), profileCommand{Action: "save", Name: "tuned", Connection: clickhouse.Config{URL: "http://127.0.0.1:8123", Username: "reader", Database: "default", Params: []clickhouse.Param{{Key: "session_timezone", Value: "Asia/Shanghai"}}}}); e != nil {
		t.Fatal(e)
	}
	restarted, e := New()
	if e != nil {
		t.Fatal(e)
	}
	p, ok := restarted.cfg.profile(restarted.cfg.Active)
	if !ok || len(p.Connection.Params) != 1 || p.Connection.Params[0].Key != "session_timezone" || p.Connection.Params[0].Value != "Asia/Shanghai" {
		t.Fatalf("parameters not persisted: %+v", p.Connection.Params)
	}
}
