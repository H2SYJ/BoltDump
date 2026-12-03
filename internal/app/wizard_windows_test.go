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
