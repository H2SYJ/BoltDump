package clickhouse

import "testing"

func TestMultilineJSONToken(t *testing.T) {
	for _, sep := range []string{"\n  ", "\r\n\t"} {
		prefix := `{"access_token"` + sep + ":" + sep + `"`
		tail := `", "error": "read timeout", "tail": "QA_END"}`
		want := prefix + "[已隐藏]" + tail
		got := SafeReason(prefix + `QA_SYNTHETIC_ONLY\"escaped` + tail)
		if got != want || SafeReason(got) != want {
			t.Errorf("unexpected diagnostic: %q", got)
		}
	}
}

// Exercise the same field vocabulary across both representations. In JSON
// preserve everything except the value, including nesting and line endings.
func TestSecretFieldFormats(t *testing.T) {
	for _, field := range []string{"Authorization", "Proxy-Authorization", "token", "access_token", "X-Access-Token", "password", "passwd", "apikey", "api_key", "api-key"} {
		for _, tc := range []struct{ name, sep string }{{"inline", " "}, {"lf", "\n  "}, {"crlf", "\r\n\t"}} {
			t.Run(field+"/"+tc.name, func(t *testing.T) {
				prefix := `{"headers":{"` + field + `":` + tc.sep + `"`
				tail := `"},"error":"read timeout","tail":"QA_END"}`
				for _, pair := range [][2]string{
					{prefix + "Bearer QA_AUTH_FIELD" + tail, prefix + "[已隐藏]" + tail},
					{field + ":" + tc.sep + "Bearer QA_AUTH_FIELD; read timeout\nQA_END", "[已隐藏]; read timeout\nQA_END"},
				} {
					if got := SafeReason(pair[0]); got != pair[1] || SafeReason(got) != pair[1] {
						t.Errorf("unexpected diagnostic: %q", got)
					}
				}
			})
		}
	}
}

func TestTokenDiagnostic(t *testing.T) {
	for _, field := range []string{
		"Token: Bearer QA_ONLY_MARKER", "X-Access-Token=bEaReR\tQA_ONLY_MARKER",
		`token="Bearer QA_ONLY_MARKER"`, "Authorization: Basic QA_ONLY_MARKER",
	} {
		msg := "timeout\n" + field + "; retry after 2s\r\nQA_END"
		want := "timeout\n[已隐藏]; retry after 2s\r\nQA_END"
		if got := SafeReason(msg); got != want || SafeReason(got) != want {
			t.Errorf("unexpected diagnostic: %q", got)
		}
	}
}
