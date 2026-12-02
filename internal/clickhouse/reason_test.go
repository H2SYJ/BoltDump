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
