package clickhouse

import (
	"encoding/base64"
	"net/url"
	"regexp"
	"strings"
)

const authField = `(?:proxy-)?authorization`
const secretField = `(?:` + authField + `|[\w-]*token|password|passwd|api[_-]?key)`

// Preserve JSON keys, whitespace and quotes (groups 1 and 2), including
// multiline formatting. In text, allow an indented continuation but don't
// consume an unrelated diagnostic line after an empty header.
const jsonSecret = `("` + secretField + `"[ \t\r\n]*:[ \t\r\n]*")(?:\\.|[^"\\])*(")`
const valueSpace = `[ \t]*(?:\r?\n[ \t]+)?`
const textSecret = `(?:https?|clickhouse)://[^\s]+|` + authField + `[ \t]*:` + valueSpace + `(?:(?:bearer|basic)[ \t]+[^\s,;]+|[^\r\n]+)|` + secretField + `["']?[ \t]*[:=]` + valueSpace + `(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|(?:(?:bearer|basic)[ \t]+)?[^\s,;]+)`

var sensitive = regexp.MustCompile(`(?i)` + jsonSecret + `|` + textSecret)

func SafeReason(msg string) string { return sensitive.ReplaceAllString(msg, "${1}[已隐藏]${2}") }
func (c *Client) safeMessage(msg string) string {
	if p := c.password; p != "" {
		for _, secret := range []string{base64.StdEncoding.EncodeToString([]byte(c.username + ":" + p)), url.QueryEscape(p), url.PathEscape(p), p} {
			msg = strings.ReplaceAll(msg, secret, "[已隐藏]")
		}
	}
	// Connection parameter values may carry secrets of their own; redact any
	// long enough to act as one. Keys are configuration names and stay visible
	// so an unknown-setting diagnostic can be acted on.
	for _, param := range c.params {
		if len(param.Value) >= 4 {
			msg = strings.ReplaceAll(msg, param.Value, "[已隐藏]")
		}
	}
	return SafeReason(msg)
}
