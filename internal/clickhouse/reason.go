package clickhouse

import (
	"encoding/base64"
	"net/url"
	"regexp"
	"strings"
)

const secretField = `(?:[\w-]*token|password|passwd|api[_-]?key)`

// Only a quoted JSON field may span lines. Keep the key, whitespace and
// quotes (groups 1 and 2); ordinary headers must not consume the next line.
const jsonSecret = `("` + secretField + `"[ \t\r\n]*:[ \t\r\n]*")(?:\\.|[^"\\])*(")`
const textSecret = `(?:https?|clickhouse)://[^\s]+|(?:proxy-)?authorization[ \t]*:[ \t]*(?:(?:bearer|basic)[ \t]+[^\s,;]+|[^\r\n]+)|` + secretField + `["']?[ \t]*[:=][ \t]*(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|(?:(?:bearer|basic)[ \t]+)?[^\s,;]+)`

var sensitive = regexp.MustCompile(`(?i)` + jsonSecret + `|` + textSecret)

func SafeReason(msg string) string { return sensitive.ReplaceAllString(msg, "${1}[已隐藏]${2}") }
func (c *Client) safeMessage(msg string) string {
	if p := c.password; p != "" {
		for _, secret := range []string{base64.StdEncoding.EncodeToString([]byte(c.username + ":" + p)), url.QueryEscape(p), url.PathEscape(p), p} {
			msg = strings.ReplaceAll(msg, secret, "[已隐藏]")
		}
	}
	return SafeReason(msg)
}
