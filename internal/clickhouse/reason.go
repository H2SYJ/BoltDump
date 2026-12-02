package clickhouse

import (
	"encoding/base64"
	"net/url"
	"regexp"
	"strings"
)

var sensitive = regexp.MustCompile(`(?i)(?:https?|clickhouse)://[^\s]+|(?:proxy-)?authorization[ \t]*:[ \t]*(?:(?:bearer|basic)[ \t]+[^\s,;]+|[^\r\n]+)|(?:[\w-]*token|password|passwd|api[_-]?key)["']?[ \t]*[:=][ \t]*(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|(?:(?:bearer|basic)[ \t]+)?[^\s,;]+)`)

func SafeReason(msg string) string { return sensitive.ReplaceAllString(msg, "[已隐藏]") }
func (c *Client) safeMessage(msg string) string {
	if p := c.password; p != "" {
		for _, secret := range []string{base64.StdEncoding.EncodeToString([]byte(c.username + ":" + p)), url.QueryEscape(p), url.PathEscape(p), p} {
			msg = strings.ReplaceAll(msg, secret, "[已隐藏]")
		}
	}
	return SafeReason(msg)
}
