//go:build !windows

package app

import (
	"os"
	"path/filepath"
	"strings"
	"time"
)

// osZoneName resolves the OS timezone to an IANA name on Unix: TZ wins when
// it names a valid zone; otherwise follow the /etc/localtime symlink into a
// zoneinfo tree, or read /etc/timezone.
func osZoneName() string {
	if tz := os.Getenv("TZ"); tz != "" {
		if _, err := time.LoadLocation(tz); err == nil {
			return tz
		}
	}
	for _, base := range []string{"/usr/share/zoneinfo", "/var/db/timezone/zoneinfo"} {
		if link, err := filepath.EvalSymlinks("/etc/localtime"); err == nil {
			if rel, err := filepath.Rel(base, link); err == nil && !strings.HasPrefix(rel, "..") {
				return filepath.ToSlash(rel)
			}
		}
	}
	if data, err := os.ReadFile("/etc/timezone"); err == nil {
		if name := strings.TrimSpace(string(data)); name != "" {
			if _, err := time.LoadLocation(name); err == nil {
				return name
			}
		}
	}
	return ""
}
