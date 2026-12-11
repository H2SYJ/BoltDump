package app

import (
	"strings"

	_ "time/tzdata" // Windows 没有系统时区数据库；内嵌以保证任意 IANA 名可解析。

	"github.com/H2SYJ/BoltDump/internal/logging"
)

// 数据时区（DataTimezone）是应用级设置：所有 ClickHouse 请求都附带
// session_timezone=<该值>，按天切分的自然日、toDateTime 显式边界和导出
// 字面量因此共用同一时区。空值表示「跟随操作系统」：启动/建连时解析 OS
// 当前时区为 IANA 名；解析失败则不发送 session_timezone（回退到服务端
// 会话时区）并记一条告警日志。osZoneName 的实现按操作系统分文件
// （tz_windows.go / tz_unix.go）。

// resolvedDataTimezone answers the effective 数据时区 as an IANA name: the
// configured override when set, otherwise the OS zone. "" means
// unresolvable — callers omit session_timezone and warn.
func (a *App) resolvedDataTimezone() string {
	if tz := strings.TrimSpace(a.config().DataTimezone); tz != "" {
		return tz
	}
	return osZoneName()
}

// warnUnresolvedDataTimezone logs once per connection setup when neither a
// configured zone nor the OS zone could be resolved — the ClickHouse
// session then uses the server default and a backup can silently slice on
// a different natural day than the user expects.
func warnUnresolvedDataTimezone() {
	logging.Default().Warnf("配置", "数据时区跟随操作系统，但无法解析 OS 时区为 IANA 名称；本次连接将使用 ClickHouse 会话默认时区。请在「软件设置 → 数据时区」手动指定。")
}
