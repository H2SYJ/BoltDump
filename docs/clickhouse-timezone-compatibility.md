# ClickHouse 旧版时区兼容性

连接参数是用户明确配置，服务器不接受时备份会失败；不会为了兼容自动移除用户参数或悄悄切换时区。`session_timezone` 和 `use_client_time_zone` 不应假设为所有 ClickHouse 版本或协议均支持的服务器设置：其中 `use_client_time_zone` 在 clickhouse-client 中是客户端选项，并不等同于本应用的服务器连接参数。

## 应用自动附加的「数据时区」参数

应用会把「数据时区」（`Config.SessionTimezone`）作为系统级参数 `session_timezone` 附加到每个请求上。系统级参数与用户连接参数的区别只有一条：**只有系统级参数会被自动去掉并重试一次**。服务端以 `Code: 115 ... Unknown setting` 拒绝它时，客户端记下该键、从后续请求中剔除，并重放当前请求；学习结果保存在连接生命周期内，同一连接不会重复失败。用户自己填写的 `session_timezone` 仍是显式意图，不会被自动移除，被拒时错误原样呈现。

## 降级后的语义（22.8 及更早）

降级只影响「请求上是否携带 session_timezone」，不改变「一天」的时区语义：

- 无时区 `DateTime` / `DateTime64` 列的自然日仍按数据时区划分（`DateColumn.Zone` 取数据时区，而不是降级后的服务器会话时区）。
- 日边界继续用显式 `toDateTime('YYYY-MM-DD HH:MM:SS','时区')` 构造，不依赖会话时区。
- 数据时区与服务器会话时区不一致时，日期列按 epoch tick 数值序列化，保证行归属与恢复后的值都不发生整体平移。
- 首次连接写出**一条** warn 日志（含实例地址），说明降级事实；同一连接不重复刷屏，界面日志可见。

## 已完成的验证

- 单测：`internal/clickhouse/compat_test.go` 覆盖「被拒→降级→日归属与序列化」「被拒但用户显式参数存在时不降级」「支持该设置时行为不变」，并覆盖 22.8 诊断里带句点的 `Unknown setting session_timezone. (UNKNOWN_SETTING)` 解析。
- 真实实例：ClickHouse 22.8（`SELECT version()` = `22.8.5.29`）端到端复测通过——拆分备份完成并在历史记录中标记成功；`Asia/Shanghai` 数据时区下 2023-12-13 03:00（上海）的行只落在 `2023-12-13.jsonl`，逐日行数与 `>= toDateTime('2023-12-13 00:00:00','Asia/Shanghai') AND < ...` 完全一致；降级产物恢复了 5 行，`DateTime64(3)` 毫秒级值逐行一致；每个任务只写一条 warn。
- 上述复测的执行入口为 `go test ./internal/app -tags e2e22 -run TestE2E228 -v`（读取本机已保存的连接档案，未保存时可跳过）。

`clickhouse/clickhouse-server:22.8` 镜像（摘要 `sha256:19e6d9b9225548c46f0cc07df48df32b45fbebbeb03b8c335d47a837a6cc90b9`）的容器复测在本机无法执行（环境中没有 Docker），上面的真实 22.8 实例即为等价的端到端证据。

对于服务器支持指定会话时区的版本，行为与之前一致：应用按数据时区划分自然日，缺少 `serverTimezone()` 时回退到查询到的会话时区并以 epoch tick 序列化无显式时区的日期时间列，不依赖猜测服务器的时区。

参考：[ClickHouse SET 文档](https://clickhouse.com/docs/sql-reference/statements/set)；[Altinity 时区说明](https://kb.altinity.com/altinity-kb-queries-and-syntax/time-zones/)。
