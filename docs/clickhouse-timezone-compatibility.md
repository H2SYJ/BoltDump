# ClickHouse 旧版时区兼容性

连接参数是用户明确配置，服务器不接受时备份会失败；不会为了兼容自动移除用户参数或悄悄切换时区。`session_timezone` 和 `use_client_time_zone` 不应假设为所有 ClickHouse 版本或协议均支持的服务器设置：其中 `use_client_time_zone` 在 clickhouse-client 中是客户端选项，并不等同于本应用的服务器连接参数。

复测官方 `clickhouse/clickhouse-server:22.8` 镜像（镜像摘要 `sha256:19e6d9b9225548c46f0cc07df48df32b45fbebbeb03b8c335d47a837a6cc90b9`）时，HTTP 连接显式配置 `session_timezone=Asia/Shanghai` 返回 `Code: 115 ... Unknown setting session_timezone`，所以该构建无法通过这个设置建立指定会话时区。服务器时区为 UTC 时，不指定该参数的 HTTP 分片备份和 native 导出已验证；这不能证明不同时区的指定会话场景。实际环境请向管理员核实服务端版本、该设置的支持情况及所需时区，不要直接删除参数后假设结果等价。

当服务器支持指定会话时区但缺少 `serverTimezone()` 时，应用按查询到的会话时区划分自然日并以 epoch tick 序列化无显式时区的日期时间列；不依赖猜测服务器的时区。对于不支持指定会话时区的 22.8 服务，如果业务要求指定非服务器时区，当前没有已验证的等价替代方案；需要确认可用的服务器/客户端方案并完成端到端复测，或升级到支持所需设置的版本后再验证。切勿在未经业务确认的情况下改变服务器全局时区或丢弃用户设置。

参考：[ClickHouse SET 文档](https://clickhouse.com/docs/sql-reference/statements/set)；[Altinity 时区说明](https://kb.altinity.com/altinity-kb-queries-and-syntax/time-zones/)。
