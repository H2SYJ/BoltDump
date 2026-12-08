# BoltDump

Windows 单机 ClickHouse 备份与恢复工具。桌面窗口显示本机仪表盘，通知区域图标可重新打开窗口。关闭窗口不影响定时备份；从托盘退出或注销后停止，不安装服务，不补跑离线期间的计划。

## 启动

```powershell
go test ./...
go build -ldflags="-H=windowsgui" -o boltdump.exe ./cmd/boltdump
.\boltdump.exe
```

以上构建命令面向 Windows x64；GUI 子系统不会为双击启动创建控制台，重定向标准错误的 `--no-browser` 测试仍可读取服务地址。更换图标后，在仓库根目录执行 `go run github.com/akavel/rsrc@v0.10.2 -ico cmd/boltdump/assets/boltdump.ico -o cmd/boltdump/icon_windows_amd64.syso` 重新生成 Windows 资源。

需要 Go 1.24+。在「新建备份」填写 ClickHouse HTTP(S) 地址、用户、源库、表名和绝对目标路径。本地示例 `D:\Backups`；NAS 示例 `\\nas\share\backups`，通过当前 Windows 用户访问。在「设置」可管理多个连接、切换主题。`clickhouse://用户@主机:9000/库名` 使用原生 TCP（启用 TLS 时默认端口 9440）；生产环境建议开启服务器证书校验；可包含密码。显式 HTTPS 不会自动降级。密码默认仅本次运行有效，可按连接勾选由 Windows DPAPI 加密保存。旧版默认连接仍支持 `BOLTDUMP_PASSWORD`。远程连接建议 HTTPS。其余连接配置、上次选择的目录与每日计划保存在 `%APPDATA%\BoltDump\config.json`。

## 操作与边界

- 每次全量或按日期备份都会创建独立版本；日期范围含起点、不含终点，界面按本地时间输入后转 UTC。历史页列出当前目录的版本，切换目录请先保存配置。无自动清理。
- 数据写入 `<目录>/backups/<id>/tables` 的分表 JSONEachRow 文件，按表记录 SHA-256 与完成状态。进程中断或手动停止后，历史页可续接：复核已完成文件，重新导出未完成表。按表读取，不是跨表事务快照；要求一致切点时先暂停源端写入及 DDL。
- 按日期备份的分片不再拼接成单表文件：每行按日期列所在时区的自然日写入 `tables/<表名>/<YYYY-MM-DD>.sliceNNNN.jsonl`，分片文件就是最终产物，清单记录「日期 → 文件」映射与每个文件的 SHA-256。时区取 `DateTime('Zone')` 声明的时区，未声明时取源库 `session_timezone`；「一天」是该时区的自然日，因此同一界面日期在夏令时切换处仍是完整自然日。旧版本产生的单文件备份保持原样，不自动转换。
- 旧版 ClickHouse 的指定会话时区支持因版本而异；用户显式设置遭服务器拒绝时不会自动删除或改用其他时区。已验证范围与待确认事项见 [旧版时区兼容性](docs/clickhouse-timezone-compatibility.md)。
- 恢复向导可选日期范围（起止均含当天，留空恢复全部日期）：按天存储的备份只读取所选日期的文件，缺失日期跳过并在恢复结果中列出实际恢复与跳过的日期；单文件布局的旧备份忽略该选择。
- 备份或恢复进行中，总览页任务区显示「停止备份/停止恢复」：二次确认后取消当前任务，程序与定时调度不受影响。停止与进程中断走同一续接机制，但清单与日志区分文案：手动停止记「任务已手动停止，可续接」及「备份/恢复 · 用户手动停止」，进程中断记「任务中断」。备份当前表的 `.part` 部分文件随停止删除；恢复停止后目标库可能留下 `_boltdump_` 临时表（随机命名，续接时以新随机名重建），不会自动删除，需要时可手动清理。停止是终态，不提供暂停/继续；只能从历史页续接重导未完成表。无任务运行时取消接口为幂等空操作。
- 从历史选择版本，输入**已存在的 Atomic 目标库**。默认在写入前列出所有同名表并停止，选择「明确跳过」后重新发起才跳过。新表在随机命名的临时表中写入，校验文件摘要后原子改名，不向已有表追加。恢复页使用持久化任务和表 UUID 核验改名断点，不凭表名认定成功。进程被杀或异常失败可能留下 `_boltdump_` 临时表；不会自动删除数据库对象。
- 仅恢复受信任的本地/NAS 备份。清单包含可执行的建表 DDL，SHA-256 用于发现数据损坏，不是来源认证。在可信存储上限制写权限。首版面向单机普通数据表（英文标识符），非集群迁移工具；视图、外部引擎、跨库依赖和服务器配置不属于已验证范围。
- 「托盘与定时」使用当前备份表单建立每日计划，按 Windows 本地时间触发，任务占用时不并发写入。计划绑定建立时的连接；关闭窗口后仍可从系统托盘重新打开或退出。操作日志在「日志」页保留最近 30 天，不影响备份版本保留。

## 验证

`go test ./...` 检查文件清单、按表提交、中断状态、恢复冲突与调度；`go vet ./...` 做静态检查。Windows 上运行下面的集成测试需要 Docker 和 Python 3：

```powershell
python testdata/smoke.py .\boltdump.exe
python testdata/smoke.py .\boltdump.exe --native
python testdata/tls_smoke.py .\boltdump.exe # 另需 OpenSSL
# 1010×693 桌面布局、日志与主题（需要 Edge 与 Node.js 22+）
node testdata/desktop-smoke.mjs .\boltdump.exe
```

脚本启动一次性 ClickHouse 25.3 容器、随机端口和独立配置目录，验两表全量/日期备份与恢复、同名表停止/跳过、多个版本、未完成拒绝及模拟持久化断点续接，并输出本地耗时和吞吐。输出是小数据集的功能冒烟记录，不能代表大表或 NAS 性能。真实 NAS、Windows 注销/通知区域交互和进程强杀仍需独立验收。

## 代码位置

`internal/clickhouse` 为数据源适配层；`internal/backup`、`internal/restore` 和 `internal/storage` 负责传输与持久化；`internal/scheduler` 不依赖桌面；`internal/app/web` 和 `internal/tray` 分别实现界面与 Windows 通知区域。
