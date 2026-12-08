# Agent 工作规则

## 通用规则

1. 用中文交流
2. 项目目录下如果有 `AGENTS.md` 文件需要遵守文件规则
3. 提交信息使用英文，遵循 Conventional Commits 风格（如 `fix(backup): ...`）

## ClickHouse 版本兼容规则

用户环境存在较旧版本的 ClickHouse（<22.12），调用 ClickHouse 函数/语法前必须确认其在目标版本已存在：

1. 优先使用长期存在的函数；对版本敏感的功能需按版本做兼容处理或降级方案，例如 `serverTimezone()` 仅 22.12+ 存在，旧版本需回退到 `timeZone()`
2. 遇到 `Code: 46. DB::Exception: Unknown function xxx`（UNKNOWN_FUNCTION）错误时，说明该函数在当前版本不存在，需要回退方案而不是直接报错
3. 常见版本敏感点：`serverTimezone()`（22.12+）、`formatRow`（22.9+）、`session_timezone` 相关行为；写新功能前先查 ClickHouse 官方文档确认函数引入版本
