package app

import (
	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/logging"
	"sync"
)

// Accept only known UI messages, never arbitrary form text or credentials.
var validation = map[string]string{"v0": "请选择至少一张表", "v1": "请填写共用日期字段；结束时间须晚于开始时间。", "v2": "连接成功，但未读取到表；请检查源库名称和读取权限。", "v3": "请输入 Windows 绝对目录或 UNC 共享路径", "v4": "另一任务正在运行", "v5": "请输入已存在的 Atomic 目标库", "v6": "连接地址无效，请检查格式"}

// journal maps user-visible operation results onto the leveled file log.
// The legacy events.json writer is retired: the file on disk is left
// untouched, and the UI reads the new daily log instead. In-memory entries
// are kept only so existing callers/tests can inspect what was journaled
// this session; the log file is the source of truth.
type journal struct {
	mu     sync.Mutex
	events []journalEntry
}

// Category keeps the test-facing name of the entry's module: 备份 / 恢复 /
// 连接 etc., matching what the log line writes into its module column.
type journalEntry struct {
	Level    logging.Level
	Category string
	Message  string
}

func (j *journal) append(level logging.Level, module, message string) {
	j.mu.Lock()
	j.events = append(j.events, journalEntry{level, module, message})
	j.mu.Unlock()
}

// record journals an operation result: a nil error is info-level "成功";
// a failure is error-level with credentials and tokens stripped by
// SafeReason so a paste-worthy error can never leak a password into the
// log file.
func (j *journal) record(category string, err error) {
	if err == nil {
		j.recordMessage(category, "成功")
		return
	}
	message := clickhouse.SafeReason(err.Error())
	j.append(logging.Error, category, message)
	if logger := logging.Default(); logger != nil {
		logger.Errorf(category, "%s", message)
	}
}

// recordMessage writes an entry whose message is fixed UI wording, not a
// user or error string, so it needs no redaction pass.
func (j *journal) recordMessage(category, message string) {
	j.append(logging.Info, category, message)
	if logger := logging.Default(); logger != nil {
		logger.Infof(category, "%s", message)
	}
}

// recordTaskMessage writes a fixed UI message tagged with the execution task
// ID, so a manual stop entry is visible both globally and in that task's log.
func (j *journal) recordTaskMessage(taskID, category, message string) {
	j.append(logging.Info, category, message)
	if logger := logging.Default(); logger != nil {
		logger.WithTask(taskID).Infof(category, "%s", message)
	}
}

func (j *journal) list() []journalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	return append([]journalEntry(nil), j.events...)
}
