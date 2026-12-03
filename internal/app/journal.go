package app

import (
	"encoding/json"
	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/storage"
	"log"
	"os"
	"slices"
	"sync"
	"time"
)

// Accept only known UI messages, never arbitrary form text or credentials.
var validation = map[string]string{"v0": "请选择至少一张表", "v1": "请填写共用日期字段；结束时间须晚于开始时间。", "v2": "连接成功，但未读取到表；请检查源库名称和读取权限。", "v3": "请输入 Windows 绝对目录或 UNC 共享路径", "v4": "另一任务正在运行", "v5": "请输入已存在的 Atomic 目标库", "v6": "连接地址无效，请检查格式"}

type event struct {
	Time              time.Time
	Category, Message string
}
type journal struct {
	mu     sync.Mutex
	path   string
	events []event
}

func (j *journal) trim() {
	cut := time.Now().AddDate(0, 0, -30)
	j.events = slices.DeleteFunc(j.events, func(v event) bool { return v.Time.Before(cut) })
}
func (j *journal) open(path string) error {
	j.path = path
	b, e := os.ReadFile(path)
	if os.IsNotExist(e) {
		return nil
	}
	if e != nil {
		return e
	}
	if e = json.Unmarshal(b, &j.events); e != nil {
		return e
	}
	j.trim()
	return storage.AtomicWriteJSON(path, j.events)
}

func (j *journal) record(category string, err error) {
	message := "成功"
	if err != nil {
		message = clickhouse.SafeReason(err.Error())
	}
	j.recordMessage(category, message)
}

// recordMessage writes an entry whose message is fixed UI wording, not a user
// or error string, so it needs no redaction pass.
func (j *journal) recordMessage(category, message string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.trim()
	j.events = append(j.events, event{time.Now(), category, message})
	if e := storage.AtomicWriteJSON(j.path, j.events); e != nil {
		log.Printf("无法保存操作日志: %v", e)
	}
}
func (j *journal) list() []event {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.trim()
	return slices.Clone(j.events)
}
