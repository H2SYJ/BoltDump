// Package taskguard arbitrates table access within one BoltDump process.
package taskguard

import (
	"fmt"
	"sync"
)

// Table identifies a table on one ClickHouse endpoint.
type Table struct{ Endpoint, Database, Name string }

type holder struct {
	id    string
	write bool
}

// Registry reserves a whole plan atomically, never queuing or partially
// acquiring a plan. Read holds stack; a write needs the table to be alone.
type Registry struct {
	mu     sync.Mutex
	owners map[Table]map[*holder]bool
	byID   map[string]*holder
}

func NewRegistry() *Registry {
	return &Registry{owners: map[Table]map[*holder]bool{}, byID: map[string]*holder{}}
}

// Acquire reserves every table or refuses without reserving anything. A
// duplicate task ID is refused so the same version cannot run twice.
func (r *Registry) Acquire(id, endpoint, db string, tables []string, write bool) (func(), error) {
	if r == nil {
		return func() {}, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.check(id, endpoint, db, tables, write); err != nil {
		return nil, err
	}
	h := &holder{id: id, write: write}
	keys := make([]Table, 0, len(tables))
	for _, name := range tables {
		key := Table{endpoint, db, name}
		keys = append(keys, key)
		if r.owners[key] == nil {
			r.owners[key] = make(map[*holder]bool)
		}
		r.owners[key][h] = true
	}
	r.byID[id] = h
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, key := range keys {
			delete(r.owners[key], h)
			if len(r.owners[key]) == 0 {
				delete(r.owners, key)
			}
		}
		if r.byID[id] == h {
			delete(r.byID, id)
		}
	}, nil
}

// check reports the first conflict without mutating any state.
func (r *Registry) check(id, endpoint, db string, tables []string, write bool) error {
	if r.owners == nil {
		r.owners = map[Table]map[*holder]bool{}
	}
	if r.byID == nil {
		r.byID = map[string]*holder{}
	}
	if existing, ok := r.byID[id]; ok {
		access := "备份读取"
		if existing.write {
			access = "恢复写入"
		}
		return fmt.Errorf("任务 #%s 已在运行（%s），未重复创建", id, access)
	}
	for _, name := range tables {
		for h := range r.owners[Table{endpoint, db, name}] {
			if !write && !h.write {
				continue
			}
			access, conflict := "备份读取", "备份读取/恢复写入冲突"
			if h.write {
				access = "恢复写入"
				if write {
					conflict = "同表写入冲突"
				}
			}
			return fmt.Errorf("%s：%s.%s 正由 #%s %s，本次任务未启动，不覆盖已有表", conflict, db, name, h.id, access)
		}
	}
	return nil
}
