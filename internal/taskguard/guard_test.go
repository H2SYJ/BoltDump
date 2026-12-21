package taskguard

import (
	"strings"
	"testing"
)

func acquire(t *testing.T, r *Registry, id string, write bool, tables ...string) func() {
	t.Helper()
	release, err := r.Acquire(id, "endpoint", "db", tables, write)
	if err != nil {
		t.Fatalf("acquire %s: %v", id, err)
	}
	return release
}

func TestReadReadAllowsConcurrentBackups(t *testing.T) {
	r := NewRegistry()
	releaseA := acquire(t, r, "backup-a", false, "events")
	defer releaseA()
	releaseB := acquire(t, r, "backup-b", false, "events")
	defer releaseB()
	// Both read holds must remain until the last reader releases.
	releaseA()
	releaseB()
	if _, err := r.Acquire("restore-c", "endpoint", "db", []string{"events"}, true); err != nil {
		t.Fatalf("write after all readers released must succeed: %v", err)
	}
}

func TestWriteWriteAndReadWriteConflicts(t *testing.T) {
	t.Run("write/write", func(t *testing.T) {
		r := NewRegistry()
		release := acquire(t, r, "restore-a", true, "events")
		defer release()
		_, err := r.Acquire("restore-b", "endpoint", "db", []string{"events"}, true)
		if err == nil || !strings.Contains(err.Error(), "同表写入冲突") || !strings.Contains(err.Error(), "restore-a") {
			t.Fatalf("expected same-table write conflict naming the holder, got %v", err)
		}
		if !strings.Contains(err.Error(), "不覆盖已有表") {
			t.Fatalf("conflict must state the existing table is not overwritten: %v", err)
		}
	})
	t.Run("backup-read blocks restore-write", func(t *testing.T) {
		r := NewRegistry()
		release := acquire(t, r, "backup-a", false, "events")
		defer release()
		_, err := r.Acquire("restore-b", "endpoint", "db", []string{"events"}, true)
		if err == nil || !strings.Contains(err.Error(), "备份读取/恢复写入冲突") || !strings.Contains(err.Error(), "backup-a") {
			t.Fatalf("expected read/write conflict, got %v", err)
		}
	})
	t.Run("restore-write blocks backup-read", func(t *testing.T) {
		r := NewRegistry()
		release := acquire(t, r, "restore-a", true, "events")
		defer release()
		_, err := r.Acquire("backup-b", "endpoint", "db", []string{"events"}, false)
		if err == nil || !strings.Contains(err.Error(), "备份读取/恢复写入冲突") || !strings.Contains(err.Error(), "restore-a") {
			t.Fatalf("expected read/write conflict, got %v", err)
		}
	})
}

func TestDifferentTablesDatabasesEndpointsDoNotConflict(t *testing.T) {
	r := NewRegistry()
	release := acquire(t, r, "restore-a", true, "events")
	defer release()
	cases := []struct {
		name, endpoint, db string
		write              bool
	}{
		{"other table", "endpoint", "db", true},
		{"other database", "endpoint", "other", true},
		{"other endpoint", "other-endpoint", "db", true},
	}
	for _, tc := range cases {
		tables := []string{"users"}
		if tc.name != "other table" {
			tables = []string{"events"}
		}
		if _, err := r.Acquire(tc.name, tc.endpoint, tc.db, tables, tc.write); err != nil {
			t.Fatalf("%s must not conflict: %v", tc.name, err)
		}
	}
}

func TestPlanIsAtomicAndDuplicateTaskRejected(t *testing.T) {
	r := NewRegistry()
	release := acquire(t, r, "restore-a", true, "events")
	defer release()
	// users is free, events conflicts; the whole plan must be refused and
	// users must not be left held by the failed attempt.
	if _, err := r.Acquire("restore-b", "endpoint", "db", []string{"users", "events"}, true); err == nil {
		t.Fatal("expected conflict")
	}
	releaseUsers, err := r.Acquire("restore-c", "endpoint", "db", []string{"users"}, true)
	if err != nil {
		t.Fatalf("failed plan leaked a partial hold: %v", err)
	}
	defer releaseUsers()
	// The same task ID cannot run twice even on disjoint tables.
	if _, err := r.Acquire("restore-a", "endpoint", "db", []string{"users"}, true); err == nil {
		t.Fatal("duplicate task ID must be refused")
	}
}

func TestReleaseIsIdempotent(t *testing.T) {
	r := NewRegistry()
	release := acquire(t, r, "backup-a", false, "events")
	release()
	release()
	releaseEvents := acquire(t, r, "backup-b", false, "events")
	defer releaseEvents()
}
