package scheduler

import (
	"context"
	"github.com/H2SYJ/BoltDump/internal/model"
	"testing"
	"time"
)

func TestDuePlanRunsOnlyOnce(t *testing.T) {
	calls := 0
	s := New(func(context.Context, model.Schedule) error { calls++; return nil })
	s.Add(model.Schedule{ID: "daily", Enabled: true, NextRun: time.Now().Add(-time.Second)})
	s.Add(model.Schedule{ID: "disabled", NextRun: time.Now().Add(-time.Second)})
	s.tick(context.Background())
	s.tick(context.Background())
	s.jobs.Wait()
	if calls != 1 {
		t.Fatalf("got %d executions", calls)
	}
}
