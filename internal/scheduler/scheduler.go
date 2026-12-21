package scheduler

import (
	"context"
	"sync"
	"time"

	"github.com/H2SYJ/BoltDump/internal/model"
)

type Runner func(context.Context, model.Schedule) error

type Service struct {
	mu        sync.Mutex
	schedules map[string]model.Schedule
	runner    Runner
	jobs      sync.WaitGroup
	stop      chan struct{}
	done      chan struct{}
}

func New(runner Runner) *Service {
	return &Service{schedules: make(map[string]model.Schedule), runner: runner, stop: make(chan struct{}), done: make(chan struct{})}
}

func (s *Service) Add(schedule model.Schedule) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if schedule.ID == "" {
		schedule.ID = "schedule-" + time.Now().Format("20060102150405.000000000")
	}
	if schedule.NextRun.IsZero() {
		schedule.NextRun = nextRun(time.Now(), schedule.Hour, schedule.Minute)
	}
	s.schedules[schedule.ID] = schedule
}

func (s *Service) Remove(id string) { s.mu.Lock(); defer s.mu.Unlock(); delete(s.schedules, id) }

func (s *Service) List() []model.Schedule {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]model.Schedule, 0, len(s.schedules))
	for _, value := range s.schedules {
		result = append(result, value)
	}
	return result
}

func (s *Service) Start(ctx context.Context) {
	go func() {
		defer close(s.done)
		defer s.jobs.Wait()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				s.tick(ctx)
			case <-s.stop:
				return
			}
		}
	}()
}

func (s *Service) Stop() { close(s.stop); <-s.done }

func (s *Service) tick(ctx context.Context) {
	now := time.Now()
	var due []model.Schedule
	s.mu.Lock()
	for id, schedule := range s.schedules {
		if !schedule.Enabled || schedule.NextRun.IsZero() || now.Before(schedule.NextRun) {
			continue
		}
		schedule.LastRun = now
		schedule.NextRun = nextRun(now, schedule.Hour, schedule.Minute)
		s.schedules[id] = schedule
		due = append(due, schedule)
	}
	s.mu.Unlock()
	for _, schedule := range due {
		if s.runner == nil {
			continue
		}
		s.jobs.Add(1)
		go s.runScheduled(ctx, schedule)
	}
}

func (s *Service) runScheduled(ctx context.Context, schedule model.Schedule) {
	defer s.jobs.Done()
	err := s.runner(ctx, schedule)
	s.mu.Lock()
	defer s.mu.Unlock()
	value, ok := s.schedules[schedule.ID]
	if !ok || !value.LastRun.Equal(schedule.LastRun) {
		return
	}
	value.LastError = ""
	if err != nil {
		value.LastError = err.Error()
	}
	s.schedules[schedule.ID] = value
}

func nextRun(now time.Time, hour, minute int) time.Time {
	if hour < 0 || hour > 23 {
		hour = 0
	}
	if minute < 0 || minute > 59 {
		minute = 0
	}
	next := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, now.Location())
	if !next.After(now) {
		next = next.AddDate(0, 0, 1)
	}
	return next
}
