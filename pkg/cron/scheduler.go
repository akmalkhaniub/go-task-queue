package cron

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/task"
	"github.com/akmalkhaniub/go-task-queue/pkg/worker"
)

// ScheduledJob represents a recurring task definition.
type ScheduledJob struct {
	ID        string          `json:"id"`
	Interval  time.Duration   `json:"interval"`
	TaskType  string          `json:"task_type"`
	Payload   json.RawMessage `json:"payload"`
	Priority  task.Priority   `json:"priority"`
	LastRunAt *time.Time      `json:"last_run_at,omitempty"`
	NextRunAt time.Time       `json:"next_run_at"`
	RunCount  uint64          `json:"run_count"`
}

// Scheduler triggers periodic tasks on a background ticker.
type Scheduler struct {
	pool   *worker.Pool
	jobs   map[string]*ScheduledJob
	mux    sync.RWMutex
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewScheduler initializes the cron scheduler.
func NewScheduler(pool *worker.Pool) *Scheduler {
	ctx, cancel := context.WithCancel(context.Background())
	return &Scheduler{
		pool:   pool,
		jobs:   make(map[string]*ScheduledJob),
		ctx:    ctx,
		cancel: cancel,
	}
}

// RegisterIntervalJob registers a recurring job that fires every `interval`.
func (s *Scheduler) RegisterIntervalJob(id string, interval time.Duration, taskType string, payload []byte, priority task.Priority) {
	if interval <= 0 {
		interval = time.Second
	}
	s.mux.Lock()
	defer s.mux.Unlock()

	s.jobs[id] = &ScheduledJob{
		ID:        id,
		Interval:  interval,
		TaskType:  taskType,
		Payload:   payload,
		Priority:  priority,
		NextRunAt: time.Now().Add(interval),
	}
}

// Start launches the recurring scheduler loop.
func (s *Scheduler) Start() {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C:
				s.checkAndDispatch()
			}
		}
	}()
}

func (s *Scheduler) checkAndDispatch() {
	s.mux.Lock()
	defer s.mux.Unlock()

	now := time.Now()
	for _, job := range s.jobs {
		if !now.Before(job.NextRunAt) {
			job.RunCount++
			runAt := now
			job.LastRunAt = &runAt
			job.NextRunAt = now.Add(job.Interval)

			taskID := fmt.Sprintf("cron-%s-%d", job.ID, job.RunCount)
			t := task.NewTask(taskID, job.TaskType, job.Payload, job.Priority, 2)
			s.pool.Submit(t)
			slog.Info("Dispatched recurring cron task", "job_id", job.ID, "task_id", taskID, "type", job.TaskType)
		}
	}
}

// Stop gracefully shuts down the scheduler.
func (s *Scheduler) Stop() {
	s.cancel()
	s.wg.Wait()
}

// ListJobs returns registered scheduled jobs.
func (s *Scheduler) ListJobs() []*ScheduledJob {
	s.mux.RLock()
	defer s.mux.RUnlock()

	list := make([]*ScheduledJob, 0, len(s.jobs))
	for _, j := range s.jobs {
		list = append(list, j)
	}
	return list
}
