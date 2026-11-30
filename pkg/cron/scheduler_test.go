package cron_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/cron"
	"github.com/akmalkhaniub/go-task-queue/pkg/task"
	"github.com/akmalkhaniub/go-task-queue/pkg/worker"
)

func TestScheduler_RegisterListAndZeroIntervalGuard(t *testing.T) {
	pool := worker.NewPool(1, 10)
	sched := cron.NewScheduler(pool)

	sched.RegisterIntervalJob("job-zero", 0, "noop", []byte(`{}`), task.PriorityStandard)
	jobs := sched.ListJobs()
	if len(jobs) != 1 {
		t.Fatalf("expected 1 job, got %d", len(jobs))
	}
	if jobs[0].Interval != time.Second {
		t.Fatalf("expected non-positive interval to clamp to 1s, got %v", jobs[0].Interval)
	}
}

func TestScheduler_DispatchesRecurringJob(t *testing.T) {
	pool := worker.NewPool(2, 20)
	var runs atomic.Int32
	pool.RegisterHandler("tick", func(ctx context.Context, payload []byte) (string, error) {
		runs.Add(1)
		return "ok", nil
	})
	pool.Start()
	defer pool.Stop()

	sched := cron.NewScheduler(pool)
	sched.RegisterIntervalJob("fast-tick", 100*time.Millisecond, "tick", []byte(`{}`), task.PriorityHigh)
	sched.Start()
	defer sched.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runs.Load() >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if runs.Load() < 1 {
		t.Fatalf("expected cron scheduler to dispatch at least 1 job, got %d", runs.Load())
	}
}
