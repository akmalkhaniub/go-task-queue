package queue_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/queue"
	"github.com/akmalkhaniub/go-task-queue/pkg/task"
	"github.com/akmalkhaniub/go-task-queue/pkg/worker"
)

func TestPriorityOrdering(t *testing.T) {
	pq := queue.NewPriorityQueue()

	// Push low, critical, standard
	tLow := task.NewTask("1", "test", nil, task.PriorityLow, 0)
	tCrit := task.NewTask("2", "test", nil, task.PriorityCritical, 0)
	tStd := task.NewTask("3", "test", nil, task.PriorityStandard, 0)

	pq.Push(tLow)
	pq.Push(tCrit)
	pq.Push(tStd)

	// Highest priority must pop first
	first, _ := pq.PopReady()
	if first.ID != "2" {
		t.Fatalf("expected Critical priority task ID '2', got %s", first.ID)
	}

	second, _ := pq.PopReady()
	if second.ID != "3" {
		t.Fatalf("expected Standard priority task ID '3', got %s", second.ID)
	}

	third, _ := pq.PopReady()
	if third.ID != "1" {
		t.Fatalf("expected Low priority task ID '1', got %s", third.ID)
	}
}

func TestExponentialRetryBackoff(t *testing.T) {
	tk := task.NewTask("retry-test", "test", nil, task.PriorityStandard, 3)

	d0 := tk.CalculateNextRetryBackoff(500*time.Millisecond, 30*time.Second)
	if d0 != 500*time.Millisecond {
		t.Errorf("expected 500ms, got %v", d0)
	}

	tk.MarkFailed("error 1")
	d1 := tk.CalculateNextRetryBackoff(500*time.Millisecond, 30*time.Second)
	if d1 != 1000*time.Millisecond {
		t.Errorf("expected 1000ms, got %v", d1)
	}

	tk.MarkFailed("error 2")
	d2 := tk.CalculateNextRetryBackoff(500*time.Millisecond, 30*time.Second)
	if d2 != 2000*time.Millisecond {
		t.Errorf("expected 2000ms, got %v", d2)
	}
}

func TestWorkerPoolExecution(t *testing.T) {
	pool := worker.NewPool(4, 100)

	var executedCount uint64
	pool.RegisterHandler("add-job", func(ctx context.Context, payload []byte) (string, error) {
		atomic.AddUint64(&executedCount, 1)
		return "ok", nil
	})

	pool.Start()

	totalTasks := 50
	for i := 0; i < totalTasks; i++ {
		tk := task.NewTask(fmt.Sprintf("t-%d", i), "add-job", nil, task.PriorityStandard, 1)
		pool.Submit(tk)
	}

	// Wait up to 3 seconds for all tasks to finish
	start := time.Now()
	for time.Since(start) < 3*time.Second {
		stats := pool.GetStats()
		if stats.CompletedTasks == uint64(totalTasks) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	pool.Stop()

	finalCount := atomic.LoadUint64(&executedCount)
	if finalCount != uint64(totalTasks) {
		t.Fatalf("expected %d executed tasks, got %d", totalTasks, finalCount)
	}
}

func TestConcurrentTaskSubmission(t *testing.T) {
	pool := worker.NewPool(8, 200)
	pool.RegisterHandler("concurrent-job", func(ctx context.Context, payload []byte) (string, error) {
		return "done", nil
	})
	pool.Start()

	var wg sync.WaitGroup
	submits := 100

	for i := 0; i < submits; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tk := task.NewTask(fmt.Sprintf("c-%d", id), "concurrent-job", nil, task.PriorityStandard, 1)
			pool.Submit(tk)
		}(i)
	}

	wg.Wait()

	// Wait for processing
	time.Sleep(500 * time.Millisecond)
	pool.Stop()

	stats := pool.GetStats()
	if stats.CompletedTasks != uint64(submits) {
		t.Fatalf("expected %d completed tasks, got %d", submits, stats.CompletedTasks)
	}
}
