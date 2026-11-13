package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/dlq"
	"github.com/akmalkhaniub/go-task-queue/pkg/task"
)

func TestPool_SuccessTask(t *testing.T) {
	pool := NewPool(2, 10)
	var processed sync.WaitGroup
	processed.Add(1)

	pool.RegisterHandler("task.success", func(ctx context.Context, payload []byte) (string, error) {
		defer processed.Done()
		return "ok", nil
	})

	pool.Start()
	defer pool.Stop()

	tk := task.NewTask("success-1", "task.success", []byte(`{"val":1}`), task.PriorityHigh, 0)
	pool.Submit(tk)

	processed.Wait()

	// Wait briefly for telemetry update
	time.Sleep(50 * time.Millisecond)

	stats := pool.GetStats()
	if stats.CompletedTasks != 1 {
		t.Errorf("expected 1 completed task, got %d", stats.CompletedTasks)
	}

	stored, ok := pool.GetStore().Get("success-1")
	if !ok || stored.GetStatus() != task.StatusCompleted {
		t.Errorf("expected stored task status COMPLETED, got %v", stored.GetStatus())
	}
}

func TestPool_DLQForwardingOnPermanentFailure(t *testing.T) {
	pool := NewPool(2, 10)
	deadLetterQueue := dlq.NewQueue()
	pool.SetDLQ(deadLetterQueue)

	pool.RegisterHandler("task.fail", func(ctx context.Context, payload []byte) (string, error) {
		return "", errors.New("unrecoverable disk error")
	})

	pool.Start()
	defer pool.Stop()

	// Task with 0 retries will fail immediately on first attempt
	tk := task.NewTask("fail-1", "task.fail", []byte(`{}`), task.PriorityStandard, 0)
	pool.Submit(tk)

	// Poll until task arrives in DLQ or timeout
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if deadLetterQueue.Count() == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	if deadLetterQueue.Count() != 1 {
		t.Fatalf("expected 1 entry in DLQ, got %d", deadLetterQueue.Count())
	}

	entry, exists := deadLetterQueue.Get("fail-1")
	if !exists {
		t.Fatal("expected entry 'fail-1' in DLQ")
	}
	if entry.LastError != "unrecoverable disk error" {
		t.Errorf("expected error 'unrecoverable disk error', got %q", entry.LastError)
	}

	stats := pool.GetStats()
	if stats.FailedTasks != 1 {
		t.Errorf("expected 1 failed task in stats, got %d", stats.FailedTasks)
	}
}

func TestPool_MissingHandlerRoutesToDLQ(t *testing.T) {
	pool := NewPool(1, 5)
	deadLetterQueue := dlq.NewQueue()
	pool.SetDLQ(deadLetterQueue)

	pool.Start()
	defer pool.Stop()

	tk := task.NewTask("missing-handler-1", "unregistered.type", []byte{}, task.PriorityLow, 0)
	pool.Submit(tk)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if deadLetterQueue.Count() == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	if deadLetterQueue.Count() != 1 {
		t.Fatalf("expected missing handler task to route to DLQ, got count %d", deadLetterQueue.Count())
	}
}
