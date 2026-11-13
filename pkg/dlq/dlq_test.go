package dlq

import (
	"fmt"
	"sync"
	"testing"

	"github.com/akmalkhaniub/go-task-queue/pkg/task"
)

func TestDLQ_PushAndGet(t *testing.T) {
	q := NewQueue()
	tk := task.NewTask("task-1", "email.send", []byte(`{"to":"test@example.com"}`), task.PriorityHigh, 3)

	q.Push(tk, "smtp connection timeout")

	if q.Count() != 1 {
		t.Fatalf("expected count 1, got %d", q.Count())
	}

	entry, exists := q.Get("task-1")
	if !exists {
		t.Fatal("expected entry to exist")
	}
	if entry.LastError != "smtp connection timeout" {
		t.Errorf("expected 'smtp connection timeout', got %q", entry.LastError)
	}
	if entry.Replayed {
		t.Error("expected replayed to be false")
	}
}

func TestDLQ_Replay(t *testing.T) {
	q := NewQueue()
	tk := task.NewTask("task-replay", "payment.charge", []byte(`{"amount":100}`), task.PriorityCritical, 3)
	tk.RetryCount = 3
	tk.SetStatus(task.StatusFailed)

	q.Push(tk, "card gateway error")

	replayedTask, err := q.Replay("task-replay")
	if err != nil {
		t.Fatalf("unexpected error replaying task: %v", err)
	}

	if replayedTask.RetryCount != 0 {
		t.Errorf("expected RetryCount reset to 0, got %d", replayedTask.RetryCount)
	}
	if replayedTask.GetStatus() != task.StatusPending {
		t.Errorf("expected status %v, got %v", task.StatusPending, replayedTask.GetStatus())
	}

	entry, _ := q.Get("task-replay")
	if !entry.Replayed {
		t.Error("expected entry.Replayed to be true")
	}

	// Replay non-existent task
	_, err = q.Replay("non-existent")
	if err == nil {
		t.Error("expected error for non-existent task")
	}
}

func TestDLQ_DeleteAndPurge(t *testing.T) {
	q := NewQueue()
	tk1 := task.NewTask("task-1", "test", []byte{}, task.PriorityStandard, 1)
	tk2 := task.NewTask("task-2", "test", []byte{}, task.PriorityStandard, 1)

	q.Push(tk1, "err 1")
	q.Push(tk2, "err 2")

	if q.Count() != 2 {
		t.Fatalf("expected count 2, got %d", q.Count())
	}

	deleted := q.Delete("task-1")
	if !deleted || q.Count() != 1 {
		t.Errorf("failed to delete task-1: deleted=%v, count=%d", deleted, q.Count())
	}

	purged := q.Purge()
	if purged != 1 || q.Count() != 0 {
		t.Errorf("failed to purge DLQ: purged=%d, count=%d", purged, q.Count())
	}
}

func TestDLQ_ConcurrentAccess(t *testing.T) {
	q := NewQueue()
	var wg sync.WaitGroup
	const iterations = 50

	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			taskID := fmt.Sprintf("task-conc-%d", id)
			tk := task.NewTask(taskID, "concurrent", []byte{}, task.PriorityStandard, 2)
			q.Push(tk, "error")
			q.Get(taskID)
			_ = q.List()
		}(i)
	}

	wg.Wait()

	if q.Count() != iterations {
		t.Fatalf("expected %d entries, got %d", iterations, q.Count())
	}
}
