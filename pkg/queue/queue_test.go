package queue_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/dag"
	"github.com/akmalkhaniub/go-task-queue/pkg/dlq"
	"github.com/akmalkhaniub/go-task-queue/pkg/queue"
	"github.com/akmalkhaniub/go-task-queue/pkg/task"
	"github.com/akmalkhaniub/go-task-queue/pkg/worker"
)

func TestPriorityOrdering(t *testing.T) {
	pq := queue.NewPriorityQueue()

	tLow := task.NewTask("1", "test", nil, task.PriorityLow, 0)
	tCrit := task.NewTask("2", "test", nil, task.PriorityCritical, 0)
	tStd := task.NewTask("3", "test", nil, task.PriorityStandard, 0)

	pq.Push(tLow)
	pq.Push(tCrit)
	pq.Push(tStd)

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

func TestDAGWorkflowExecution(t *testing.T) {
	pool := worker.NewPool(4, 50)
	var executionOrder []string
	var orderMux sync.Mutex

	pool.RegisterHandler("fetch-step", func(ctx context.Context, payload []byte) (string, error) {
		orderMux.Lock()
		executionOrder = append(executionOrder, "step1")
		orderMux.Unlock()
		return "fetched", nil
	})

	pool.RegisterHandler("transform-step", func(ctx context.Context, payload []byte) (string, error) {
		orderMux.Lock()
		executionOrder = append(executionOrder, "step2")
		orderMux.Unlock()
		return "transformed", nil
	})

	pool.RegisterHandler("report-step", func(ctx context.Context, payload []byte) (string, error) {
		orderMux.Lock()
		executionOrder = append(executionOrder, "step3")
		orderMux.Unlock()
		return "reported", nil
	})

	pool.Start()
	defer pool.Stop()

	dagEngine := dag.NewEngine(pool)
	wf := dag.NewWorkflow("wf-1", "ETL Pipeline")

	wf.AddNode(&dag.Node{ID: "fetch", Type: "fetch-step", DependsOn: []string{}})
	wf.AddNode(&dag.Node{ID: "transform", Type: "transform-step", DependsOn: []string{"fetch"}})
	wf.AddNode(&dag.Node{ID: "report", Type: "report-step", DependsOn: []string{"transform"}})

	err := dagEngine.Submit(wf)
	if err != nil {
		t.Fatalf("unexpected DAG submit error: %v", err)
	}

	// Wait up to 3 seconds for DAG completion
	start := time.Now()
	for time.Since(start) < 3*time.Second {
		current, _ := dagEngine.GetWorkflow("wf-1")
		if current.Status == dag.WorkflowCompleted {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	current, _ := dagEngine.GetWorkflow("wf-1")
	if current.Status != dag.WorkflowCompleted {
		t.Fatalf("expected workflow COMPLETED, got %s", current.Status)
	}

	orderMux.Lock()
	defer orderMux.Unlock()
	if len(executionOrder) != 3 || executionOrder[0] != "step1" || executionOrder[1] != "step2" || executionOrder[2] != "step3" {
		t.Fatalf("invalid DAG execution sequence: %v", executionOrder)
	}
}

func TestDeadLetterQueueReplay(t *testing.T) {
	q := dlq.NewQueue()
	tk := task.NewTask("dead-1", "failing-job", nil, task.PriorityStandard, 1)

	q.Push(tk, "fatal connection error")

	entries := q.List()
	if len(entries) != 1 {
		t.Fatalf("expected 1 DLQ entry, got %d", len(entries))
	}

	replayed, err := q.Replay("dead-1")
	if err != nil {
		t.Fatalf("unexpected replay error: %v", err)
	}

	if replayed.RetryCount != 0 || replayed.GetStatus() != task.StatusPending {
		t.Fatalf("expected reset status PENDING and 0 retries, got status %s, retries %d", replayed.GetStatus(), replayed.RetryCount)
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
