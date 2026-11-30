package queue_test

import (
	"fmt"
	"testing"

	"github.com/akmalkhaniub/go-task-queue/pkg/queue"
	"github.com/akmalkhaniub/go-task-queue/pkg/task"
)

func BenchmarkPriorityQueuePushPop(b *testing.B) {
	pq := queue.NewPriorityQueue()
	priorities := []task.Priority{
		task.PriorityLow,
		task.PriorityStandard,
		task.PriorityHigh,
		task.PriorityCritical,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tk := task.NewTask(fmt.Sprintf("bench-%d", i), "bench", nil, priorities[i%len(priorities)], 1)
		pq.Push(tk)
		_, _ = pq.PopReady()
	}
}
