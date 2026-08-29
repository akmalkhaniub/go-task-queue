package queue

import (
	"container/heap"
	"sync"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/task"
)

// taskHeap implements heap.Interface and holds Tasks.
type taskHeap []*task.Task

func (h taskHeap) Len() int { return len(h) }

func (h taskHeap) Less(i, j int) bool {
	// First order by NextRunTime (ready tasks first)
	if !h[i].NextRunTime.Equal(h[j].NextRunTime) {
		return h[i].NextRunTime.Before(h[j].NextRunTime)
	}
	// Second order by Priority (higher priority number first)
	return h[i].Priority > h[j].Priority
}

func (h taskHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].Index = i
	h[j].Index = j
}

func (h *taskHeap) Push(x any) {
	n := len(*h)
	item := x.(*task.Task)
	item.Index = n
	*h = append(*h, item)
}

func (h *taskHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // avoid memory leak
	item.Index = -1
	*h = old[0 : n-1]
	return item
}

// PriorityQueue wraps taskHeap with thread-safe synchronisation.
type PriorityQueue struct {
	heap taskHeap
	mux  sync.Mutex
	cond *sync.Cond
}

// NewPriorityQueue initializes a new empty priority queue.
func NewPriorityQueue() *PriorityQueue {
	pq := &PriorityQueue{
		heap: make(taskHeap, 0),
	}
	pq.cond = sync.NewCond(&pq.mux)
	heap.Init(&pq.heap)
	return pq
}

// Push adds a task to the priority queue.
func (pq *PriorityQueue) Push(t *task.Task) {
	pq.mux.Lock()
	defer pq.mux.Unlock()
	heap.Push(&pq.heap, t)
	pq.cond.Signal()
}

// PopReady retrieves the highest priority task ready for execution now.
// If no task is ready, returns nil and the wait duration until the earliest task becomes ready.
func (pq *PriorityQueue) PopReady() (*task.Task, time.Duration) {
	pq.mux.Lock()
	defer pq.mux.Unlock()

	if len(pq.heap) == 0 {
		return nil, 0
	}

	top := pq.heap[0]
	now := time.Now()

	if top.NextRunTime.After(now) {
		return nil, top.NextRunTime.Sub(now)
	}

	t := heap.Pop(&pq.heap).(*task.Task)
	return t, 0
}

// Len returns the current number of queued tasks.
func (pq *PriorityQueue) Len() int {
	pq.mux.Lock()
	defer pq.mux.Unlock()
	return pq.heap.Len()
}
