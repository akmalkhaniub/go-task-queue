package worker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/dlq"
	"github.com/akmalkhaniub/go-task-queue/pkg/queue"
	"github.com/akmalkhaniub/go-task-queue/pkg/task"
)

// HandlerFunc is the signature for task execution callbacks.
type HandlerFunc func(ctx context.Context, payload []byte) (string, error)

// Registry stores task status and history for querying.
type TaskStore struct {
	tasks map[string]*task.Task
	mux   sync.RWMutex
}

func NewTaskStore() *TaskStore {
	return &TaskStore{
		tasks: make(map[string]*task.Task),
	}
}

func (s *TaskStore) Save(t *task.Task) {
	s.mux.Lock()
	defer s.mux.Unlock()
	s.tasks[t.ID] = t
}

func (s *TaskStore) Get(id string) (*task.Task, bool) {
	s.mux.RLock()
	defer s.mux.RUnlock()
	t, ok := s.tasks[id]
	return t, ok
}

func (s *TaskStore) List() []*task.Task {
	s.mux.RLock()
	defer s.mux.RUnlock()
	list := make([]*task.Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		list = append(list, t)
	}
	return list
}

// Pool manages a pool of worker goroutines and dispatches tasks.
type Pool struct {
	workerCount     int
	queue           *queue.PriorityQueue
	store           *TaskStore
	dlq             *dlq.Queue
	handlers        map[string]HandlerFunc
	handlersMux     sync.RWMutex
	jobsChan        chan *task.Task
	wg              sync.WaitGroup
	ctx             context.Context
	cancel          context.CancelFunc
	completedTasks  uint64
	failedTasks     uint64
	retriedTasks    uint64
	runningWorkers  int64
}

// NewPool initializes a new worker pool.
func NewPool(workerCount int, queueCapacity int) *Pool {
	ctx, cancel := context.WithCancel(context.Background())
	return &Pool{
		workerCount: workerCount,
		queue:       queue.NewPriorityQueue(),
		store:       NewTaskStore(),
		handlers:    make(map[string]HandlerFunc),
		jobsChan:    make(chan *task.Task, queueCapacity),
		ctx:         ctx,
		cancel:      cancel,
	}
}

// RegisterHandler binds a task type name to its processing handler function.
func (p *Pool) RegisterHandler(taskType string, handler HandlerFunc) {
	p.handlersMux.Lock()
	defer p.handlersMux.Unlock()
	p.handlers[taskType] = handler
}

// SetDLQ configures an optional Dead-Letter Queue to automatically quarantine tasks that exceed max retries.
func (p *Pool) SetDLQ(d *dlq.Queue) {
	p.dlq = d
}

// GetDLQ returns the configured DLQ.
func (p *Pool) GetDLQ() *dlq.Queue {
	return p.dlq
}

// Submit adds a task to the queue and records it in the store.
func (p *Pool) Submit(t *task.Task) {
	p.store.Save(t)
	p.queue.Push(t)
}

// Start launches the dispatcher and worker goroutines.
func (p *Pool) Start() {
	slog.Info("Starting Worker Pool", "workers", p.workerCount)

	// Launch worker goroutines
	for i := 1; i <= p.workerCount; i++ {
		p.wg.Add(1)
		go p.workerLoop(i)
	}

	// Launch dispatcher goroutine
	p.wg.Add(1)
	go p.dispatcherLoop()
}

func (p *Pool) dispatcherLoop() {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			slog.Info("Dispatcher shutting down")
			return
		default:
			t, waitDur := p.queue.PopReady()
			if t != nil {
				select {
				case p.jobsChan <- t:
				case <-p.ctx.Done():
					return
				}
			} else {
				// Sleep until next task or short interval if empty
				sleepTime := 50 * time.Millisecond
				if waitDur > 0 && waitDur < sleepTime {
					sleepTime = waitDur
				}
				time.Sleep(sleepTime)
			}
		}
	}
}

func (p *Pool) workerLoop(workerID int) {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			return
		case t, ok := <-p.jobsChan:
			if !ok {
				return
			}
			p.executeTask(workerID, t)
		}
	}
}

func (p *Pool) executeTask(workerID int, t *task.Task) {
	atomic.AddInt64(&p.runningWorkers, 1)
	defer atomic.AddInt64(&p.runningWorkers, -1)

	p.handlersMux.RLock()
	handler, exists := p.handlers[t.Type]
	p.handlersMux.RUnlock()

	now := time.Now()
	t.StartedAt = &now
	t.SetStatus(task.StatusRunning)

	if !exists {
		errMsg := fmt.Sprintf("no handler registered for task type %q", t.Type)
		slog.Error("Task execution failed", "worker", workerID, "task_id", t.ID, "err", errMsg)
		t.MarkFailed(errMsg)
		atomic.AddUint64(&p.failedTasks, 1)
		if p.dlq != nil {
			p.dlq.Push(t, errMsg)
		}
		return
	}

	slog.Info("Worker executing task", "worker", workerID, "task_id", t.ID, "type", t.Type, "priority", t.Priority)

	// Execute with per-task timeout
	taskCtx, taskCancel := context.WithTimeout(p.ctx, 30*time.Second)
	result, err := handler(taskCtx, t.Payload)
	taskCancel()

	if err != nil {
		slog.Warn("Task execution error", "task_id", t.ID, "err", err, "retry_count", t.RetryCount)
		willRetry := t.MarkFailed(err.Error())
		if willRetry {
			atomic.AddUint64(&p.retriedTasks, 1)
			p.queue.Push(t) // Re-enqueue for exponential backoff
		} else {
			atomic.AddUint64(&p.failedTasks, 1)
			if p.dlq != nil {
				p.dlq.Push(t, err.Error())
			}
		}
		return
	}

	t.MarkCompleted(result)
	atomic.AddUint64(&p.completedTasks, 1)
	slog.Info("Task completed successfully", "worker", workerID, "task_id", t.ID)
}

// Stop initiates graceful shutdown, waiting for active workers to complete.
func (p *Pool) Stop() {
	slog.Info("Initiating worker pool graceful shutdown...")
	p.cancel()
	close(p.jobsChan)
	p.wg.Wait()
	slog.Info("All workers gracefully stopped")
}

// Stats returns a snapshot of pool telemetry.
type PoolStats struct {
	WorkerCount    int    `json:"total_workers"`
	ActiveWorkers  int64  `json:"active_workers"`
	QueueDepth     int    `json:"queue_depth"`
	CompletedTasks uint64 `json:"completed_tasks"`
	FailedTasks    uint64 `json:"failed_tasks"`
	RetriedTasks   uint64 `json:"retried_tasks"`
}

func (p *Pool) GetStats() PoolStats {
	return PoolStats{
		WorkerCount:    p.workerCount,
		ActiveWorkers:  atomic.LoadInt64(&p.runningWorkers),
		QueueDepth:     p.queue.Len(),
		CompletedTasks: atomic.LoadUint64(&p.completedTasks),
		FailedTasks:    atomic.LoadUint64(&p.failedTasks),
		RetriedTasks:   atomic.LoadUint64(&p.retriedTasks),
	}
}

func (p *Pool) GetStore() *TaskStore {
	return p.store
}
