package dlq

import (
	"fmt"
	"sync"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/task"
)

// DeadLetterEntry represents a quarantined task that exhausted all retry attempts.
type DeadLetterEntry struct {
	Task      *task.Task `json:"task"`
	FailedAt  time.Time  `json:"failed_at"`
	LastError string     `json:"last_error"`
	Replayed  bool       `json:"replayed"`
}

// Queue holds dead-lettered tasks in a thread-safe registry.
type Queue struct {
	entries map[string]*DeadLetterEntry
	mux     sync.RWMutex
}

// NewQueue initializes an empty Dead Letter Queue.
func NewQueue() *Queue {
	return &Queue{
		entries: make(map[string]*DeadLetterEntry),
	}
}

// Push moves a failed task into the DLQ.
func (q *Queue) Push(t *task.Task, lastError string) {
	q.mux.Lock()
	defer q.mux.Unlock()

	q.entries[t.ID] = &DeadLetterEntry{
		Task:      t,
		FailedAt:  time.Now(),
		LastError: lastError,
		Replayed:  false,
	}
}

// List returns all dead-letter entries.
func (q *Queue) List() []*DeadLetterEntry {
	q.mux.RLock()
	defer q.mux.RUnlock()

	list := make([]*DeadLetterEntry, 0, len(q.entries))
	for _, entry := range q.entries {
		list = append(list, entry)
	}
	return list
}

// Get fetches a single DLQ entry.
func (q *Queue) Get(taskID string) (*DeadLetterEntry, bool) {
	q.mux.RLock()
	defer q.mux.RUnlock()

	entry, exists := q.entries[taskID]
	return entry, exists
}

// Replay resets retry counter and marks the DLQ entry for re-submission.
func (q *Queue) Replay(taskID string) (*task.Task, error) {
	q.mux.Lock()
	defer q.mux.Unlock()

	entry, exists := q.entries[taskID]
	if !exists {
		return nil, fmt.Errorf("task %q not found in DLQ", taskID)
	}

	entry.Replayed = true
	t := entry.Task
	t.RetryCount = 0
	t.SetStatus(task.StatusPending)
	t.NextRunTime = time.Now()

	return t, nil
}

// Count returns the number of dead-letter entries.
func (q *Queue) Count() int {
	q.mux.RLock()
	defer q.mux.RUnlock()
	return len(q.entries)
}

// Delete removes an entry from the DLQ.
func (q *Queue) Delete(taskID string) bool {
	q.mux.Lock()
	defer q.mux.Unlock()
	if _, exists := q.entries[taskID]; exists {
		delete(q.entries, taskID)
		return true
	}
	return false
}

// Purge removes all entries from the DLQ.
func (q *Queue) Purge() int {
	q.mux.Lock()
	defer q.mux.Unlock()
	count := len(q.entries)
	q.entries = make(map[string]*DeadLetterEntry)
	return count
}

