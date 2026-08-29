package task

import (
	"encoding/json"
	"math"
	"sync"
	"time"
)

// Status defines the current lifecycle state of a task.
type Status string

const (
	StatusPending   Status = "PENDING"
	StatusRunning   Status = "RUNNING"
	StatusCompleted Status = "COMPLETED"
	StatusFailed    Status = "FAILED"
	StatusRetrying  Status = "RETRYING"
	StatusCancelled Status = "CANCELLED"
)

// Priority defines the execution urgency (higher numbers executed first).
type Priority int

const (
	PriorityLow      Priority = 1
	PriorityStandard Priority = 5
	PriorityHigh     Priority = 10
	PriorityCritical Priority = 20
)

// Task represents a unit of work submitted to the task queue.
type Task struct {
	ID           string          `json:"id"`
	Type         string          `json:"type"`
	Payload      json.RawMessage `json:"payload"`
	Priority     Priority        `json:"priority"`
	Status       Status          `json:"status"`
	CreatedAt    time.Time       `json:"created_at"`
	StartedAt    *time.Time      `json:"started_at,omitempty"`
	CompletedAt  *time.Time      `json:"completed_at,omitempty"`
	MaxRetries   int             `json:"max_retries"`
	RetryCount   int             `json:"retry_count"`
	NextRunTime  time.Time       `json:"next_run_time"`
	Result       string          `json:"result,omitempty"`
	ErrorMessage string          `json:"error_message,omitempty"`
	Index        int             `json:"-"` // Internal index required by container/heap
	mux          sync.RWMutex
}

// NewTask creates a new task instance with sane defaults.
func NewTask(id string, taskType string, payload []byte, priority Priority, maxRetries int) *Task {
	now := time.Now()
	return &Task{
		ID:          id,
		Type:        taskType,
		Payload:     payload,
		Priority:    priority,
		Status:      StatusPending,
		CreatedAt:   now,
		NextRunTime: now,
		MaxRetries:  maxRetries,
		RetryCount:  0,
	}
}

// CalculateNextRetryBackoff computes exponential backoff delay (2^retry * baseDelay).
func (t *Task) CalculateNextRetryBackoff(baseDelay time.Duration, maxDelay time.Duration) time.Duration {
	backoff := float64(baseDelay) * math.Pow(2, float64(t.RetryCount))
	delay := time.Duration(backoff)
	if delay > maxDelay {
		delay = maxDelay
	}
	return delay
}

// SetStatus thread-safely updates the task status.
func (t *Task) SetStatus(s Status) {
	t.mux.Lock()
	defer t.mux.Unlock()
	t.Status = s
}

// GetStatus thread-safely reads the task status.
func (t *Task) GetStatus() Status {
	t.mux.RLock()
	defer t.mux.RUnlock()
	return t.Status
}

// MarkCompleted sets the task as successfully finished.
func (t *Task) MarkCompleted(result string) {
	t.mux.Lock()
	defer t.mux.Unlock()
	now := time.Now()
	t.Status = StatusCompleted
	t.CompletedAt = &now
	t.Result = result
}

// MarkFailed sets the task as failed or schedules retry.
func (t *Task) MarkFailed(errMsg string) bool {
	t.mux.Lock()
	defer t.mux.Unlock()
	t.ErrorMessage = errMsg
	t.RetryCount++

	if t.RetryCount <= t.MaxRetries {
		t.Status = StatusRetrying
		delay := t.CalculateNextRetryBackoff(500*time.Millisecond, 30*time.Second)
		t.NextRunTime = time.Now().Add(delay)
		return true // Will retry
	}

	now := time.Now()
	t.Status = StatusFailed
	t.CompletedAt = &now
	return false // Exceeded max retries
}
