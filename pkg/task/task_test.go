package task

import (
	"testing"
	"time"
)

func TestTask_NewTask(t *testing.T) {
	payload := []byte(`{"message":"hello world"}`)
	tk := NewTask("task-123", "greeting", payload, PriorityHigh, 3)

	if tk.ID != "task-123" {
		t.Errorf("expected ID 'task-123', got %q", tk.ID)
	}
	if tk.Type != "greeting" {
		t.Errorf("expected Type 'greeting', got %q", tk.Type)
	}
	if tk.Priority != PriorityHigh {
		t.Errorf("expected PriorityHigh, got %v", tk.Priority)
	}
	if tk.GetStatus() != StatusPending {
		t.Errorf("expected status %v, got %v", StatusPending, tk.GetStatus())
	}
	if tk.MaxRetries != 3 {
		t.Errorf("expected MaxRetries 3, got %d", tk.MaxRetries)
	}
	if tk.RetryCount != 0 {
		t.Errorf("expected RetryCount 0, got %d", tk.RetryCount)
	}
}

func TestTask_Lifecycle(t *testing.T) {
	tk := NewTask("lifecycle-1", "job", []byte{}, PriorityStandard, 2)

	tk.SetStatus(StatusRunning)
	if tk.GetStatus() != StatusRunning {
		t.Errorf("expected status %v, got %v", StatusRunning, tk.GetStatus())
	}

	tk.MarkCompleted("success_output")
	if tk.GetStatus() != StatusCompleted {
		t.Errorf("expected status %v, got %v", StatusCompleted, tk.GetStatus())
	}
	if tk.Result != "success_output" {
		t.Errorf("expected result 'success_output', got %q", tk.Result)
	}
	if tk.CompletedAt == nil {
		t.Error("expected CompletedAt to be set")
	}
}

func TestTask_RetryBackoffAndFailure(t *testing.T) {
	tk := NewTask("retry-1", "network.call", []byte{}, PriorityLow, 2)

	// First failure -> should retry
	willRetry := tk.MarkFailed("connection refused")
	if !willRetry {
		t.Error("expected first failure to trigger retry")
	}
	if tk.RetryCount != 1 {
		t.Errorf("expected RetryCount 1, got %d", tk.RetryCount)
	}
	if tk.GetStatus() != StatusRetrying {
		t.Errorf("expected status %v, got %v", StatusRetrying, tk.GetStatus())
	}

	// Second failure -> should retry
	willRetry = tk.MarkFailed("connection reset by peer")
	if !willRetry {
		t.Error("expected second failure to trigger retry")
	}
	if tk.RetryCount != 2 {
		t.Errorf("expected RetryCount 2, got %d", tk.RetryCount)
	}

	// Third failure -> exceeds MaxRetries (2) -> permanent failure
	willRetry = tk.MarkFailed("host unreachable")
	if willRetry {
		t.Error("expected third failure to exceed retries and permanently fail")
	}
	if tk.GetStatus() != StatusFailed {
		t.Errorf("expected status %v, got %v", StatusFailed, tk.GetStatus())
	}
	if tk.CompletedAt == nil {
		t.Error("expected CompletedAt to be set upon final failure")
	}
}

func TestTask_CalculateBackoffBounds(t *testing.T) {
	tk := NewTask("backoff-test", "test", []byte{}, PriorityStandard, 10)
	base := 100 * time.Millisecond
	max := 1 * time.Second

	// retry 0: 100ms * 2^0 = 100ms
	d0 := tk.CalculateNextRetryBackoff(base, max)
	if d0 != 100*time.Millisecond {
		t.Errorf("expected 100ms, got %v", d0)
	}

	// retry 3: 100ms * 2^3 = 800ms
	tk.RetryCount = 3
	d3 := tk.CalculateNextRetryBackoff(base, max)
	if d3 != 800*time.Millisecond {
		t.Errorf("expected 800ms, got %v", d3)
	}

	// retry 5: 100ms * 2^5 = 3200ms -> capped at max 1s
	tk.RetryCount = 5
	d5 := tk.CalculateNextRetryBackoff(base, max)
	if d5 != 1*time.Second {
		t.Errorf("expected capped delay 1s, got %v", d5)
	}
}
