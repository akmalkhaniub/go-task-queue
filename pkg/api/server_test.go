package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/akmalkhaniub/go-task-queue/pkg/api"
	"github.com/akmalkhaniub/go-task-queue/pkg/cron"
	"github.com/akmalkhaniub/go-task-queue/pkg/dag"
	"github.com/akmalkhaniub/go-task-queue/pkg/dlq"
	"github.com/akmalkhaniub/go-task-queue/pkg/task"
	"github.com/akmalkhaniub/go-task-queue/pkg/worker"
)

func newTestServer(t *testing.T) (*api.Server, *worker.Pool, *dlq.Queue) {
	t.Helper()
	pool := worker.NewPool(2, 100)
	deadQueue := dlq.NewQueue()
	pool.SetDLQ(deadQueue)
	pool.RegisterHandler("echo", func(ctx context.Context, payload []byte) (string, error) {
		return "ok", nil
	})
	pool.Start()
	t.Cleanup(pool.Stop)

	dagEngine := dag.NewEngine(pool)
	sched := cron.NewScheduler(pool)
	return api.NewServer(pool, dagEngine, sched, deadQueue), pool, deadQueue
}

func TestServer_SubmitAndGetTask(t *testing.T) {
	srv, _, _ := newTestServer(t)

	body := bytes.NewBufferString(`{"type":"echo","payload":{"k":"v"},"priority":10,"max_retries":2}`)
	req := httptest.NewRequest(http.MethodPost, "/tasks", body)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}
	taskID, _ := resp["task_id"].(string)
	if taskID == "" {
		t.Fatalf("expected non-empty task_id")
	}

	getReq := httptest.NewRequest(http.MethodGet, "/tasks/"+taskID, nil)
	getRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on GET /tasks/%s, got %d", taskID, getRec.Code)
	}
}

func TestServer_ErrorResponsesAreValidJSON(t *testing.T) {
	srv, _, _ := newTestServer(t)

	cases := []struct {
		method string
		path   string
		body   string
		status int
	}{
		{http.MethodPost, "/tasks", "{bad json", http.StatusBadRequest},
		{http.MethodPost, "/tasks", `{"type":""}`, http.StatusBadRequest},
		{http.MethodGet, "/tasks/", "", http.StatusBadRequest},
		{http.MethodGet, "/tasks/does-not-exist", "", http.StatusNotFound},
		{http.MethodGet, "/workflows/", "", http.StatusBadRequest},
		{http.MethodGet, "/workflows/missing", "", http.StatusNotFound},
		{http.MethodPost, "/workflows", `{"name":"bad","nodes":[{"id":"a","type":"echo","depends_on":["a"]}]}`, http.StatusBadRequest},
		{http.MethodPost, "/dlq/replay/", "", http.StatusBadRequest},
		{http.MethodPost, "/dlq/replay/missing", "", http.StatusNotFound},
	}

	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(tc.body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != tc.status {
			t.Errorf("%s %s: expected status %d, got %d (%s)", tc.method, tc.path, tc.status, rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("%s %s: expected Content-Type application/json, got %q", tc.method, tc.path, ct)
		}
		var errPayload map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &errPayload); err != nil || errPayload["error"] == "" {
			t.Errorf("%s %s: expected valid JSON error object, got %q (err=%v)", tc.method, tc.path, rec.Body.String(), err)
		}
	}
}

func TestServer_DLQListAndReplay(t *testing.T) {
	srv, _, deadQueue := newTestServer(t)

	tk := task.NewTask("dlq-1", "echo", nil, task.PriorityStandard, 1)
	deadQueue.Push(tk, "simulated failure")

	listReq := httptest.NewRequest(http.MethodGet, "/dlq", nil)
	listRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on GET /dlq, got %d", listRec.Code)
	}

	replayReq := httptest.NewRequest(http.MethodPost, "/dlq/replay/dlq-1", nil)
	replayRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(replayRec, replayReq)
	if replayRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on POST /dlq/replay/dlq-1, got %d: %s", replayRec.Code, replayRec.Body.String())
	}
}
