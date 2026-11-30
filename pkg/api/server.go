package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/akmalkhaniub/go-task-queue/pkg/cron"
	"github.com/akmalkhaniub/go-task-queue/pkg/dag"
	"github.com/akmalkhaniub/go-task-queue/pkg/dlq"
	"github.com/akmalkhaniub/go-task-queue/pkg/task"
	"github.com/akmalkhaniub/go-task-queue/pkg/worker"
)

type Server struct {
	pool      *worker.Pool
	dagEngine *dag.Engine
	scheduler *cron.Scheduler
	dlq       *dlq.Queue
	mux       *http.ServeMux
}

func NewServer(pool *worker.Pool, dagEngine *dag.Engine, scheduler *cron.Scheduler, deadQueue *dlq.Queue) *Server {
	s := &Server{
		pool:      pool,
		dagEngine: dagEngine,
		scheduler: scheduler,
		dlq:       deadQueue,
		mux:       http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

func generateID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type SubmitTaskRequest struct {
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	Priority   int             `json:"priority"`
	MaxRetries int             `json:"max_retries"`
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("POST /tasks", s.handleSubmitTask)
	s.mux.HandleFunc("GET /tasks", s.handleListTasks)
	s.mux.HandleFunc("GET /tasks/", s.handleGetTask)
	s.mux.HandleFunc("GET /stats", s.handleGetStats)
	s.mux.HandleFunc("POST /tasks/simulate", s.handleSimulateBatch)

	// DAG Workflow Routes
	s.mux.HandleFunc("POST /workflows", s.handleSubmitWorkflow)
	s.mux.HandleFunc("GET /workflows", s.handleListWorkflows)
	s.mux.HandleFunc("GET /workflows/", s.handleGetWorkflow)

	// Cron & DLQ Routes
	s.mux.HandleFunc("GET /cron/jobs", s.handleListCronJobs)
	s.mux.HandleFunc("GET /dlq", s.handleListDLQ)
	s.mux.HandleFunc("POST /dlq/replay/", s.handleReplayDLQ)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (s *Server) handleSubmitTask(w http.ResponseWriter, r *http.Request) {
	var req SubmitTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON request body")
		return
	}

	if req.Type == "" {
		writeJSONError(w, http.StatusBadRequest, "'type' field is required")
		return
	}

	if req.Priority <= 0 {
		req.Priority = int(task.PriorityStandard)
	}
	if req.MaxRetries <= 0 {
		req.MaxRetries = 3
	}

	taskID := generateID()
	t := task.NewTask(taskID, req.Type, req.Payload, task.Priority(req.Priority), req.MaxRetries)
	s.pool.Submit(t)

	writeJSON(w, http.StatusAccepted, map[string]any{
		"message": "Task queued successfully",
		"task_id": t.ID,
		"status":  t.Status,
	})
}

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	tasks := s.pool.GetStore().List()
	writeJSON(w, http.StatusOK, tasks)
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/tasks/")
	if path == "" {
		writeJSONError(w, http.StatusBadRequest, "task ID required")
		return
	}

	t, exists := s.pool.GetStore().Get(path)
	if !exists {
		writeJSONError(w, http.StatusNotFound, "task not found")
		return
	}

	writeJSON(w, http.StatusOK, t)
}

func (s *Server) handleGetStats(w http.ResponseWriter, r *http.Request) {
	stats := s.pool.GetStats()
	writeJSON(w, http.StatusOK, stats)
}

func (s *Server) handleSimulateBatch(w http.ResponseWriter, r *http.Request) {
	taskTypes := []string{"send-email", "process-image", "compute-report"}
	priorities := []task.Priority{task.PriorityLow, task.PriorityStandard, task.PriorityHigh, task.PriorityCritical}

	createdIDs := make([]string, 0, 10)
	for i := 1; i <= 10; i++ {
		tType := taskTypes[i%len(taskTypes)]
		prio := priorities[i%len(priorities)]
		payload := []byte(fmt.Sprintf(`{"job_number": %d, "timestamp": "%s"}`, i, "batch_demo"))

		t := task.NewTask(generateID(), tType, payload, prio, 2)
		s.pool.Submit(t)
		createdIDs = append(createdIDs, t.ID)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"message":  "10 simulation tasks submitted with varying priorities",
		"task_ids": createdIDs,
	})
}

// DAG Workflow Handlers
func (s *Server) handleSubmitWorkflow(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name  string      `json:"name"`
		Nodes []*dag.Node `json:"nodes"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON workflow request")
		return
	}

	wfID := generateID()
	wf := dag.NewWorkflow(wfID, req.Name)
	for _, n := range req.Nodes {
		wf.AddNode(n)
	}

	if err := s.dagEngine.Submit(wf); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]any{
		"message":     "DAG Workflow submitted and executing",
		"workflow_id": wf.ID,
		"nodes_count": len(wf.Nodes),
	})
}

func (s *Server) handleListWorkflows(w http.ResponseWriter, r *http.Request) {
	wfs := s.dagEngine.ListWorkflows()
	writeJSON(w, http.StatusOK, wfs)
}

func (s *Server) handleGetWorkflow(w http.ResponseWriter, r *http.Request) {
	wfID := strings.TrimPrefix(r.URL.Path, "/workflows/")
	if wfID == "" {
		writeJSONError(w, http.StatusBadRequest, "workflow ID required")
		return
	}
	wf, err := s.dagEngine.GetWorkflow(wfID)
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "workflow not found")
		return
	}
	writeJSON(w, http.StatusOK, wf)
}

func (s *Server) handleListCronJobs(w http.ResponseWriter, r *http.Request) {
	jobs := s.scheduler.ListJobs()
	writeJSON(w, http.StatusOK, jobs)
}

func (s *Server) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	entries := s.dlq.List()
	writeJSON(w, http.StatusOK, entries)
}

func (s *Server) handleReplayDLQ(w http.ResponseWriter, r *http.Request) {
	taskID := strings.TrimPrefix(r.URL.Path, "/dlq/replay/")
	if taskID == "" {
		writeJSONError(w, http.StatusBadRequest, "task ID required")
		return
	}
	replayedTask, err := s.dlq.Replay(taskID)
	if err != nil {
		writeJSONError(w, http.StatusNotFound, err.Error())
		return
	}

	s.pool.Submit(replayedTask)

	writeJSON(w, http.StatusOK, map[string]any{
		"message": "Task replayed from DLQ successfully",
		"task_id": replayedTask.ID,
	})
}

func (s *Server) Handler() http.Handler {
	return s.mux
}
