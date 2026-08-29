package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/akmalkhaniub/go-task-queue/pkg/task"
	"github.com/akmalkhaniub/go-task-queue/pkg/worker"
)

type Server struct {
	pool *worker.Pool
	mux  *http.ServeMux
}

func NewServer(pool *worker.Pool) *Server {
	s := &Server{
		pool: pool,
		mux:  http.NewServeMux(),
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
}

func (s *Server) handleSubmitTask(w http.ResponseWriter, r *http.Request) {
	var req SubmitTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid JSON request body"}`, http.StatusBadRequest)
		return
	}

	if req.Type == "" {
		http.Error(w, `{"error":"'type' field is required"}`, http.StatusBadRequest)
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

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"message": "Task queued successfully",
		"task_id": t.ID,
		"status":  t.Status,
	})
}

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	tasks := s.pool.GetStore().List()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(tasks)
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/tasks/")
	if path == "" {
		http.Error(w, `{"error":"task ID required"}`, http.StatusBadRequest)
		return
	}

	t, exists := s.pool.GetStore().Get(path)
	if !exists {
		http.Error(w, `{"error":"task not found"}`, http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(t)
}

func (s *Server) handleGetStats(w http.ResponseWriter, r *http.Request) {
	stats := s.pool.GetStats()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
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

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"message":   "10 simulation tasks submitted with varying priorities",
		"task_ids":  createdIDs,
	})
}

func (s *Server) Handler() http.Handler {
	return s.mux
}
