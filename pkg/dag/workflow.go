package dag

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/akmalkhaniub/go-task-queue/pkg/task"
	"github.com/akmalkhaniub/go-task-queue/pkg/worker"
)

// WorkflowStatus represents overall state of a DAG execution.
type WorkflowStatus string

const (
	WorkflowPending   WorkflowStatus = "PENDING"
	WorkflowRunning   WorkflowStatus = "RUNNING"
	WorkflowCompleted WorkflowStatus = "COMPLETED"
	WorkflowFailed    WorkflowStatus = "FAILED"
)

// Node represents a single step in a DAG workflow.
type Node struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	DependsOn []string        `json:"depends_on"`
	Status    task.Status     `json:"status"`
	Result    string          `json:"result,omitempty"`
	Error     string          `json:"error,omitempty"`
}

// Workflow represents a directed acyclic graph of dependent task nodes.
type Workflow struct {
	ID        string            `json:"id"`
	Name      string            `json:"name"`
	Nodes     map[string]*Node  `json:"nodes"`
	Status    WorkflowStatus    `json:"status"`
	CreatedAt time.Time         `json:"created_at"`
	EndedAt   *time.Time        `json:"ended_at,omitempty"`
	mux       sync.RWMutex
}

// NewWorkflow creates a new workflow definition.
func NewWorkflow(id string, name string) *Workflow {
	return &Workflow{
		ID:        id,
		Name:      name,
		Nodes:     make(map[string]*Node),
		Status:    WorkflowPending,
		CreatedAt: time.Now(),
	}
}

// AddNode adds a step to the workflow.
func (w *Workflow) AddNode(node *Node) {
	w.mux.Lock()
	defer w.mux.Unlock()
	node.Status = task.StatusPending
	w.Nodes[node.ID] = node
}

// Engine coordinates the execution of DAG workflows across worker pools.
type Engine struct {
	pool      *worker.Pool
	workflows map[string]*Workflow
	mux       sync.RWMutex
}

// NewEngine initializes the DAG workflow engine.
func NewEngine(pool *worker.Pool) *Engine {
	return &Engine{
		pool:      pool,
		workflows: make(map[string]*Workflow),
	}
}

// Submit validates and initiates a DAG workflow.
func (e *Engine) Submit(w *Workflow) error {
	if err := e.validateDAG(w); err != nil {
		return fmt.Errorf("invalid workflow DAG: %w", err)
	}

	e.mux.Lock()
	e.workflows[w.ID] = w
	w.Status = WorkflowRunning
	e.mux.Unlock()

	go e.runWorkflow(w)
	return nil
}

func (e *Engine) validateDAG(w *Workflow) error {
	if w == nil || len(w.Nodes) == 0 {
		return errors.New("workflow must contain at least one node")
	}

	inDegree := make(map[string]int, len(w.Nodes))
	adj := make(map[string][]string, len(w.Nodes))

	for id := range w.Nodes {
		inDegree[id] = 0
	}

	// Check for non-existent dependencies, self-loops, and build adjacency list for Kahn's algorithm
	for _, node := range w.Nodes {
		for _, dep := range node.DependsOn {
			if _, exists := w.Nodes[dep]; !exists {
				return fmt.Errorf("node %q depends on non-existent node %q", node.ID, dep)
			}
			if dep == node.ID {
				return fmt.Errorf("node %q cannot depend on itself", node.ID)
			}
			inDegree[node.ID]++
			adj[dep] = append(adj[dep], node.ID)
		}
	}

	queue := make([]string, 0, len(w.Nodes))
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	visited := 0
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		visited++

		for _, neighbor := range adj[curr] {
			inDegree[neighbor]--
			if inDegree[neighbor] == 0 {
				queue = append(queue, neighbor)
			}
		}
	}

	if visited != len(w.Nodes) {
		return fmt.Errorf("cycle detected in workflow DAG: visited %d of %d nodes", visited, len(w.Nodes))
	}
	return nil
}

func (e *Engine) runWorkflow(w *Workflow) {
	slog.Info("Starting execution of Workflow DAG", "workflow_id", w.ID, "name", w.Name)

	completedNodes := make(map[string]bool)
	var wfMux sync.Mutex

	for {
		wfMux.Lock()
		allDone := true
		anyFailed := false
		readyNodes := make([]*Node, 0)

		for _, node := range w.Nodes {
			if node.Status == task.StatusFailed {
				anyFailed = true
			}
			if node.Status != task.StatusCompleted && node.Status != task.StatusFailed {
				allDone = false
			}

			if node.Status == task.StatusPending {
				depsMet := true
				for _, depID := range node.DependsOn {
					if !completedNodes[depID] {
						depsMet = false
						break
					}
				}
				if depsMet {
					readyNodes = append(readyNodes, node)
				}
			}
		}

		if anyFailed {
			w.Status = WorkflowFailed
			now := time.Now()
			w.EndedAt = &now
			wfMux.Unlock()
			slog.Warn("Workflow execution halted due to step failure", "workflow_id", w.ID)
			return
		}

		if allDone {
			w.Status = WorkflowCompleted
			now := time.Now()
			w.EndedAt = &now
			wfMux.Unlock()
			slog.Info("Workflow completed successfully", "workflow_id", w.ID)
			return
		}

		// Dispatch ready nodes
		var wg sync.WaitGroup
		for _, node := range readyNodes {
			node.Status = task.StatusRunning
			n := node
			wg.Add(1)

			go func() {
				defer wg.Done()
				t := task.NewTask(fmt.Sprintf("%s-%s", w.ID, n.ID), n.Type, n.Payload, task.PriorityHigh, 1)
				e.pool.Submit(t)

				// Poll until task finishes
				for {
					time.Sleep(50 * time.Millisecond)
					tk, ok := e.pool.GetStore().Get(t.ID)
					if !ok {
						continue
					}
					if tk.Status == task.StatusCompleted {
						wfMux.Lock()
						n.Status = task.StatusCompleted
						n.Result = tk.Result
						completedNodes[n.ID] = true
						wfMux.Unlock()
						return
					}
					if tk.Status == task.StatusFailed {
						wfMux.Lock()
						n.Status = task.StatusFailed
						n.Error = tk.ErrorMessage
						wfMux.Unlock()
						return
					}
				}
			}()
		}
		wfMux.Unlock()

		if len(readyNodes) > 0 {
			wg.Wait()
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// GetWorkflow fetches workflow status.
func (e *Engine) GetWorkflow(id string) (*Workflow, error) {
	e.mux.RLock()
	defer e.mux.RUnlock()

	wf, ok := e.workflows[id]
	if !ok {
		return nil, errors.New("workflow not found")
	}
	return wf, nil
}

// ListWorkflows returns all submitted workflows.
func (e *Engine) ListWorkflows() []*Workflow {
	e.mux.RLock()
	defer e.mux.RUnlock()

	list := make([]*Workflow, 0, len(e.workflows))
	for _, wf := range e.workflows {
		list = append(list, wf)
	}
	return list
}
