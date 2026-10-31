package dag

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestValidateDAG_ValidWorkflows(t *testing.T) {
	engine := NewEngine(nil)

	t.Run("linear workflow A -> B -> C", func(t *testing.T) {
		wf := NewWorkflow("wf-linear", "Linear DAG")
		wf.AddNode(&Node{ID: "A", Type: "extract", Payload: json.RawMessage(`{}`)})
		wf.AddNode(&Node{ID: "B", Type: "transform", DependsOn: []string{"A"}, Payload: json.RawMessage(`{}`)})
		wf.AddNode(&Node{ID: "C", Type: "load", DependsOn: []string{"B"}, Payload: json.RawMessage(`{}`)})

		if err := engine.validateDAG(wf); err != nil {
			t.Fatalf("expected valid linear workflow, got error: %v", err)
		}
	})

	t.Run("diamond workflow A -> (B, C) -> D", func(t *testing.T) {
		wf := NewWorkflow("wf-diamond", "Diamond DAG")
		wf.AddNode(&Node{ID: "A", Type: "root"})
		wf.AddNode(&Node{ID: "B", Type: "branch1", DependsOn: []string{"A"}})
		wf.AddNode(&Node{ID: "C", Type: "branch2", DependsOn: []string{"A"}})
		wf.AddNode(&Node{ID: "D", Type: "join", DependsOn: []string{"B", "C"}})

		if err := engine.validateDAG(wf); err != nil {
			t.Fatalf("expected valid diamond workflow, got error: %v", err)
		}
	})

	t.Run("disjoint parallel roots", func(t *testing.T) {
		wf := NewWorkflow("wf-disjoint", "Disjoint DAG")
		wf.AddNode(&Node{ID: "A", Type: "job1"})
		wf.AddNode(&Node{ID: "B", Type: "job2"})

		if err := engine.validateDAG(wf); err != nil {
			t.Fatalf("expected valid disjoint workflow, got error: %v", err)
		}
	})
}

func TestValidateDAG_InvalidWorkflows(t *testing.T) {
	engine := NewEngine(nil)

	t.Run("empty workflow rejected", func(t *testing.T) {
		wf := NewWorkflow("wf-empty", "Empty")
		err := engine.validateDAG(wf)
		if err == nil {
			t.Fatal("expected error for empty workflow, got nil")
		}
	})

	t.Run("missing dependency rejected", func(t *testing.T) {
		wf := NewWorkflow("wf-missing", "Missing Dep")
		wf.AddNode(&Node{ID: "A", Type: "step", DependsOn: []string{"NON_EXISTENT"}})
		err := engine.validateDAG(wf)
		if err == nil || !strings.Contains(err.Error(), "non-existent node") {
			t.Fatalf("expected non-existent dependency error, got: %v", err)
		}
	})

	t.Run("self-loop rejected", func(t *testing.T) {
		wf := NewWorkflow("wf-self", "Self Loop")
		wf.AddNode(&Node{ID: "A", Type: "step", DependsOn: []string{"A"}})
		err := engine.validateDAG(wf)
		if err == nil || !strings.Contains(err.Error(), "cannot depend on itself") {
			t.Fatalf("expected self-loop error, got: %v", err)
		}
	})

	t.Run("2-node cycle A <-> B rejected", func(t *testing.T) {
		wf := NewWorkflow("wf-cycle-2", "Two Node Cycle")
		wf.AddNode(&Node{ID: "A", Type: "step", DependsOn: []string{"B"}})
		wf.AddNode(&Node{ID: "B", Type: "step", DependsOn: []string{"A"}})
		err := engine.validateDAG(wf)
		if err == nil || !strings.Contains(err.Error(), "cycle detected") {
			t.Fatalf("expected cycle detected error, got: %v", err)
		}
	})

	t.Run("3-node cycle with valid root Root -> A -> B -> C -> A rejected", func(t *testing.T) {
		wf := NewWorkflow("wf-cycle-3", "Three Node Cycle")
		wf.AddNode(&Node{ID: "Root", Type: "init"})
		wf.AddNode(&Node{ID: "A", Type: "step1", DependsOn: []string{"Root", "C"}})
		wf.AddNode(&Node{ID: "B", Type: "step2", DependsOn: []string{"A"}})
		wf.AddNode(&Node{ID: "C", Type: "step3", DependsOn: []string{"B"}})
		err := engine.validateDAG(wf)
		if err == nil || !strings.Contains(err.Error(), "cycle detected") {
			t.Fatalf("expected cycle detected error on 3-node cycle, got: %v", err)
		}
	})
}
