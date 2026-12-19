package scheduler

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/medivhc/agent-fleet/internal/domain"
)

type recordingDispatcher struct {
	name       string
	dispatches []domain.NodeID
	reconciles []domain.NodeID
	cancels    []domain.NodeID
}

func (d *recordingDispatcher) Dispatch(_ context.Context, _ domain.Task, n domain.Node, a domain.Attempt) (domain.Attempt, error) {
	d.dispatches = append(d.dispatches, n.ID)
	a.State = domain.AttemptRunning
	return a, nil
}

func (d *recordingDispatcher) Reconcile(_ context.Context, _ domain.Task, a domain.Attempt) (domain.Attempt, error) {
	d.reconciles = append(d.reconciles, a.NodeID)
	return a, nil
}

func (d *recordingDispatcher) Cancel(_ context.Context, a domain.Attempt) error {
	d.cancels = append(d.cancels, a.NodeID)
	return nil
}

func TestNodeDispatcherRoutesByNode(t *testing.T) {
	ctx := context.Background()
	def := &recordingDispatcher{name: "http"}
	platoonDisp := &recordingDispatcher{name: "platoon"}
	nd := NewNodeDispatcher(def, map[domain.NodeID]Dispatcher{
		"platoon": platoonDisp,
		"":        platoonDisp, // ignored
		"broken":  nil,         // ignored
	})
	if got := nd.NodeIDs(); !reflect.DeepEqual(got, []domain.NodeID{"platoon"}) {
		t.Fatalf("NodeIDs = %v, want [platoon]", got)
	}

	task := domain.Task{ID: "tsk_1"}
	if _, err := nd.Dispatch(ctx, task, domain.Node{ID: "platoon"}, domain.Attempt{NodeID: "platoon"}); err != nil {
		t.Fatal(err)
	}
	if _, err := nd.Dispatch(ctx, task, domain.Node{ID: "node-a"}, domain.Attempt{NodeID: "node-a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := nd.Reconcile(ctx, task, domain.Attempt{NodeID: "platoon"}); err != nil {
		t.Fatal(err)
	}
	if _, err := nd.Reconcile(ctx, task, domain.Attempt{NodeID: "node-a"}); err != nil {
		t.Fatal(err)
	}
	if err := nd.Cancel(ctx, domain.Attempt{NodeID: "platoon"}); err != nil {
		t.Fatal(err)
	}
	if err := nd.Cancel(ctx, domain.Attempt{NodeID: "node-a"}); err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(def.dispatches, []domain.NodeID{"node-a"}) ||
		!reflect.DeepEqual(def.reconciles, []domain.NodeID{"node-a"}) ||
		!reflect.DeepEqual(def.cancels, []domain.NodeID{"node-a"}) {
		t.Fatalf("default calls dispatch=%v reconcile=%v cancel=%v", def.dispatches, def.reconciles, def.cancels)
	}
	if !reflect.DeepEqual(platoonDisp.dispatches, []domain.NodeID{"platoon"}) ||
		!reflect.DeepEqual(platoonDisp.reconciles, []domain.NodeID{"platoon"}) ||
		!reflect.DeepEqual(platoonDisp.cancels, []domain.NodeID{"platoon"}) {
		t.Fatalf("platoon calls dispatch=%v reconcile=%v cancel=%v",
			platoonDisp.dispatches, platoonDisp.reconciles, platoonDisp.cancels)
	}
}

func TestNodeDispatcherMissingDispatcherErrors(t *testing.T) {
	ctx := context.Background()
	nd := NewNodeDispatcher(nil, nil)
	if _, err := nd.Dispatch(ctx, domain.Task{}, domain.Node{ID: "node-a"}, domain.Attempt{NodeID: "node-a"}); err == nil {
		t.Fatal("expected error for nil default dispatcher")
	}
	if _, err := nd.Reconcile(ctx, domain.Task{}, domain.Attempt{NodeID: "platoon"}); err == nil {
		t.Fatal("expected error for missing reconcile dispatcher")
	}
	if err := nd.Cancel(ctx, domain.Attempt{NodeID: "platoon"}); err == nil {
		t.Fatal("expected error for missing cancel dispatcher")
	}
	var nilND *NodeDispatcher
	if _, err := nilND.Dispatch(ctx, domain.Task{}, domain.Node{ID: "x"}, domain.Attempt{}); err == nil {
		t.Fatal("expected nil receiver to return an error")
	}
	if got := nilND.NodeIDs(); got != nil {
		t.Fatalf("nil NodeIDs = %v", got)
	}
}

func TestNodeDispatcherNilOverrideFallsBackToDefault(t *testing.T) {
	ctx := context.Background()
	def := &recordingDispatcher{name: "http"}
	nd := NewNodeDispatcher(def, nil)
	// Empty map is still usable and never panics.
	if _, err := nd.Dispatch(ctx, domain.Task{}, domain.Node{ID: "node-a"}, domain.Attempt{NodeID: "node-a"}); err != nil {
		t.Fatal(err)
	}
	if len(def.dispatches) != 1 {
		t.Fatalf("default dispatches = %v", def.dispatches)
	}
	// Ensure errors stay descriptive.
	bad := NewNodeDispatcher(nil, nil)
	_, err := bad.Dispatch(ctx, domain.Task{}, domain.Node{ID: "missing"}, domain.Attempt{})
	if err == nil || fmt.Sprint(err) == "" {
		t.Fatalf("expected descriptive error, got %v", err)
	}
}
