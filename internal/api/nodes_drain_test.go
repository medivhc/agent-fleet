package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// fakeScheduler records Cancel calls so the drain cancel_running path can be
// asserted without a real dispatch loop.
type fakeScheduler struct {
	cancelled []domain.TaskID
	cancelN   int
	err       error
}

func (f *fakeScheduler) Start(context.Context) error { return nil }
func (f *fakeScheduler) Stop(context.Context) error  { return nil }
func (f *fakeScheduler) Enqueue(context.Context, domain.TaskID) error {
	return nil
}
func (f *fakeScheduler) Cancel(_ context.Context, id domain.TaskID) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	f.cancelled = append(f.cancelled, id)
	return f.cancelN, nil
}
func (f *fakeScheduler) Retry(context.Context, domain.TaskID) error { return nil }

// seedActiveAttempt inserts a node plus one active attempt on it so
// ListNodeActiveTaskIDs has something to find.
func seedActiveAttempt(t *testing.T, srv *Server, taskID, attemptID string, node domain.NodeID) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	if err := srv.deps.Store.UpsertNode(ctx, domain.Node{
		ID: node, Endpoint: "http://" + string(node) + ".internal:7419",
		Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
		LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"drain me"}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create task status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	if taskID != "" && created.ID != taskID {
		t.Fatalf("created id = %s, want %s", created.ID, taskID)
	}
	walkTaskStates(t, srv.deps.Store, created.ID, []domain.TaskState{
		domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning,
	})
	if err := srv.deps.Store.CreateAttempt(ctx, domain.Attempt{
		ID: domain.AttemptID(attemptID), TaskID: domain.TaskID(created.ID),
		Number: 1, NodeID: node, State: domain.AttemptRunning,
		IdempotencyKey: created.ID + ":1", CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
}

func TestDrainNodeWithoutBodyLeavesRunningTasks(t *testing.T) {
	srv, _ := newTaskServer(t)
	reg := newFakeRegistry(domain.Node{ID: "node-a", Status: domain.NodeHealthy})
	srv.deps.Registry = reg
	sched := &fakeScheduler{}
	srv.deps.Scheduler = sched

	seedActiveAttempt(t, srv, "", "att_keep", "node-a")

	rec := doJSON(t, srv, http.MethodPost, "/v1/nodes/node-a/drain", "", nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("drain status = %d body = %s", rec.Code, rec.Body.String())
	}
	body := decode[map[string]any](t, rec)
	if body["status"] != string(domain.NodeDraining) {
		t.Fatalf("drain body = %+v", body)
	}
	if _, ok := body["cancel_running"]; ok {
		t.Fatalf("cancel_running should be absent when not requested: %+v", body)
	}
	if len(sched.cancelled) != 0 {
		t.Fatalf("cancelled = %v, want none", sched.cancelled)
	}
	if got := reg.nodes["node-a"].Status; got != domain.NodeDraining {
		t.Fatalf("registry status = %s", got)
	}
}

func TestDrainNodeCancelRunningCancelsActiveTasks(t *testing.T) {
	srv, db := newTaskServer(t)
	reg := newFakeRegistry(domain.Node{ID: "node-a", Status: domain.NodeHealthy})
	srv.deps.Registry = reg
	sched := &fakeScheduler{cancelN: 1}
	srv.deps.Scheduler = sched

	seedActiveAttempt(t, srv, "", "att_cancel", "node-a")

	rec := doJSON(t, srv, http.MethodPost, "/v1/nodes/node-a/drain", `{"cancel_running":true}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("drain status = %d body = %s", rec.Code, rec.Body.String())
	}
	body := decode[map[string]any](t, rec)
	if body["cancel_running"] != true {
		t.Fatalf("cancel_running = %v", body["cancel_running"])
	}
	if body["cancelled_tasks"] != float64(1) {
		t.Fatalf("cancelled_tasks = %v", body["cancelled_tasks"])
	}
	if len(sched.cancelled) != 1 {
		t.Fatalf("scheduler cancels = %v, want 1 task", sched.cancelled)
	}
	tasks, err := db.ListNodeActiveTaskIDs(context.Background(), "node-a")
	if err != nil {
		t.Fatalf("ListNodeActiveTaskIDs: %v", err)
	}
	if len(tasks) != 1 || tasks[0] != sched.cancelled[0] {
		t.Fatalf("active tasks = %v, cancelled = %v", tasks, sched.cancelled)
	}
}

func TestDrainNodeRejectsUnknownBodyFields(t *testing.T) {
	srv := New(Deps{Registry: newFakeRegistry(domain.Node{ID: "node-a", Status: domain.NodeHealthy})})
	rec := doJSON(t, srv, http.MethodPost, "/v1/nodes/node-a/drain", `{"cancel_runningg":true}`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	if code := decode[errorBody](t, rec).Error.Code; code != "invalid_request" {
		t.Fatalf("code = %q", code)
	}
}

func TestDrainNodeCancelRunningRequiresScheduler(t *testing.T) {
	srv := New(Deps{Registry: newFakeRegistry(domain.Node{ID: "node-a", Status: domain.NodeHealthy})})
	rec := doJSON(t, srv, http.MethodPost, "/v1/nodes/node-a/drain", `{"cancel_running":true}`, nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	if code := decode[errorBody](t, rec).Error.Code; code != "cancel_running_failed" {
		t.Fatalf("code = %q", code)
	}
}
