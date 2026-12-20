package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// cancelFakeDispatcher records Cancel calls and lets tests block, fail or
// observe the per-attempt cancellation context without a real runtime.
type cancelFakeDispatcher struct {
	mu       sync.Mutex
	calls    []domain.Attempt
	onCancel func(ctx context.Context, a domain.Attempt) error
}

func (d *cancelFakeDispatcher) Dispatch(context.Context, domain.Task, domain.Node, domain.Attempt) (domain.Attempt, error) {
	return domain.Attempt{}, errors.New("cancelFakeDispatcher.Dispatch is not used")
}

func (d *cancelFakeDispatcher) Reconcile(_ context.Context, _ domain.Task, a domain.Attempt) (domain.Attempt, error) {
	return a, nil
}

func (d *cancelFakeDispatcher) Cancel(ctx context.Context, a domain.Attempt) error {
	d.mu.Lock()
	d.calls = append(d.calls, a)
	fn := d.onCancel
	d.mu.Unlock()
	if fn != nil {
		return fn(ctx, a)
	}
	return nil
}

func (d *cancelFakeDispatcher) cancelCalls() []domain.Attempt {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]domain.Attempt(nil), d.calls...)
}

// seedCancelableTask inserts one healthy-or-not node and a scheduled task with
// a dispatching attempt whose runtime session is known.
func seedCancelableTask(t *testing.T, db *store.DB, nodeStatus domain.NodeStatus) (domain.TaskID, domain.Attempt) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	const nodeID = domain.NodeID("node-a")
	if err := db.UpsertNode(ctx, domain.Node{
		ID: nodeID, Endpoint: "http://node-a.internal:7419", Status: nodeStatus,
		MaxConcurrent: 4, Weight: 1, LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	const taskID = domain.TaskID("tsk_cancel")
	if _, created, err := db.CreateTask(ctx, domain.Task{
		ID: taskID, Issuer: "ci", Source: "api", Goal: "cancel me",
		MaxAttempts: 3, MaxInfraFailures: 5, Timeout: time.Minute,
		ResultFormat: "text", Aggregation: "none", CreatedAt: now, UpdatedAt: now,
	}, domain.IdempotencyRecord{}); err != nil || !created {
		t.Fatalf("CreateTask created=%v err=%v", created, err)
	}
	attempt := domain.Attempt{
		ID: "att_cancel", TaskID: taskID, Number: 1, NodeID: nodeID,
		State: domain.AttemptDispatching, IdempotencyKey: string(taskID) + ":1",
		RuntimeSessionID: "ses_cancel", RuntimeTurnID: "turn_cancel",
		DispatchAt: &now, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := db.ClaimTask(ctx, taskID, nodeID, attempt, "test", 30*time.Second, nil, now); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	return taskID, attempt
}

func taskEventTypes(t *testing.T, db *store.DB, id domain.TaskID) ([]domain.TaskEvent, []string) {
	t.Helper()
	events, _, err := db.ListTaskEvents(context.Background(), id, 0, 200)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	types := make([]string, 0, len(events))
	for _, ev := range events {
		types = append(types, ev.Type)
	}
	return events, types
}

func TestCancelReturnsBeforeBackgroundRuntimeCancel(t *testing.T) {
	db := testutil.NewDB(t)
	taskID, wantAttempt := seedCancelableTask(t, db, domain.NodeHealthy)

	started := make(chan domain.Attempt, 1)
	release := make(chan struct{})
	done := make(chan error, 1)
	disp := &cancelFakeDispatcher{onCancel: func(_ context.Context, a domain.Attempt) error {
		started <- a
		<-release
		done <- nil
		return nil
	}}
	sched := New(Deps{
		Store: db, Dispatcher: disp,
		Options: Options{CancelTimeout: time.Second},
	})

	type result struct {
		n   int
		err error
	}
	resCh := make(chan result, 1)
	go func() {
		n, err := sched.Cancel(context.Background(), taskID)
		resCh <- result{n: n, err: err}
	}()

	var res result
	select {
	case res = <-resCh:
	case <-time.After(300 * time.Millisecond):
		close(release)
		t.Fatal("Cancel blocked on the runtime cancel call")
	}
	if res.err != nil || res.n != 1 {
		t.Fatalf("Cancel = (%d, %v), want (1, nil)", res.n, res.err)
	}

	// Task state and attempt terminality are committed before Cancel returns,
	// even though the dispatcher is still blocked on the fake runtime.
	task, err := db.GetTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if task.State != domain.TaskCancelled {
		t.Fatalf("task state = %s, want cancelled", task.State)
	}
	attempts, err := db.ListAttempts(context.Background(), taskID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 1 || attempts[0].State != domain.AttemptLost || attempts[0].FinishedAt == nil {
		t.Fatalf("attempts after cancel = %+v, want one lost attempt", attempts)
	}

	select {
	case got := <-started:
		if got.ID != wantAttempt.ID || got.RuntimeSessionID != "ses_cancel" {
			t.Fatalf("canceled attempt = %+v, want %+v", got, wantAttempt)
		}
	case <-time.After(time.Second):
		t.Fatal("runtime cancel was not started in the background")
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runtime cancel did not finish after release")
	}

	events, types := taskEventTypes(t, db, taskID)
	for _, ev := range events {
		if ev.Type == domain.EventTaskCancelError {
			t.Fatalf("successful runtime cancel wrote cancel_error: %v", types)
		}
	}
	if !hasEventType(types, domain.EventTaskCancelled) {
		t.Fatalf("missing task.cancelled event: %v", types)
	}
}

func TestCancelRecordsCancelErrorEvent(t *testing.T) {
	db := testutil.NewDB(t)
	taskID, wantAttempt := seedCancelableTask(t, db, domain.NodeHealthy)
	disp := &cancelFakeDispatcher{onCancel: func(context.Context, domain.Attempt) error {
		return errors.New("runtime cancel returned 503")
	}}
	sched := New(Deps{
		Store: db, Dispatcher: disp,
		Options: Options{CancelTimeout: time.Second},
	})

	n, err := sched.Cancel(context.Background(), taskID)
	if err != nil || n != 1 {
		t.Fatalf("Cancel = (%d, %v), want (1, nil)", n, err)
	}

	var event domain.TaskEvent
	testutil.Eventually(t, 2*time.Second, func() bool {
		events, _, lerr := db.ListTaskEvents(context.Background(), taskID, 0, 200)
		if lerr != nil {
			return false
		}
		for _, ev := range events {
			if ev.Type == domain.EventTaskCancelError {
				event = ev
				return true
			}
		}
		return false
	})

	var payload struct {
		TaskID    string `json:"task_id"`
		AttemptID string `json:"attempt_id"`
		Attempt   int    `json:"attempt"`
		NodeID    string `json:"node_id"`
		SessionID string `json:"session_id"`
		Error     string `json:"error"`
	}
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		t.Fatalf("decode cancel_error payload %q: %v", event.Payload, err)
	}
	if payload.TaskID != string(taskID) || payload.AttemptID != string(wantAttempt.ID) ||
		payload.Attempt != 1 || payload.NodeID != string(wantAttempt.NodeID) ||
		payload.SessionID != "ses_cancel" || !strings.Contains(payload.Error, "503") {
		t.Fatalf("cancel_error payload = %+v", payload)
	}
	if event.AttemptID == nil || *event.AttemptID != wantAttempt.ID {
		t.Fatalf("cancel_error attempt_id column = %v", event.AttemptID)
	}

	task, err := db.GetTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if task.State != domain.TaskCancelled {
		t.Fatalf("task state = %s after cancel_error, want cancelled", task.State)
	}
	_, types := taskEventTypes(t, db, taskID)
	if !hasEventType(types, domain.EventTaskCancelled) ||
		!eventTypeAfter(types, domain.EventTaskCancelled, domain.EventTaskCancelError) {
		t.Fatalf("events = %v, want task.cancelled before cancel_error", types)
	}
}

func TestCancelTimeoutBoundsBackgroundRuntimeCancel(t *testing.T) {
	db := testutil.NewDB(t)
	taskID, _ := seedCancelableTask(t, db, domain.NodeHealthy)
	disp := &cancelFakeDispatcher{onCancel: func(ctx context.Context, _ domain.Attempt) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	sched := New(Deps{
		Store: db, Dispatcher: disp,
		Options: Options{CancelTimeout: 40 * time.Millisecond},
	})

	start := time.Now()
	n, err := sched.Cancel(context.Background(), taskID)
	if err != nil || n != 1 {
		t.Fatalf("Cancel = (%d, %v), want (1, nil)", n, err)
	}
	if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
		t.Fatalf("Cancel took %s, want non-blocking response", elapsed)
	}

	var gotError string
	testutil.Eventually(t, 2*time.Second, func() bool {
		events, _, lerr := db.ListTaskEvents(context.Background(), taskID, 0, 200)
		if lerr != nil {
			return false
		}
		for _, ev := range events {
			if ev.Type != domain.EventTaskCancelError {
				continue
			}
			var payload struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal(ev.Payload, &payload)
			gotError = payload.Error
			return true
		}
		return false
	})
	if !strings.Contains(gotError, "deadline exceeded") {
		t.Fatalf("cancel_error = %q, want deadline exceeded", gotError)
	}
	task, err := db.GetTask(context.Background(), taskID)
	if err != nil || task.State != domain.TaskCancelled {
		t.Fatalf("task = %+v err=%v, want cancelled", task, err)
	}
}

func TestCancelSkipsRuntimeCallForUnreachableNodes(t *testing.T) {
	cases := []struct {
		status domain.NodeStatus
		want   bool
	}{
		{domain.NodeHealthy, true},
		{domain.NodeDegraded, true},
		{domain.NodeDraining, true},
		{domain.NodeOffline, false},
		{domain.NodeQuarantined, false},
		{domain.NodePending, false},
	}
	for _, tc := range cases {
		t.Run(string(tc.status), func(t *testing.T) {
			db := testutil.NewDB(t)
			taskID, _ := seedCancelableTask(t, db, tc.status)
			disp := &cancelFakeDispatcher{}
			sched := New(Deps{
				Store: db, Dispatcher: disp,
				Options: Options{CancelTimeout: time.Second},
			})
			n, err := sched.Cancel(context.Background(), taskID)
			if err != nil || n != 1 {
				t.Fatalf("Cancel = (%d, %v), want (1, nil)", n, err)
			}
			if tc.want {
				testutil.Eventually(t, time.Second, func() bool {
					return len(disp.cancelCalls()) == 1
				})
				_, types := taskEventTypes(t, db, taskID)
				if hasEventType(types, domain.EventTaskCancelError) {
					t.Fatalf("successful cancel on %s wrote cancel_error: %v", tc.status, types)
				}
				return
			}
			time.Sleep(60 * time.Millisecond)
			if calls := disp.cancelCalls(); len(calls) != 0 {
				t.Fatalf("%s node got runtime Cancel calls: %+v", tc.status, calls)
			}
			_, types := taskEventTypes(t, db, taskID)
			if hasEventType(types, domain.EventTaskCancelError) {
				t.Fatalf("unreachable %s node wrote cancel_error: %v", tc.status, types)
			}
			attempts, err := db.ListAttempts(context.Background(), taskID)
			if err != nil || len(attempts) != 1 || attempts[0].State != domain.AttemptLost {
				t.Fatalf("attempts = %+v err=%v, want lost", attempts, err)
			}
		})
	}
}

func hasEventType(types []string, want string) bool {
	for _, typ := range types {
		if typ == want {
			return true
		}
	}
	return false
}

func eventTypeAfter(types []string, before, after string) bool {
	seen := false
	for _, typ := range types {
		if typ == before {
			seen = true
			continue
		}
		if typ == after && seen {
			return true
		}
	}
	return false
}
