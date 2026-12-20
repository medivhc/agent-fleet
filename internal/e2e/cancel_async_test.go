package e2e

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/scheduler"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// blockingCancelDispatcher delegates dispatch/reconcile to the real HTTP
// dispatcher but holds the scheduler's runtime cancel open until released.
type blockingCancelDispatcher struct {
	inner   scheduler.Dispatcher
	started chan struct{}
	release chan struct{}
	done    chan error
}

func (d *blockingCancelDispatcher) Dispatch(ctx context.Context, t domain.Task, n domain.Node, a domain.Attempt) (domain.Attempt, error) {
	return d.inner.Dispatch(ctx, t, n, a)
}

func (d *blockingCancelDispatcher) Reconcile(ctx context.Context, t domain.Task, a domain.Attempt) (domain.Attempt, error) {
	return d.inner.Reconcile(ctx, t, a)
}

func (d *blockingCancelDispatcher) Cancel(ctx context.Context, a domain.Attempt) error {
	select {
	case d.started <- struct{}{}:
	default:
	}
	select {
	case <-d.release:
		err := d.inner.Cancel(ctx, a)
		d.done <- err
		return err
	case <-ctx.Done():
		d.done <- ctx.Err()
		return ctx.Err()
	}
}

// TestE2ECancelReturnsBeforeRuntimeCancelCompletes covers §5.4 step 4/5: the
// cancel request commits the task terminal and returns 202 without waiting for
// the runtime cancel call to finish.
func TestE2ECancelReturnsBeforeRuntimeCancelCompletes(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	release := make(chan struct{})
	var releaseOnce bool
	releaseFn := func() {
		if !releaseOnce {
			releaseOnce = true
			close(release)
		}
	}
	defer releaseFn()

	started := make(chan struct{}, 1)
	done := make(chan error, 1)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.wrapDispatcher = func(_ *store.DB, _ *results.Service, disp *scheduler.HTTPDispatcher) scheduler.Dispatcher {
			return &blockingCancelDispatcher{inner: disp, started: started, release: release, done: done}
		}
	})
	id := env.createTaskOK(taskBody("", 1, "10s", "text"), nil)
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })
	env.waitSubmitted(rt, 1, 3*time.Second)

	req, err := http.NewRequest(http.MethodPost, env.srv.URL+"/v1/tasks/"+id+"/cancel", nil)
	if err != nil {
		t.Fatalf("new cancel request: %v", err)
	}
	client := &http.Client{Timeout: time.Second}
	begin := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("cancel request blocked on runtime cancel: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	elapsed := time.Since(begin)
	if resp.StatusCode != http.StatusAccepted || !strings.Contains(string(raw), `"cancelled_tasks":1`) {
		t.Fatalf("cancel status=%d body=%s", resp.StatusCode, raw)
	}
	if elapsed > 600*time.Millisecond {
		t.Fatalf("cancel response took %s, want immediate terminal commit", elapsed)
	}
	if task := env.storeTask(id); task.State != domain.TaskCancelled {
		t.Fatalf("task state after cancel response = %s, want cancelled", task.State)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("background runtime cancel was never started")
	}
	select {
	case err := <-done:
		t.Fatalf("runtime cancel finished before release: %v", err)
	default:
	}
	releaseFn()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("background runtime cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("background runtime cancel did not finish after release")
	}
	events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	for _, ev := range events {
		if ev.Type == domain.EventTaskCancelError {
			t.Fatalf("successful background cancel wrote cancel_error: %v", eventTypes(events))
		}
	}
}

// TestE2ECancelRuntimeFailureRecordsCancelError covers §5.4 step 5: a failed
// runtime cancel appends cancel_error without changing the terminal state, and
// the event is visible on the task SSE stream.
func TestE2ECancelRuntimeFailureRecordsCancelError(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	rt.SetFailCancel(true)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
	id := env.createTaskOK(taskBody("", 1, "10s", "text"), nil)
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })
	env.waitSubmitted(rt, 1, 3*time.Second)

	status, raw := env.do(http.MethodPost, "/v1/tasks/"+id+"/cancel", "", nil)
	if status != http.StatusAccepted || !strings.Contains(string(raw), `"cancelled_tasks":1`) {
		t.Fatalf("cancel status=%d body=%s", status, raw)
	}
	task := env.storeTask(id)
	if task.State != domain.TaskCancelled {
		t.Fatalf("task state = %s, want cancelled", task.State)
	}
	for _, a := range env.attempts(id) {
		if !domain.IsTerminalAttemptState(a.State) {
			t.Fatalf("attempt left non-terminal: %+v", a)
		}
	}

	var payload struct {
		TaskID    string `json:"task_id"`
		AttemptID string `json:"attempt_id"`
		NodeID    string `json:"node_id"`
		SessionID string `json:"session_id"`
		Error     string `json:"error"`
	}
	var eventFound bool
	testutil.Eventually(t, 3*time.Second, func() bool {
		events, _, lerr := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
		if lerr != nil {
			return false
		}
		for _, ev := range events {
			if ev.Type != domain.EventTaskCancelError {
				continue
			}
			if err := json.Unmarshal(ev.Payload, &payload); err != nil {
				t.Fatalf("decode cancel_error payload %q: %v", ev.Payload, err)
			}
			eventFound = true
			return true
		}
		return false
	})
	if !eventFound || payload.TaskID != id || payload.NodeID != "node-a" ||
		payload.SessionID == "" || payload.AttemptID == "" ||
		!strings.Contains(payload.Error, "cancel_failed") {
		t.Fatalf("cancel_error payload = %+v", payload)
	}

	// The event is part of the public task event stream and replays over SSE.
	status, stream := env.do(http.MethodGet, "/v1/tasks/"+id+"/events", "", nil)
	if status != http.StatusOK {
		t.Fatalf("events status=%d body=%s", status, stream)
	}
	if !strings.Contains(string(stream), "event: cancel_error") ||
		!strings.Contains(string(stream), "event: task.cancelled") {
		t.Fatalf("SSE stream missing cancel_error/task.cancelled: %s", stream)
	}
	task = env.storeTask(id)
	if task.State != domain.TaskCancelled {
		t.Fatalf("task state after cancel_error = %s, want cancelled", task.State)
	}
}
