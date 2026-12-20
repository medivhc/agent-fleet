package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// TestE2EDrainCancelRunningCancelsRuntime covers §12.6 with the real scheduler,
// dispatcher and fake runtime: draining a node with cancel_running=true must
// cancel the tasks that hold an attempt there, mark their attempts terminal,
// write task.cancelled and cancel the runtime session.
func TestE2EDrainCancelRunningCancelsRuntime(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})

	id := env.createTaskOK(taskBody("", 1, "10s", "text"), map[string]string{
		"Idempotency-Key": "drain-cancel-1",
	})
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	submitted := env.waitSubmitted(rt, 1, 3*time.Second)[0]

	status, raw := env.do(http.MethodPost, "/v1/nodes/node-a/drain", `{"cancel_running":true}`, nil)
	if status != http.StatusAccepted {
		t.Fatalf("drain status = %d body = %s", status, raw)
	}
	var body struct {
		Status         string   `json:"status"`
		CancelRunning  bool     `json:"cancel_running"`
		CancelledTasks int      `json:"cancelled_tasks"`
		TaskIDs        []string `json:"task_ids"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decode drain body %q: %v", raw, err)
	}
	if body.Status != string(domain.NodeDraining) || !body.CancelRunning {
		t.Fatalf("drain body = %+v", body)
	}
	if body.CancelledTasks != 1 || len(body.TaskIDs) != 1 || body.TaskIDs[0] != id {
		t.Fatalf("drain body = %+v, want task %s cancelled", body, id)
	}

	env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskCancelled
	})
	for _, a := range env.attempts(id) {
		if !domain.IsTerminalAttemptState(a.State) {
			t.Fatalf("task %s left non-terminal attempt %+v", id, a)
		}
	}
	testutil.Eventually(t, 3*time.Second, func() bool {
		return rt.CancelCalls() >= 1
	})
	sess, ok := rt.Session(submitted.SessionID)
	if !ok || sess.Status != "cancelled" {
		t.Fatalf("runtime session = %+v ok=%v, want cancelled", sess, ok)
	}
	events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	found := false
	for _, ev := range events {
		if ev.Type == domain.EventTaskCancelled {
			found = true
		}
	}
	if !found {
		t.Fatalf("no task.cancelled event: %v", eventTypes(events))
	}

	// The node stays draining: a new task must not be claimed there.
	next := env.createTaskOK(taskBody("", 1, "10s", "text"), map[string]string{
		"Idempotency-Key": "drain-cancel-2",
	})
	time.Sleep(200 * time.Millisecond)
	if got := env.storeTask(next).State; got != domain.TaskQueued {
		t.Fatalf("task on draining node state = %s, want queued", got)
	}
}

// TestE2EControlPlaneReadSurface covers §12.2/§12.4/§12.7 on a live coordinator:
// version exposes schema_version, healthz exposes coordinator/schema/queue and
// the task detail carries the child summary.
func TestE2EControlPlaneReadSurface(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})

	status, raw := env.do(http.MethodGet, "/v1/version", "", nil)
	if status != http.StatusOK {
		t.Fatalf("version status = %d body = %s", status, raw)
	}
	var ver struct {
		Version       string `json:"version"`
		SchemaVersion int    `json:"schema_version"`
	}
	if err := json.Unmarshal(raw, &ver); err != nil {
		t.Fatalf("decode version %q: %v", raw, err)
	}
	if ver.Version != "e2e" || ver.SchemaVersion <= 0 {
		t.Fatalf("version = %+v", ver)
	}

	status, raw = env.do(http.MethodGet, "/v1/healthz", "", nil)
	if status != http.StatusOK {
		t.Fatalf("healthz status = %d body = %s", status, raw)
	}
	var health struct {
		Status        string         `json:"status"`
		SchemaVersion int            `json:"schema_version"`
		Queue         map[string]int `json:"queue"`
	}
	if err := json.Unmarshal(raw, &health); err != nil {
		t.Fatalf("decode healthz %q: %v", raw, err)
	}
	if health.Status != "ok" || health.SchemaVersion != ver.SchemaVersion {
		t.Fatalf("healthz = %+v", health)
	}
	if _, ok := health.Queue["running"]; !ok {
		t.Fatalf("healthz queue = %+v, want a running key", health.Queue)
	}

	parentID := env.createTaskOK(`{
	  "goal": "parent with one child",
	  "aggregation": "all_success",
	  "timeout": "5s",
	  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`, map[string]string{"X-Fleet-Issuer": "ci"})
	childID := env.createTaskOK(`{
	  "goal": "child task",
	  "parent_id": "`+parentID+`",
	  "timeout": "5s",
	  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`, map[string]string{"X-Fleet-Issuer": "ci"})

	status, raw = env.do(http.MethodGet, "/v1/tasks/"+parentID, "", nil)
	if status != http.StatusOK {
		t.Fatalf("detail status = %d body = %s", status, raw)
	}
	var detail struct {
		Children []domain.ChildResult `json:"children"`
	}
	if err := json.Unmarshal(raw, &detail); err != nil {
		t.Fatalf("decode detail %q: %v", raw, err)
	}
	if len(detail.Children) != 1 || detail.Children[0].TaskID != domain.TaskID(childID) {
		t.Fatalf("children = %+v, want child %s", detail.Children, childID)
	}
	if !strings.Contains(string(raw), `"children"`) {
		t.Fatalf("detail body lacks children: %s", raw)
	}
}
