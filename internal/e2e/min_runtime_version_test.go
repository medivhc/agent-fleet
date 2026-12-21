package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// TestE2EMinRuntimeVersionRoutesToQualifiedNode covers §7.2 #5 end to end: a
// task's min_runtime_version hard-filters nodes that report a lower runtime
// version, and a task with no satisfying node stays queued without attempts.
func TestE2EMinRuntimeVersionRoutesToQualifiedNode(t *testing.T) {
	rtOld := testutil.NewFakeRuntime(t)
	rtNew := testutil.NewFakeRuntime(t)
	rtOld.Version.Version = "0.8.0"
	rtNew.Version.Version = "0.9.0"
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-old": rtOld,
		"node-new": rtNew,
	})
	ctx := context.Background()
	for nid, version := range map[domain.NodeID]string{
		"node-old": "0.8.0",
		"node-new": "0.9.0",
	} {
		if err := env.reg.Heartbeat(ctx, domain.Heartbeat{
			NodeID: nid, Status: domain.NodeHealthy, Version: version, At: time.Now().UTC(),
		}); err != nil {
			t.Fatalf("heartbeat %s: %v", nid, err)
		}
	}

	id := env.createTaskOK(`{
  "goal": "run on a new runtime",
  "acceptance": "tests pass",
  "capabilities": {"required": {"os": "linux"}},
  "min_runtime_version": "v0.9",
  "max_attempts": 1,
  "timeout": "5s",
  "result_format": "text",
  "aggregation": "none"
}`, map[string]string{"Idempotency-Key": "version-1"})

	submitted := env.waitSubmitted(rtNew, 1, 3*time.Second)[0]
	if got := len(rtOld.SubmittedTurns()); got != 0 {
		t.Fatalf("node-old received %d turns, want 0 (min_runtime_version filter)", got)
	}
	if !rtNew.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "done") {
		t.Fatal("CompleteTurn: session/turn not found")
	}
	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.MinRuntimeVersion != "0.9.0" {
		t.Fatalf("stored min_runtime_version = %q, want canonical 0.9.0", task.MinRuntimeVersion)
	}
	if task.AssignedNode == nil || *task.AssignedNode != "node-new" {
		t.Fatalf("assigned node = %v, want node-new", task.AssignedNode)
	}

	status, raw := env.do(http.MethodPost, "/v1/tasks", `{
  "goal": "no node is new enough",
  "capabilities": {"required": {"os": "linux"}},
  "min_runtime_version": "2.0.0",
  "max_attempts": 1,
  "timeout": "5s"
}`, map[string]string{"Idempotency-Key": "version-2"})
	if status != http.StatusCreated {
		t.Fatalf("create unsatisfiable task status = %d body = %s", status, raw)
	}
	var created createdTask
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatalf("decode created: %v", err)
	}
	unsat := env.waitTask(created.ID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskQueued && task.StateReason == "no_capacity"
	})
	if unsat.Attempts != 0 {
		t.Fatalf("unsatisfiable task attempts = %d, want 0", unsat.Attempts)
	}
	if attempts := env.attempts(created.ID); len(attempts) != 0 {
		t.Fatalf("unsatisfiable task attempts = %+v, want none", attempts)
	}
	if len(rtOld.SubmittedTurns()) != 0 || len(rtNew.SubmittedTurns()) != 1 {
		t.Fatalf("extra runtime submissions after unsatisfiable task")
	}
}
