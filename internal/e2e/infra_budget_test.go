package e2e

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// TestE2EInfraFailureBudgetExhausted verifies §9.4 end to end: a retryable
// infrastructure failure (create-session 500) consumes the independent budget,
// fails the task with infra_exhausted before max_attempts, and a manual retry
// resets the budget so the task can succeed once the node recovers.
func TestE2EInfraFailureBudgetExhausted(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	rt.SetFailCreateSession(true)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.retryBase = 2 * time.Millisecond
	})
	body := `{
  "goal": "infra budget",
  "max_attempts": 10,
  "max_infra_failures": 1,
  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
}`
	id := env.createTaskOK(body, map[string]string{"X-Fleet-Issuer": "ci"})
	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskFailed
	})
	if task.Attempts != 1 || task.InfraFailures != 1 || task.MaxInfraFailures != 1 {
		t.Fatalf("task attempts=%d infra=%d/%d", task.Attempts, task.InfraFailures, task.MaxInfraFailures)
	}
	if task.LastError == nil || task.LastError.Code != "infra_exhausted" || task.LastError.Retryable {
		t.Fatalf("last error = %+v", task.LastError)
	}
	attempts := env.attempts(id)
	if len(attempts) != 1 || attempts[0].State != domain.AttemptFailed ||
		attempts[0].Error == nil || !attempts[0].Error.Retryable {
		t.Fatalf("attempts = %+v", attempts)
	}

	rt.SetFailCreateSession(false)
	status, raw := env.do(http.MethodPost, "/v1/tasks/"+id+"/retry", "", nil)
	if status != http.StatusAccepted {
		t.Fatalf("manual retry status=%d body=%s", status, raw)
	}
	submitted := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if !rt.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "recovered") {
		t.Fatal("CompleteTurn after manual retry failed")
	}
	task = env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.InfraFailures != 0 || task.Attempts != 2 {
		t.Fatalf("recovered task attempts=%d infra=%d", task.Attempts, task.InfraFailures)
	}
}

// TestE2ERetryAvoidsFailedNode verifies §9.4 soft node avoidance: after a
// retryable provider failure on the heavy node-a, the retry is routed to
// node-b even though node-a would otherwise score higher.
func TestE2ERetryAvoidsFailedNode(t *testing.T) {
	rtA := testutil.NewFakeRuntime(t)
	rtB := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{
		"node-a": rtA, "node-b": rtB,
	}, func(o *envOptions) {
		o.nodeWeights = map[domain.NodeID]float64{"node-a": 10, "node-b": 1}
		o.retryBase = 2 * time.Millisecond
	})
	id := env.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	first := env.waitSubmitted(rtA, 1, 3*time.Second)[0]
	if !rtA.CompleteTurn(first.SessionID, first.Turn.ID, "failed", "error", "provider_overloaded", "busy", "") {
		t.Fatal("CompleteTurn on node-a failed")
	}
	second := env.waitSubmitted(rtB, 1, 4*time.Second)[0]
	if !rtB.CompleteTurn(second.SessionID, second.Turn.ID, "completed", "stop", "", "", "retry on node-b") {
		t.Fatal("CompleteTurn on node-b failed")
	}
	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Attempts != 2 || task.InfraFailures != 0 || task.AssignedNode == nil || *task.AssignedNode != "node-b" {
		t.Fatalf("task attempts=%d infra=%d assigned=%v", task.Attempts, task.InfraFailures, task.AssignedNode)
	}
	if task.Result == nil || task.Result.Summary != "retry on node-b" || task.Result.Attempt != 2 {
		t.Fatalf("result = %+v", task.Result)
	}
	if len(rtA.SubmittedTurns()) != 1 || len(rtB.SubmittedTurns()) != 1 {
		t.Fatalf("turns node-a=%d node-b=%d", len(rtA.SubmittedTurns()), len(rtB.SubmittedTurns()))
	}
	attempts := env.attempts(id)
	if len(attempts) != 2 || attempts[0].NodeID != "node-a" || attempts[1].NodeID != "node-b" {
		t.Fatalf("attempts = %+v", attempts)
	}
	// The retry must not try to reuse node-a's session.
	if attempts[1].RuntimeSessionID == attempts[0].RuntimeSessionID {
		t.Fatalf("retry reused failed session %q", attempts[1].RuntimeSessionID)
	}
}

// TestE2EInfraBudgetPersisted verifies a budget above one accumulates across
// successive submit-turn infrastructure failures and is persisted on the task.
func TestE2EInfraBudgetPersisted(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	rt.SetFailSubmitTurn(true)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.retryBase = 2 * time.Millisecond
	})
	id := env.createTaskOK(`{
  "goal": "infra budget persists",
  "max_attempts": 10,
  "max_infra_failures": 2,
  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
}`, map[string]string{"X-Fleet-Issuer": "ci"})
	task := env.waitTask(id, 4*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskFailed
	})
	if task.InfraFailures != 2 || task.LastError == nil || task.LastError.Code != "infra_exhausted" {
		t.Fatalf("task infra=%d err=%+v", task.InfraFailures, task.LastError)
	}
	stored, err := env.db.GetTask(context.Background(), domain.TaskID(id))
	if err != nil {
		t.Fatal(err)
	}
	if stored.InfraFailures != 2 || stored.MaxInfraFailures != 2 {
		t.Fatalf("persisted = %d/%d", stored.InfraFailures, stored.MaxInfraFailures)
	}
}
