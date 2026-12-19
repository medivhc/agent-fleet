package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// TestE2ENodeCircuitBreaker verifies §7.7 end to end: business failures do not
// count against a node, consecutive infrastructure failures mark it degraded
// at 3 and quarantined at 5 (persisted in nodes), and operator resume plus a
// healthy probe restores dispatch.
func TestE2ENodeCircuitBreaker(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.retryBase = 2 * time.Millisecond
	})
	node := func() domain.Node {
		t.Helper()
		n, err := env.db.GetNode(context.Background(), "node-a")
		if err != nil {
			t.Fatalf("GetNode: %v", err)
		}
		return n
	}

	// A provider business failure must not consume the node failure streak.
	businessID := env.createTaskOK(taskBody("", 1, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	first := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if !rt.CompleteTurn(first.SessionID, first.Turn.ID, "failed", "error", "provider_overloaded", "busy", "") {
		t.Fatal("CompleteTurn business failure failed")
	}
	env.waitTask(businessID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskFailed
	})
	testutil.Eventually(t, 3*time.Second, func() bool {
		return len(env.attempts(businessID)) == 1
	})
	// Give the worker a moment to record the outcome; the status must stay healthy.
	if got := node(); got.Status != domain.NodeHealthy || got.DispatchFailures != 0 || got.FailureCount != 0 {
		t.Fatalf("business failure counted against node: %+v", got)
	}

	// Five separate tasks hit create-session 500 (internal_error). Each failed
	// attempt counts once, regardless of task-level infra budget/attempt limit.
	rt.SetFailCreateSession(true)
	for i := 1; i <= 5; i++ {
		id := env.createTaskOK(taskBody("", 1, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
		env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
			return task.State == domain.TaskFailed
		})
		wantFailures := i
		testutil.Eventually(t, 3*time.Second, func() bool {
			return node().DispatchFailures >= wantFailures
		})
		if i == 3 {
			if got := node(); got.Status != domain.NodeDegraded {
				t.Fatalf("after 3 infra failures status=%s, want degraded", got.Status)
			}
		}
	}
	got := node()
	if got.Status != domain.NodeQuarantined || got.DispatchFailures != 5 || got.CooldownUntil == nil {
		t.Fatalf("after 5 infra failures node = %+v", got)
	}

	// Operator resume clears the breaker; the next healthy probe restores the
	// node and a recovered runtime can complete new work.
	clkNow := time.Now().UTC()
	if err := env.reg.Mark(context.Background(), "node-a", domain.NodePending, "operator resume"); err != nil {
		t.Fatalf("Mark pending: %v", err)
	}
	if err := env.reg.Heartbeat(context.Background(), domain.Heartbeat{
		NodeID: "node-a", Status: domain.NodeHealthy, At: clkNow,
	}); err != nil {
		t.Fatalf("Heartbeat healthy: %v", err)
	}
	rt.SetFailCreateSession(false)
	recoveredID := env.createTaskOK(taskBody("", 1, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	submitted := env.waitSubmitted(rt, 2, 3*time.Second)
	var second testutil.SubmittedTurn
	for _, s := range submitted {
		if s.SessionID != first.SessionID {
			second = s
		}
	}
	if second.SessionID == "" {
		t.Fatal("recovered task was not submitted")
	}
	if !rt.CompleteTurn(second.SessionID, second.Turn.ID, "completed", "stop", "", "", "recovered") {
		t.Fatal("CompleteTurn recovery failed")
	}
	env.waitTask(recoveredID, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	testutil.Eventually(t, 3*time.Second, func() bool {
		return node().Status == domain.NodeHealthy
	})
	if got := node(); got.DispatchFailures != 0 || got.FailureCount != 0 {
		t.Fatalf("recovered node = %+v", got)
	}
}
