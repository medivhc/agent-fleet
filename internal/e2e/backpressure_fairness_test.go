package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

func queuedTask(id, issuer, goal string, priority int, createdAt time.Time) domain.Task {
	return domain.Task{
		ID:               domain.TaskID(id),
		RootID:           domain.TaskID(id),
		Issuer:           issuer,
		Source:           "api",
		Goal:             goal,
		Acceptance:       "done",
		Capabilities:     domain.CapabilityRequest{},
		Priority:         priority,
		State:            domain.TaskQueued,
		MaxAttempts:      1,
		MaxInfraFailures: domain.DefaultMaxInfraFailures,
		Timeout:          5 * time.Second,
		ResultFormat:     "text",
		Aggregation:      "none",
		Metadata:         map[string]string{},
		CreatedAt:        createdAt,
		UpdatedAt:        createdAt,
		Version:          1,
	}
}

func createQueuedTask(t *testing.T, env *env, task domain.Task) {
	t.Helper()
	if _, created, err := env.db.CreateTask(context.Background(), task, domain.IdempotencyRecord{}); err != nil || !created {
		t.Fatalf("CreateTask %s: created=%v err=%v", task.ID, created, err)
	}
}

func submitGoal(sub testutil.SubmittedTurn) string {
	for _, goal := range []string{"goal-high", "goal-old-low", "goal-new-med", "goal-a1", "goal-a2", "goal-b1", "goal-hold", "goal-wait"} {
		if strings.Contains(sub.Input, goal) {
			return goal
		}
	}
	return sub.Input
}

func completeSubmitted(t *testing.T, rt *testutil.FakeRuntime, sub testutil.SubmittedTurn, content string) {
	t.Helper()
	if !rt.CompleteTurn(sub.SessionID, sub.Turn.ID, "completed", "stop", "", "", content) {
		t.Fatalf("CompleteTurn %s failed", sub.Turn.ID)
	}
}

func waitForSubmittedGoal(t *testing.T, env *env, rt *testutil.FakeRuntime, count int, goal string) testutil.SubmittedTurn {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		subs := rt.SubmittedTurns()
		if len(subs) >= count {
			got := submitGoal(subs[count-1])
			if got != goal {
				t.Fatalf("submitted[%d] = %q, want %q (all=%v)", count-1, got, goal, submittedGoals(subs))
			}
			return subs[count-1]
		}
		if time.Now().After(deadline) {
			t.Fatalf("submitted turns = %d, want %d for %s", len(subs), count, goal)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitForSubmittedSet blocks until the fake runtime has seen exactly want
// submissions and returns them keyed by goal. Concurrent dispatch workers
// submit in arbitrary order, so tests that only care about *which* tasks were
// dispatched must compare sets instead of positions.
func waitForSubmittedSet(t *testing.T, rt *testutil.FakeRuntime, want int, goals ...string) map[string]testutil.SubmittedTurn {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		subs := rt.SubmittedTurns()
		if len(subs) >= want {
			got := make(map[string]testutil.SubmittedTurn, len(subs))
			for _, sub := range subs {
				got[submitGoal(sub)] = sub
			}
			if len(got) != want {
				t.Fatalf("submitted goals = %v, want %d distinct %v", submittedGoals(subs), want, goals)
			}
			for _, goal := range goals {
				if _, ok := got[goal]; !ok {
					t.Fatalf("submitted goals = %v, missing %q", submittedGoals(subs), goal)
				}
			}
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("submitted turns = %d, want %d for %v", len(subs), want, goals)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func submittedGoals(subs []testutil.SubmittedTurn) []string {
	out := make([]string, len(subs))
	for i, s := range subs {
		out[i] = submitGoal(s)
	}
	return out
}

func TestE2EPriorityAndAgingOrdering(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.start = false
		o.priorityAging = 5 * time.Minute
		o.nodeMut = map[domain.NodeID]func(*registry.NodeSpec){
			"node-a": func(spec *registry.NodeSpec) { spec.MaxConcurrent = 1 },
		}
	})
	now := time.Now().UTC()
	createQueuedTask(t, env, queuedTask("tsk_prio_high", "ci", "goal-high", 10, now))
	createQueuedTask(t, env, queuedTask("tsk_prio_old_low", "ci", "goal-old-low", 2, now.Add(-10*time.Minute)))
	createQueuedTask(t, env, queuedTask("tsk_prio_new_med", "ci", "goal-new-med", 3, now.Add(-time.Minute)))
	if err := env.sched.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	// 1) newest high priority first.
	first := waitForSubmittedGoal(t, env, rt, 1, "goal-high")
	completeSubmitted(t, rt, first, "high")
	// 2) old_low's aged effective priority (2→3) ties new_med (3), and its
	// older created_at wins the tie; without aging new_med would be first.
	second := waitForSubmittedGoal(t, env, rt, 2, "goal-old-low")
	completeSubmitted(t, rt, second, "old")
	// 3) new_med last.
	third := waitForSubmittedGoal(t, env, rt, 3, "goal-new-med")
	completeSubmitted(t, rt, third, "med")
	for _, id := range []domain.TaskID{"tsk_prio_high", "tsk_prio_old_low", "tsk_prio_new_med"} {
		env.waitTask(string(id), 3*time.Second, func(task domain.Task) bool {
			return task.State == domain.TaskSucceeded
		})
	}
}

func TestE2EIssuerFairnessCapAndDedupe(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.start = false
		o.issuerMaxRunning = 1
		o.nodeMut = map[domain.NodeID]func(*registry.NodeSpec){
			"node-a": func(spec *registry.NodeSpec) { spec.MaxConcurrent = 2 },
		}
	})
	now := time.Now().UTC()
	createQueuedTask(t, env, queuedTask("tsk_fair_a1", "alice", "goal-a1", 5, now))
	createQueuedTask(t, env, queuedTask("tsk_fair_a2", "alice", "goal-a2", 0, now.Add(time.Second)))
	createQueuedTask(t, env, queuedTask("tsk_fair_b1", "bob", "goal-b1", 0, now.Add(2*time.Second)))
	if err := env.sched.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Alice's first task occupies her single slot; her second task is older
	// than Bob's but must be skipped so Bob gets the second node slot. The two
	// survivors are claimed in one tick and their workers submit concurrently,
	// so the *set* is the contract here, not which worker reaches the fake
	// runtime first (asserting an order made this test flake on origin/main).
	subs := waitForSubmittedSet(t, rt, 2, "goal-a1", "goal-b1")
	a1 := subs["goal-a1"]
	b1 := subs["goal-b1"]
	testutil.Eventually(t, 3*time.Second, func() bool {
		task, err := env.db.GetTask(context.Background(), "tsk_fair_a2")
		return err == nil && task.State == domain.TaskQueued && task.StateReason == "issuer_max_running"
	})
	if got := len(rt.SubmittedTurns()); got != 2 {
		t.Fatalf("alice's second task dispatched despite cap: %v", submittedGoals(rt.SubmittedTurns()))
	}
	assertQueuedReasonEvents(t, env, "tsk_fair_a2", "issuer_max_running")

	// Completing Alice's first task releases her slot; her queued task runs.
	completeSubmitted(t, rt, a1, "a1")
	a2 := waitForSubmittedGoal(t, env, rt, 3, "goal-a2")
	completeSubmitted(t, rt, a2, "a2")
	completeSubmitted(t, rt, b1, "b1")
	for _, id := range []string{"tsk_fair_a1", "tsk_fair_a2", "tsk_fair_b1"} {
		env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
			return task.State == domain.TaskSucceeded
		})
	}
}

func TestE2ENoCapacityReasonDedupeAndWake(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.start = false
		o.nodeMut = map[domain.NodeID]func(*registry.NodeSpec){
			"node-a": func(spec *registry.NodeSpec) { spec.MaxConcurrent = 1 },
		}
	})
	now := time.Now().UTC()
	createQueuedTask(t, env, queuedTask("tsk_cap_hold", "hold", "goal-hold", 10, now))
	createQueuedTask(t, env, queuedTask("tsk_cap_wait", "wait", "goal-wait", 0, now.Add(time.Second)))
	if err := env.sched.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	hold := waitForSubmittedGoal(t, env, rt, 1, "goal-hold")
	testutil.Eventually(t, 3*time.Second, func() bool {
		task, err := env.db.GetTask(context.Background(), "tsk_cap_wait")
		return err == nil && task.State == domain.TaskQueued && task.StateReason == "no_capacity"
	})
	assertQueuedReasonEvents(t, env, "tsk_cap_wait", "no_capacity")

	// Releasing capacity wakes the queue and clears the reason on claim.
	completeSubmitted(t, rt, hold, "hold")
	wait := waitForSubmittedGoal(t, env, rt, 2, "goal-wait")
	completeSubmitted(t, rt, wait, "wait")
	env.waitTask("tsk_cap_wait", 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded && task.StateReason == ""
	})
}

func assertQueuedReasonEvents(t *testing.T, env *env, taskID domain.TaskID, reason string) {
	t.Helper()
	// Wait long enough for multiple scheduler ticks to prove dedupe.
	time.Sleep(120 * time.Millisecond)
	events, _, err := env.db.ListTaskEvents(context.Background(), taskID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, ev := range events {
		if ev.Type != domain.EventTaskQueued {
			continue
		}
		count++
		if !strings.Contains(string(ev.Payload), `"reason":"`+reason+`"`) {
			t.Fatalf("task.queued payload = %s, want reason %q", ev.Payload, reason)
		}
	}
	if count != 1 {
		t.Fatalf("task.queued events = %d, want 1 deduped reason event", count)
	}
}
