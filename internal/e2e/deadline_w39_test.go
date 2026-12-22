package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

func w39DeadlineTaskBody(deadline time.Time, timeout string) string {
	return fmt.Sprintf(`{
  "goal": "finish before the absolute deadline",
  "acceptance": "do not run past deadline",
  "timeout": %q,
  "deadline": %q,
  "result_format": "text",
  "aggregation": "none",
  "metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
}`, timeout, deadline.UTC().Format(time.RFC3339Nano))
}

// TestE2EW39TaskDeadlineExpiresRunningTask covers §5.2/§14.3 for an active task:
// the deadline is accepted through POST /v1/tasks, the scheduler fails the task
// and its attempt with deadline_exceeded, and the runtime session is cancelled
// without scheduling another retry.
func TestE2EW39TaskDeadlineExpiresRunningTask(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
	deadline := time.Now().Add(1200 * time.Millisecond)
	id := env.createTaskOK(w39DeadlineTaskBody(deadline, "5s"), nil)
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })
	env.waitSubmitted(rt, 1, 3*time.Second)

	final := env.waitTask(id, 5*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskFailed
	})
	if final.StateReason != "deadline_exceeded" || final.LastError == nil ||
		final.LastError.Code != "deadline_exceeded" || final.LastError.Retryable ||
		final.FinishedAt == nil || final.Deadline == nil || final.Attempts != 1 {
		t.Fatalf("expired task = %+v last_error=%+v", final, final.LastError)
	}
	attempts := env.attempts(id)
	if len(attempts) != 1 || attempts[0].State != domain.AttemptFailed ||
		attempts[0].Error == nil || attempts[0].Error.Code != "deadline_exceeded" ||
		attempts[0].FinishedAt == nil {
		t.Fatalf("expired attempts = %+v", attempts)
	}
	time.Sleep(30 * time.Millisecond)
	if len(rt.SubmittedTurns()) != 1 {
		t.Fatalf("expired task submitted %d turns, want 1 (no retry)", len(rt.SubmittedTurns()))
	}
	testutil.Eventually(t, 3*time.Second, func() bool {
		if rt.CancelCalls() < 1 {
			return false
		}
		for _, s := range rt.Sessions() {
			if s.Status == "cancelled" {
				return true
			}
		}
		return false
	})

	status, raw := env.do(http.MethodGet, "/v1/tasks/"+id+"/events", "", nil)
	if status != http.StatusOK || !strings.Contains(string(raw), "event: task.failed") ||
		!strings.Contains(string(raw), "deadline_exceeded") {
		t.Fatalf("task event replay status=%d body=%s", status, raw)
	}
	events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	for _, ev := range events {
		if ev.Type == domain.EventTaskRetry {
			t.Fatalf("deadline-expired task wrote a retry event: %v", eventTypes(events))
		}
		if ev.Type == domain.EventTaskFailed {
			var payload map[string]any
			if err := json.Unmarshal(ev.Payload, &payload); err != nil {
				t.Fatalf("decode task.failed payload: %v", err)
			}
			if payload["code"] != "deadline_exceeded" {
				t.Fatalf("task.failed payload = %+v", payload)
			}
		}
	}
}

// TestE2EW39TaskDeadlineExpiresQueuedTask verifies a past deadline is accepted
// but never claims a node or creates an attempt.
func TestE2EW39TaskDeadlineExpiresQueuedTask(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
	deadline := time.Now().Add(-time.Second)
	id := env.createTaskOK(w39DeadlineTaskBody(deadline, "5s"), nil)
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool { return task.State == domain.TaskFailed })
	final := env.storeTask(id)
	if final.StateReason != "deadline_exceeded" || final.LastError == nil ||
		final.LastError.Code != "deadline_exceeded" || final.LastError.Retryable {
		t.Fatalf("expired queued task = %+v last_error=%+v", final, final.LastError)
	}
	if got := env.attempts(id); len(got) != 0 {
		t.Fatalf("expired queued task created attempts: %+v", got)
	}
	if got := rt.SubmittedTurns(); len(got) != 0 {
		t.Fatalf("expired queued task submitted turns: %+v", got)
	}
	events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 200)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	for _, ev := range events {
		if ev.Type == domain.EventTaskRouted {
			t.Fatalf("expired queued task was routed: %v", eventTypes(events))
		}
	}
}

// TestE2EW39TaskWithFutureDeadlineStillSucceeds ensures accepting a deadline
// does not shorten normal work that finishes before it.
func TestE2EW39TaskWithFutureDeadlineStillSucceeds(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
	deadline := time.Now().Add(30 * time.Second).UTC().Truncate(time.Millisecond)
	id := env.createTaskOK(w39DeadlineTaskBody(deadline, "5s"), nil)
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool { return task.State == domain.TaskRunning })
	turns := env.waitSubmitted(rt, 1, 3*time.Second)
	if !rt.CompleteTurn(turns[0].SessionID, turns[0].Turn.ID, "completed", "stop", "", "", "done before deadline") {
		t.Fatal("CompleteTurn failed")
	}
	final := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if final.Deadline == nil || !final.Deadline.Equal(deadline) || final.Result == nil ||
		final.Result.Summary != "done before deadline" {
		t.Fatalf("task with future deadline = %+v result=%+v", final, final.Result)
	}
	detail := env.getTask(id)
	if detail.Task.State != domain.TaskSucceeded {
		t.Fatalf("detail task = %+v", detail.Task)
	}
}
