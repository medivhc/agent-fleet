package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

func taskEvents(t *testing.T, env *env, id string) []domain.TaskEvent {
	t.Helper()
	events, _, err := env.db.ListTaskEvents(context.Background(), domain.TaskID(id), 0, 2000)
	if err != nil {
		t.Fatalf("ListTaskEvents %s: %v", id, err)
	}
	return events
}

func progressEvents(events []domain.TaskEvent, kind string) []map[string]any {
	out := make([]map[string]any, 0)
	for _, ev := range events {
		if ev.Type != domain.EventTaskProgress {
			continue
		}
		var payload map[string]any
		if json.Unmarshal(ev.Payload, &payload) != nil {
			continue
		}
		if payload["kind"] == kind {
			out = append(out, payload)
		}
	}
	return out
}

// TestE2ESSEDispatchProgressAndThrottle covers §8.4: the dispatcher attaches to
// the runtime SSE stream, persists tool progress, throttles message.delta
// progress, and settles from turn.finished without a polling loop.
func TestE2ESSEDispatchProgressAndThrottle(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.progressThrottle = 500 * time.Millisecond
	})
	id := env.createTaskOK(taskBody("", 2, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	sub := env.waitSubmitted(rt, 1, env.waitTimeout)[0]
	env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return rt.SSEConnections() > 0
	})

	if !rt.PublishEvent(sub.SessionID, "tool.started", map[string]any{
		"turn_id": sub.Turn.ID, "tool": "run_tests",
	}) {
		t.Fatal("PublishEvent tool.started failed")
	}
	for i := 0; i < 5; i++ {
		if !rt.PublishEvent(sub.SessionID, "message.delta", map[string]any{
			"turn_id": sub.Turn.ID, "delta": fmt.Sprintf("chunk-%d", i),
		}) {
			t.Fatalf("PublishEvent delta %d failed", i)
		}
	}
	// A tool.finished event after the burst is a sentinel that the dispatcher
	// processed all five deltas in order.
	if !rt.PublishEvent(sub.SessionID, "tool.finished", map[string]any{
		"turn_id": sub.Turn.ID, "tool": "run_tests", "status": "ok",
	}) {
		t.Fatal("PublishEvent tool.finished failed")
	}
	testutil.Eventually(t, env.waitTimeout, func() bool {
		events := taskEvents(t, env, id)
		return len(progressEvents(events, "message.delta")) >= 1 &&
			len(progressEvents(events, "tool.started")) >= 1 &&
			len(progressEvents(events, "tool.finished")) >= 1
	})
	events := taskEvents(t, env, id)
	if got := len(progressEvents(events, "message.delta")); got != 1 {
		t.Fatalf("message.delta progress events = %d during throttle window, want 1: %+v",
			got, progressEvents(events, "message.delta"))
	}
	delta := progressEvents(events, "message.delta")[0]
	if delta["text"] != "chunk-0" || delta["turn_id"] != sub.Turn.ID {
		t.Fatalf("first message.delta payload = %+v", delta)
	}
	tools := progressEvents(events, "tool.started")
	if tools[0]["tool"] != "run_tests" {
		t.Fatalf("tool.started payload = %+v", tools[0])
	}

	time.Sleep(550 * time.Millisecond)
	if !rt.PublishEvent(sub.SessionID, "message.delta", map[string]any{
		"turn_id": sub.Turn.ID, "delta": "after-window",
	}) {
		t.Fatal("PublishEvent second delta failed")
	}
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return len(progressEvents(taskEvents(t, env, id), "message.delta")) == 2
	})
	deltas := progressEvents(taskEvents(t, env, id), "message.delta")
	if deltas[1]["text"] != "after-window" {
		t.Fatalf("second message.delta payload = %+v", deltas[1])
	}

	if !rt.CompleteTurn(sub.SessionID, sub.Turn.ID, "completed", "stop", "", "", "streamed result") {
		t.Fatal("CompleteTurn failed")
	}
	task := env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Summary != "streamed result" {
		t.Fatalf("task result = %+v", task.Result)
	}
	if len(rt.SubmittedTurns()) != 1 || len(rt.Sessions()) != 1 {
		t.Fatalf("SSE dispatch duplicated runtime work: turns=%d sessions=%d",
			len(rt.SubmittedTurns()), len(rt.Sessions()))
	}
	if rt.SSEConnections() == 0 {
		t.Fatal("dispatcher never subscribed to runtime SSE")
	}
}

// TestE2ESSEReconnectUsesLastEventID covers §8.4 step 5: after an SSE drop the
// dispatcher reconnects from Last-Event-ID and continues receiving progress.
func TestE2ESSEReconnectUsesLastEventID(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
	id := env.createTaskOK(taskBody("", 2, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	sub := env.waitSubmitted(rt, 1, env.waitTimeout)[0]
	env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return rt.SSEConnections() >= 1
	})

	if !rt.PublishEvent(sub.SessionID, "message.delta", map[string]any{
		"turn_id": sub.Turn.ID, "delta": "before reconnect",
	}) {
		t.Fatal("PublishEvent before drop failed")
	}
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return len(progressEvents(taskEvents(t, env, id), "message.delta")) == 1
	})
	cursor := rt.LastEventID(sub.SessionID)
	if cursor == 0 {
		t.Fatal("fake runtime assigned no event id before drop")
	}
	beforeConns := rt.SSEConnections()
	rt.DropEventStreams(sub.SessionID)
	testutil.Eventually(t, env.waitTimeout, func() bool {
		if rt.SSEConnections() <= beforeConns {
			return false
		}
		ids := rt.SSEAfterIDs()
		return len(ids) > 0 && ids[len(ids)-1] == cursor
	})

	if !rt.PublishEvent(sub.SessionID, "tool.finished", map[string]any{
		"turn_id": sub.Turn.ID, "tool": "run_tests", "status": "ok",
	}) {
		t.Fatal("PublishEvent after reconnect failed")
	}
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return len(progressEvents(taskEvents(t, env, id), "tool.finished")) == 1
	})
	if !rt.CompleteTurn(sub.SessionID, sub.Turn.ID, "completed", "stop", "", "", "reconnected result") {
		t.Fatal("CompleteTurn failed")
	}
	task := env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Summary != "reconnected result" {
		t.Fatalf("task result = %+v", task.Result)
	}
	if len(rt.SubmittedTurns()) != 1 || len(rt.Sessions()) != 1 {
		t.Fatalf("reconnect duplicated runtime work: turns=%d sessions=%d",
			len(rt.SubmittedTurns()), len(rt.Sessions()))
	}
}

// TestE2ESSESilenceReconnectsWithoutFailing covers the 90s idle-stream rule
// in §8.4/§8.5: silence triggers reconnect + reconciliation, never failure.
func TestE2ESSESilenceReconnectsWithoutFailing(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.sseSilence = 60 * time.Millisecond
		o.fallbackPoll = 10 * time.Second
	})
	id := env.createTaskOK(taskBody("", 2, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	sub := env.waitSubmitted(rt, 1, env.waitTimeout)[0]
	env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return rt.SSEConnections() >= 1
	})
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return rt.SSEConnections() >= 2
	})
	if task := env.storeTask(id); task.State != domain.TaskRunning {
		t.Fatalf("idle SSE changed task state to %s, want running", task.State)
	}
	if !rt.CompleteTurn(sub.SessionID, sub.Turn.ID, "completed", "stop", "", "", "after silence") {
		t.Fatal("CompleteTurn failed")
	}
	task := env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Summary != "after silence" {
		t.Fatalf("task result = %+v", task.Result)
	}
}

// TestE2ESSEFallbackPollingWhenUnsupported verifies runtimes without SSE still
// work through the GetTurn polling fallback.
func TestE2ESSEFallbackPollingWhenUnsupported(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	rt.SetSSEUnsupported(true)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.fallbackPoll = 15 * time.Millisecond
	})
	id := env.createTaskOK(taskBody("", 2, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	sub := env.waitSubmitted(rt, 1, env.waitTimeout)[0]
	env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return rt.SSEConnections() >= 1
	})
	if !rt.CompleteTurn(sub.SessionID, sub.Turn.ID, "completed", "stop", "", "", "poll fallback result") {
		t.Fatal("CompleteTurn failed")
	}
	task := env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Summary != "poll fallback result" {
		t.Fatalf("task result = %+v", task.Result)
	}
	if len(rt.SubmittedTurns()) != 1 || len(env.attempts(id)) != 1 {
		t.Fatalf("polling fallback duplicated work: turns=%d attempts=%d",
			len(rt.SubmittedTurns()), len(env.attempts(id)))
	}
}

// TestE2ESSETruncatedReplayCatchesUpMessages covers §8.4 step 5: when a
// reconnect requests events older than the retention window, the dispatcher
// reconciles through GET /messages and still completes correctly.
func TestE2ESSETruncatedReplayCatchesUpMessages(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.fallbackPoll = 10 * time.Millisecond
		o.progressThrottle = time.Hour
	})
	id := env.createTaskOK(taskBody("", 2, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	sub := env.waitSubmitted(rt, 1, env.waitTimeout)[0]
	env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return rt.SSEConnections() >= 1
	})
	if !rt.PublishEvent(sub.SessionID, "message.delta", map[string]any{
		"turn_id": sub.Turn.ID, "delta": "cursor",
	}) {
		t.Fatal("PublishEvent cursor failed")
	}
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return len(progressEvents(taskEvents(t, env, id), "message.delta")) == 1
	})
	cursor := rt.LastEventID(sub.SessionID)

	rt.SetSSEPaused(true)
	rt.DropEventStreams(sub.SessionID)
	for i := 0; i < 300; i++ {
		if !rt.PublishEvent(sub.SessionID, "message.delta", map[string]any{
			"turn_id": sub.Turn.ID, "delta": fmt.Sprintf("burst-%d", i),
		}) {
			t.Fatalf("PublishEvent burst %d failed", i)
		}
	}
	if got := rt.LastEventID(sub.SessionID); got < cursor+300 {
		t.Fatalf("fake runtime event id = %d, want >= %d", got, cursor+300)
	}
	rt.SetSSEPaused(false)

	testutil.Eventually(t, env.waitTimeout, func() bool {
		return len(progressEvents(taskEvents(t, env, id), "messages_catchup")) == 1
	})
	catchups := progressEvents(taskEvents(t, env, id), "messages_catchup")
	if catchups[0]["reason"] != "sse_replay_truncated" || catchups[0]["messages"] == float64(0) {
		t.Fatalf("messages_catchup payload = %+v", catchups[0])
	}
	if !rt.CompleteTurn(sub.SessionID, sub.Turn.ID, "completed", "stop", "", "", "after truncation catch-up") {
		t.Fatal("CompleteTurn failed")
	}
	task := env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Summary != "after truncation catch-up" {
		t.Fatalf("task result = %+v", task.Result)
	}
}

// TestE2ESSEEnvelopeTurnFailure verifies SSE events that arrive as a nested
// {"type":...,"data":{...}} envelope (or bare SSE event with envelope data)
// still map to the right turn alias, error code and retry classification.
func TestE2ESSEEnvelopeTurnFailure(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt})
	id := env.createTaskOK(taskBody("", 3, "5s", "text"), map[string]string{"X-Fleet-Issuer": "ci"})
	sub := env.waitSubmitted(rt, 1, env.waitTimeout)[0]
	env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})
	testutil.Eventually(t, env.waitTimeout, func() bool {
		return rt.SSEConnections() >= 1
	})

	if !rt.PublishEvent(sub.SessionID, "", map[string]any{
		"type": "turn.failed",
		"data": map[string]any{
			"code": "tool_denied", "message": "policy denied the tool call",
		},
	}) {
		t.Fatal("PublishEvent envelope failed")
	}
	task := env.waitTask(id, env.waitTimeout, func(task domain.Task) bool {
		return task.State == domain.TaskFailed
	})
	if task.LastError == nil || task.LastError.Code != "tool_denied" || task.LastError.Retryable {
		t.Fatalf("task last_error = %+v, want non-retryable tool_denied", task.LastError)
	}
	attempts := env.attempts(id)
	if len(attempts) != 1 || attempts[0].State != domain.AttemptFailed ||
		attempts[0].Error == nil || attempts[0].Error.Code != "tool_denied" {
		t.Fatalf("attempts = %+v, want single failed tool_denied attempt", attempts)
	}
	if len(rt.SubmittedTurns()) != 1 {
		t.Fatalf("submitted turns = %d, want 1", len(rt.SubmittedTurns()))
	}
}
