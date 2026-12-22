package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

func TestW39ExpireDeadlinesFailsActiveTaskAndCancelsRuntime(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	now := time.Unix(1_700_000_000, 0).UTC()
	deadline := now.Add(time.Minute)

	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Endpoint: "http://node-a.internal:7419", Status: domain.NodeHealthy,
		MaxConcurrent: 4, Weight: 1, LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	const taskID = domain.TaskID("tsk_w39_deadline_active")
	if _, created, err := db.CreateTask(ctx, domain.Task{
		ID: taskID, RootID: taskID, Issuer: "ci", Source: "api", Goal: "expire active task",
		MaxAttempts: 3, MaxInfraFailures: 5, Timeout: time.Minute, Deadline: &deadline,
		ResultFormat: "text", Aggregation: "none", CreatedAt: now, UpdatedAt: now,
	}, domain.IdempotencyRecord{}); err != nil || !created {
		t.Fatalf("CreateTask created=%v err=%v", created, err)
	}
	attempt := domain.Attempt{
		ID: "att_w39_deadline_active", TaskID: taskID, Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: string(taskID) + ":1",
		RuntimeSessionID: "ses_w39_deadline", RuntimeTurnID: "turn_w39_deadline",
		DispatchAt: &now, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := db.ClaimTask(ctx, taskID, "node-a", attempt, "test", 30*time.Second, nil, now); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	disp := &cancelFakeDispatcher{}
	sched := New(Deps{
		Store: db, Dispatcher: disp,
		Options: Options{CancelTimeout: time.Second},
	}).(*scheduler)

	expiredAt := deadline.Add(time.Second)
	sched.expireDeadlines(ctx, expiredAt)

	task, err := db.GetTask(ctx, taskID)
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if task.State != domain.TaskFailed || task.StateReason != "deadline_exceeded" ||
		task.LastError == nil || task.LastError.Code != "deadline_exceeded" ||
		task.LastError.Retryable || task.FinishedAt == nil || !task.FinishedAt.Equal(expiredAt) {
		t.Fatalf("expired task = %+v last_error=%+v", task, task.LastError)
	}
	gotAttempt, err := db.GetAttempt(ctx, attempt.ID)
	if err != nil {
		t.Fatalf("GetAttempt: %v", err)
	}
	if gotAttempt.State != domain.AttemptFailed || gotAttempt.Error == nil ||
		gotAttempt.Error.Code != "deadline_exceeded" || gotAttempt.FinishedAt == nil {
		t.Fatalf("expired attempt = %+v", gotAttempt)
	}

	testutil.Eventually(t, 2*time.Second, func() bool {
		return len(disp.cancelCalls()) == 1
	})
	calls := disp.cancelCalls()
	if calls[0].ID != attempt.ID || calls[0].RuntimeSessionID != "ses_w39_deadline" ||
		calls[0].TaskID != taskID {
		t.Fatalf("cancel call = %+v", calls[0])
	}

	events, types := taskEventTypes(t, db, taskID)
	var failed int
	for _, ev := range events {
		if ev.Type == domain.EventTaskFailed {
			failed++
		}
		if ev.Type == domain.EventTaskRetry {
			t.Fatalf("deadline expiry wrote task.retry: %v", types)
		}
	}
	if failed != 1 {
		t.Fatalf("task.failed events = %d, want 1 (%v)", failed, types)
	}

	// A repeated sweep must not append another failure or cancel the runtime again.
	sched.expireDeadlines(ctx, expiredAt.Add(time.Minute))
	sched.expireDeadlines(ctx, expiredAt.Add(2*time.Minute))
	if got := len(disp.cancelCalls()); got != 1 {
		t.Fatalf("cancel calls after repeated sweeps = %d, want 1", got)
	}
	_, typesAfter := taskEventTypes(t, db, taskID)
	if w39CountEvent(typesAfter, domain.EventTaskFailed) != 1 {
		t.Fatalf("events after repeated sweeps = %v", typesAfter)
	}
}

func TestW39ExpireDeadlinesFailsQueuedTaskWithoutCancel(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	now := time.Unix(1_700_000_100, 0).UTC()
	deadline := now.Add(time.Second)
	const taskID = domain.TaskID("tsk_w39_deadline_queued")
	if _, created, err := db.CreateTask(ctx, domain.Task{
		ID: taskID, RootID: taskID, Issuer: "ci", Source: "api", Goal: "queued expire",
		MaxAttempts: 3, MaxInfraFailures: 5, Timeout: time.Minute, Deadline: &deadline,
		ResultFormat: "text", Aggregation: "none", CreatedAt: now, UpdatedAt: now,
	}, domain.IdempotencyRecord{}); err != nil || !created {
		t.Fatalf("CreateTask created=%v err=%v", created, err)
	}
	disp := &cancelFakeDispatcher{}
	sched := New(Deps{Store: db, Dispatcher: disp}).(*scheduler)
	sched.expireDeadlines(ctx, deadline)

	task, err := db.GetTask(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if task.State != domain.TaskFailed || task.LastError == nil ||
		task.LastError.Code != "deadline_exceeded" || task.Attempts != 0 {
		t.Fatalf("queued expired task = %+v last_error=%+v", task, task.LastError)
	}
	if calls := disp.cancelCalls(); len(calls) != 0 {
		t.Fatalf("queued expiry cancelled runtime: %+v", calls)
	}
	attempts, err := db.ListAttempts(ctx, taskID)
	if err != nil || len(attempts) != 0 {
		t.Fatalf("queued expiry attempts = %+v err=%v", attempts, err)
	}
}

func w39CountEvent(types []string, want string) int {
	n := 0
	for _, typ := range types {
		if typ == want {
			n++
		}
	}
	return n
}
