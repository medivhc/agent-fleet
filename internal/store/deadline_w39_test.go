package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestW39ListExpiredTasksAndExpireTask(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC()
	activeDeadline := base.Add(10 * time.Second)
	queuedDeadline := base.Add(5 * time.Second)
	futureDeadline := base.Add(time.Hour)

	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Endpoint: "http://node-a.internal:7419", Status: domain.NodeHealthy,
		MaxConcurrent: 4, Weight: 1, LastHeartbeat: base, RegisteredAt: base, UpdatedAt: base,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	activeTask := sampleTask("tsk_w39_active", base)
	activeTask.Deadline = &activeDeadline
	if _, created, err := db.CreateTask(ctx, activeTask, domain.IdempotencyRecord{}); err != nil || !created {
		t.Fatalf("CreateTask active: created=%v err=%v", created, err)
	}
	queuedTask := sampleTask("tsk_w39_queued", base.Add(time.Second))
	queuedTask.Deadline = &queuedDeadline
	if _, _, err := db.CreateTask(ctx, queuedTask, domain.IdempotencyRecord{}); err != nil {
		t.Fatalf("CreateTask queued: %v", err)
	}
	futureTask := sampleTask("tsk_w39_future", base.Add(2*time.Second))
	futureTask.Deadline = &futureDeadline
	if _, _, err := db.CreateTask(ctx, futureTask, domain.IdempotencyRecord{}); err != nil {
		t.Fatalf("CreateTask future: %v", err)
	}

	attempt := domain.Attempt{
		ID: "att_w39_active", TaskID: activeTask.ID, Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: string(activeTask.ID) + ":1",
		CreatedAt: base, UpdatedAt: base,
	}
	claim, err := db.ClaimTask(ctx, activeTask.ID, "node-a", attempt, "test", 30*time.Second, nil, base)
	if err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	claim.Attempt.RuntimeSessionID = "ses_w39_active"
	if err := db.UpdateAttempt(ctx, claim.Attempt, domain.AttemptDispatching); err != nil {
		t.Fatalf("UpdateAttempt: %v", err)
	}

	expired, err := db.ListExpiredTasks(ctx, base.Add(5*time.Second), 100)
	if err != nil {
		t.Fatalf("ListExpiredTasks: %v", err)
	}
	if len(expired) != 1 || expired[0].ID != queuedTask.ID {
		t.Fatalf("expired at base+5s = %v", w39TaskIDs(expired))
	}
	if _, _, err := db.ExpireTask(ctx, activeTask.ID, base.Add(9*time.Second)); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("ExpireTask before deadline err = %v, want ErrConflict", err)
	}

	at := base.Add(10 * time.Second)
	updated, active, err := db.ExpireTask(ctx, activeTask.ID, at)
	if err != nil {
		t.Fatalf("ExpireTask: %v", err)
	}
	if updated.State != domain.TaskFailed || updated.StateReason != "deadline_exceeded" ||
		updated.LastError == nil || updated.LastError.Code != "deadline_exceeded" ||
		updated.LastError.Retryable || updated.FinishedAt == nil || !updated.FinishedAt.Equal(at) ||
		updated.NextAttemptAt != nil || updated.LeaseOwner != "" || updated.LeaseUntil != nil {
		t.Fatalf("expired task = %+v", updated)
	}
	if len(active) != 1 || active[0].ID != "att_w39_active" || active[0].RuntimeSessionID != "ses_w39_active" ||
		active[0].State != domain.AttemptFailed {
		t.Fatalf("expired active attempts = %+v", active)
	}
	storedAttempt, err := db.GetAttempt(ctx, "att_w39_active")
	if err != nil {
		t.Fatalf("GetAttempt: %v", err)
	}
	if storedAttempt.State != domain.AttemptFailed || storedAttempt.FinishedAt == nil ||
		storedAttempt.Error == nil || storedAttempt.Error.Code != "deadline_exceeded" ||
		storedAttempt.Error.Retryable || storedAttempt.RuntimeSessionID != "ses_w39_active" {
		t.Fatalf("stored expired attempt = %+v err=%+v", storedAttempt, storedAttempt.Error)
	}

	events, _, err := db.ListTaskEvents(ctx, activeTask.ID, 0, 100)
	if err != nil {
		t.Fatalf("ListTaskEvents: %v", err)
	}
	var failedEvents []domain.TaskEvent
	for _, ev := range events {
		if ev.Type == domain.EventTaskFailed {
			failedEvents = append(failedEvents, ev)
		}
		if ev.Type == domain.EventTaskRetry {
			t.Fatalf("ExpireTask wrote task.retry: %+v", events)
		}
	}
	if len(failedEvents) != 1 {
		t.Fatalf("task.failed events = %d, want 1", len(failedEvents))
	}
	var payload map[string]any
	if err := json.Unmarshal(failedEvents[0].Payload, &payload); err != nil {
		t.Fatalf("decode task.failed payload: %v", err)
	}
	if payload["code"] != "deadline_exceeded" || payload["attempt_id"] != "att_w39_active" ||
		payload["state"] != string(domain.TaskFailed) {
		t.Fatalf("task.failed payload = %+v", payload)
	}

	if _, _, err := db.ExpireTask(ctx, activeTask.ID, at); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate ExpireTask err = %v, want ErrConflict", err)
	}
	if err := db.FinishAttempt(ctx, domain.Attempt{
		ID: "att_w39_active", TaskID: activeTask.ID, State: domain.AttemptSucceeded,
	}, domain.TaskResult{Status: domain.ResultSucceeded}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("late FinishAttempt err = %v, want ErrConflict", err)
	}
	lateTask, err := db.GetTask(ctx, activeTask.ID)
	if err != nil {
		t.Fatal(err)
	}
	if lateTask.State != domain.TaskFailed || lateTask.StateReason != "deadline_exceeded" {
		t.Fatalf("late report overwrote expired task: %+v", lateTask)
	}
	expired, err = db.ListExpiredTasks(ctx, at, 100)
	if err != nil {
		t.Fatalf("ListExpiredTasks at deadline: %v", err)
	}
	if len(expired) != 1 || expired[0].ID != queuedTask.ID {
		t.Fatalf("expired after active failure = %v, want only queued task", w39TaskIDs(expired))
	}
}

func TestW39ExpireRetryWaitAndQueuedTasks(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_100_000).UTC()
	deadline := base.Add(time.Second)
	task := sampleTask("tsk_w39_retry", base)
	task.Deadline = &deadline
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	for _, state := range []domain.TaskState{domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning, domain.TaskRetryWait} {
		cur, err := db.GetTask(ctx, task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.UpdateTask(ctx, task.ID, cur.Version, func(tt *domain.Task) error {
			tt.State = state
			return nil
		}); err != nil {
			t.Fatalf("transition to %s: %v", state, err)
		}
	}
	at := deadline.Add(time.Second)
	updated, active, err := db.ExpireTask(ctx, task.ID, at)
	if err != nil {
		t.Fatalf("ExpireTask retry_wait: %v", err)
	}
	if updated.State != domain.TaskFailed || updated.StateReason != "deadline_exceeded" || len(active) != 0 {
		t.Fatalf("expired retry_wait = %+v active=%+v", updated, active)
	}
}

func w39TaskIDs(tasks []domain.Task) []domain.TaskID {
	out := make([]domain.TaskID, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, t.ID)
	}
	return out
}
