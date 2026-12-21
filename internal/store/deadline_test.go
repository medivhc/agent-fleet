package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestListExpiredTasksAndExpireTask(t *testing.T) {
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
	activeTask := sampleTask("tsk_active", base)
	activeTask.Deadline = &activeDeadline
	if _, created, err := db.CreateTask(ctx, activeTask, domain.IdempotencyRecord{}); err != nil || !created {
		t.Fatalf("CreateTask active: created=%v err=%v", created, err)
	}
	queuedTask := sampleTask("tsk_queued", base.Add(time.Second))
	queuedTask.Deadline = &queuedDeadline
	if _, _, err := db.CreateTask(ctx, queuedTask, domain.IdempotencyRecord{}); err != nil {
		t.Fatalf("CreateTask queued: %v", err)
	}
	futureTask := sampleTask("tsk_future", base.Add(2*time.Second))
	futureTask.Deadline = &futureDeadline
	if _, _, err := db.CreateTask(ctx, futureTask, domain.IdempotencyRecord{}); err != nil {
		t.Fatalf("CreateTask future: %v", err)
	}

	attempt := domain.Attempt{
		ID: "att_active", TaskID: activeTask.ID, Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: string(activeTask.ID) + ":1",
		CreatedAt: base, UpdatedAt: base,
	}
	claim, err := db.ClaimTask(ctx, activeTask.ID, "node-a", attempt, "test", 30*time.Second, nil, base)
	if err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	claim.Attempt.RuntimeSessionID = "ses_active"
	if err := db.UpdateAttempt(ctx, claim.Attempt, domain.AttemptDispatching); err != nil {
		t.Fatalf("UpdateAttempt: %v", err)
	}

	expired, err := db.ListExpiredTasks(ctx, base.Add(5*time.Second), 100)
	if err != nil {
		t.Fatalf("ListExpiredTasks: %v", err)
	}
	if len(expired) != 1 || expired[0].ID != queuedTask.ID {
		t.Fatalf("expired at base+5s = %v", taskIDs(expired))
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
	if len(active) != 1 || active[0].ID != "att_active" || active[0].RuntimeSessionID != "ses_active" ||
		active[0].State != domain.AttemptFailed {
		t.Fatalf("expired active attempts = %+v", active)
	}
	storedAttempt, err := db.GetAttempt(ctx, "att_active")
	if err != nil {
		t.Fatalf("GetAttempt: %v", err)
	}
	if storedAttempt.State != domain.AttemptFailed || storedAttempt.FinishedAt == nil ||
		storedAttempt.Error == nil || storedAttempt.Error.Code != "deadline_exceeded" ||
		storedAttempt.Error.Retryable {
		t.Fatalf("stored attempt = %+v", storedAttempt)
	}

	events, _, err := db.ListTaskEvents(ctx, activeTask.ID, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	var failed *domain.TaskEvent
	for i := range events {
		if events[i].Type == domain.EventTaskFailed {
			failed = &events[i]
		}
	}
	if failed == nil {
		t.Fatalf("missing task.failed event: %+v", events)
	}
	var payload map[string]any
	if err := json.Unmarshal(failed.Payload, &payload); err != nil {
		t.Fatalf("decode task.failed payload: %v", err)
	}
	if payload["code"] != "deadline_exceeded" || payload["attempt_id"] != "att_active" {
		t.Fatalf("task.failed payload = %+v", payload)
	}

	if _, _, err := db.ExpireTask(ctx, activeTask.ID, at); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("second ExpireTask err = %v, want ErrConflict", err)
	}
	// A late worker/report must not resurrect or overwrite the expired attempt.
	if err := db.FinishAttempt(ctx, domain.Attempt{
		ID: "att_active", TaskID: activeTask.ID, State: domain.AttemptSucceeded,
	}, domain.TaskResult{Summary: "late result"}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("late FinishAttempt err = %v, want ErrConflict", err)
	}
	lateAttempt, err := db.GetAttempt(ctx, "att_active")
	if err != nil {
		t.Fatalf("GetAttempt late: %v", err)
	}
	if lateAttempt.State != domain.AttemptFailed || lateAttempt.Error == nil ||
		lateAttempt.Error.Code != "deadline_exceeded" || lateAttempt.Result != nil {
		t.Fatalf("late report overwrote expired attempt: %+v", lateAttempt)
	}
	lateTask, err := db.GetTask(ctx, activeTask.ID)
	if err != nil {
		t.Fatalf("GetTask late: %v", err)
	}
	if lateTask.State != domain.TaskFailed || lateTask.StateReason != "deadline_exceeded" {
		t.Fatalf("late report overwrote expired task: %+v", lateTask)
	}
	expired, err = db.ListExpiredTasks(ctx, at, 100)
	if err != nil {
		t.Fatalf("ListExpiredTasks at deadline: %v", err)
	}
	if len(expired) != 1 || expired[0].ID != queuedTask.ID {
		t.Fatalf("expired after active failure = %v, want only queued task", taskIDs(expired))
	}
}

func taskIDs(tasks []domain.Task) []domain.TaskID {
	out := make([]domain.TaskID, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, t.ID)
	}
	return out
}
