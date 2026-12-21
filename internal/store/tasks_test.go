package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func sampleTask(id domain.TaskID, at time.Time) domain.Task {
	return domain.Task{
		ID:           id,
		RootID:       id,
		Issuer:       "tester",
		Source:       "api",
		Goal:         "fix the login endpoint",
		Acceptance:   "tests pass",
		Capabilities: domain.CapabilityRequest{Required: map[string]string{"os": "linux"}},
		Priority:     1,
		State:        domain.TaskQueued,
		MaxAttempts:  3,
		Timeout:      30 * time.Minute,
		ResultFormat: "text",
		Aggregation:  "none",
		Metadata:     map[string]string{"zone": "lan"},
		CreatedAt:    at,
		UpdatedAt:    at,
		Version:      1,
	}
}

func TestCreateTaskAndIdempotency(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	now := time.UnixMilli(1_700_000_000_000).UTC()
	rec := domain.IdempotencyRecord{
		Scope: "POST /v1/tasks:tester", Key: "key-1", RequestHash: "hash-1",
		Status: 201, CreatedAt: now, ExpiresAt: now.Add(time.Hour),
	}
	task := sampleTask("tsk_1", now)
	got, created, err := db.CreateTask(ctx, task, rec)
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if !created || got.ID != task.ID {
		t.Fatalf("created = %v, id = %s", created, got.ID)
	}

	events, last, err := db.ListTaskEvents(ctx, task.ID, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Type != domain.EventTaskCreated || events[0].Seq != 1 {
		t.Fatalf("events = %+v", events)
	}
	if last != 1 {
		t.Fatalf("last seq = %d", last)
	}

	stored, err := db.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Goal != task.Goal || stored.Timeout != task.Timeout || stored.MaxInfraFailures != domain.DefaultMaxInfraFailures || stored.InfraFailures != 0 {
		t.Fatalf("stored = %+v", stored)
	}
	if stored.Capabilities.Required["os"] != "linux" || stored.Metadata["zone"] != "lan" {
		t.Fatalf("json fields = %+v", stored)
	}

	// Same key + same hash replays the original task.
	replay := rec
	got2, created2, err := db.CreateTask(ctx, sampleTask("tsk_2", now.Add(time.Second)), replay)
	if err != nil {
		t.Fatal(err)
	}
	if created2 || got2.ID != task.ID {
		t.Fatalf("replay created=%v id=%s", created2, got2.ID)
	}

	// Same key + different hash conflicts.
	conflict := rec
	conflict.RequestHash = "hash-2"
	if _, _, err := db.CreateTask(ctx, sampleTask("tsk_3", now), conflict); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("conflict err = %v", err)
	}
}

func TestListTasksCursorAndFilters(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC()
	for i, id := range []domain.TaskID{"tsk_a", "tsk_b", "tsk_c"} {
		task := sampleTask(id, base.Add(time.Duration(i)*time.Second))
		if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
			t.Fatal(err)
		}
	}

	page, next, err := db.ListTasks(ctx, domain.TaskFilter{Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(page) != 2 || page[0].ID != "tsk_a" || page[1].ID != "tsk_b" {
		t.Fatalf("page = %v", ids(page))
	}
	if next != "tsk_b" {
		t.Fatalf("next = %q", next)
	}

	page, next, err = db.ListTasks(ctx, domain.TaskFilter{Limit: 2, After: next})
	if err != nil {
		t.Fatal(err)
	}
	if len(page) != 1 || page[0].ID != "tsk_c" || next != "" {
		t.Fatalf("page = %v next = %q", ids(page), next)
	}

	byIssuer, _, err := db.ListTasks(ctx, domain.TaskFilter{Issuer: "tester"})
	if err != nil {
		t.Fatal(err)
	}
	if len(byIssuer) != 3 {
		t.Fatalf("issuer filter = %v", ids(byIssuer))
	}

	if _, _, err := db.ListTasks(ctx, domain.TaskFilter{After: "missing"}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing cursor err = %v", err)
	}
}

func TestUpdateTaskVersionAndTransitions(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	task := sampleTask("tsk_1", now)
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}

	if err := db.UpdateTask(ctx, task.ID, 1, func(t *domain.Task) error {
		t.State = domain.TaskScheduled
		t.StateReason = "routed"
		return nil
	}); err != nil {
		t.Fatalf("UpdateTask: %v", err)
	}
	got, err := db.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != domain.TaskScheduled || got.Version != 2 {
		t.Fatalf("task = %s v%d", got.State, got.Version)
	}

	if err := db.UpdateTask(ctx, task.ID, 1, func(*domain.Task) error { return nil }); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("stale version err = %v", err)
	}
	if err := db.UpdateTask(ctx, task.ID, 2, func(t *domain.Task) error {
		t.State = domain.TaskRunning
		return nil
	}); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("illegal transition err = %v", err)
	}
	if err := db.UpdateTask(ctx, task.ID, 2, func(t *domain.Task) error {
		t.State = domain.TaskDispatching
		return nil
	}); err != nil {
		t.Fatalf("legal transition: %v", err)
	}
	if err := db.UpdateTask(ctx, "missing", 1, func(*domain.Task) error { return nil }); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing err = %v", err)
	}
}

func TestAttemptsAndEvents(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	task := sampleTask("tsk_1", now)
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
		LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	a := domain.Attempt{
		ID: "att_1", TaskID: task.ID, Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: "tsk_1:1",
		CreatedAt: now, UpdatedAt: now,
	}
	if err := db.CreateAttempt(ctx, a); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	attempts, err := db.ListAttempts(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 1 || attempts[0].NodeID != "node-a" {
		t.Fatalf("attempts = %+v", attempts)
	}

	a.State = domain.AttemptRunning
	if err := db.UpdateAttempt(ctx, a, domain.AttemptDispatching); err != nil {
		t.Fatalf("UpdateAttempt: %v", err)
	}
	attempts, _ = db.ListAttempts(ctx, task.ID)
	if attempts[0].State != domain.AttemptRunning {
		t.Fatalf("state = %s", attempts[0].State)
	}
	if err := db.UpdateAttempt(ctx, a, domain.AttemptDispatching); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("stale attempt err = %v", err)
	}

	seq2, err := db.AppendTaskEvent(ctx, domain.TaskEvent{
		TaskID: task.ID, Type: domain.EventTaskRouted, Payload: []byte(`{"node_id":"node-a"}`), CreatedAt: now,
	})
	if err != nil || seq2 != 2 {
		t.Fatalf("seq2 = %d err = %v", seq2, err)
	}
	seq3, err := db.AppendTaskEvent(ctx, domain.TaskEvent{
		TaskID: task.ID, Type: domain.EventTaskDispatched, CreatedAt: now,
	})
	if err != nil || seq3 != 3 {
		t.Fatalf("seq3 = %d err = %v", seq3, err)
	}

	events, last, err := db.ListTaskEvents(ctx, task.ID, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || last != 3 {
		t.Fatalf("events = %+v last = %d", events, last)
	}
}

func TestIdempotencyPutGet(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	rec := domain.IdempotencyRecord{
		Scope: "s", Key: "k", RequestHash: "h1", Status: 200,
		ResponseJSON: []byte(`{"ok":true}`), CreatedAt: now, ExpiresAt: now.Add(time.Hour),
	}
	if err := db.PutIdempotency(ctx, rec); err != nil {
		t.Fatal(err)
	}
	got, err := db.GetIdempotency(ctx, "s", "k")
	if err != nil {
		t.Fatal(err)
	}
	if got.RequestHash != "h1" || string(got.ResponseJSON) != `{"ok":true}` {
		t.Fatalf("record = %+v", got)
	}

	// A conflicting put must not overwrite the first response.
	rec.RequestHash = "h2"
	rec.ResponseJSON = []byte(`{"ok":false}`)
	if err := db.PutIdempotency(ctx, rec); err != nil {
		t.Fatal(err)
	}
	got, _ = db.GetIdempotency(ctx, "s", "k")
	if got.RequestHash != "h1" {
		t.Fatalf("record was overwritten: %+v", got)
	}
	if _, err := db.GetIdempotency(ctx, "s", "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing err = %v", err)
	}
}

func ids(tasks []domain.Task) []domain.TaskID {
	out := make([]domain.TaskID, len(tasks))
	for i, t := range tasks {
		out[i] = t.ID
	}
	return out
}

func TestCancelTaskTreeAndEvents(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	parent := sampleTask("tsk_parent", now)
	if _, _, err := db.CreateTask(ctx, parent, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	childID := domain.TaskID("tsk_child")
	child := sampleTask(childID, now.Add(time.Second))
	child.ParentID = &parent.ID
	child.RootID = parent.ID
	if _, _, err := db.CreateTask(ctx, child, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}

	n, err := db.CancelTask(ctx, parent.ID, "alice")
	if err != nil {
		t.Fatalf("CancelTask: %v", err)
	}
	if n != 2 {
		t.Fatalf("cancelled = %d, want 2", n)
	}
	for _, id := range []domain.TaskID{parent.ID, childID} {
		got, err := db.GetTask(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != domain.TaskCancelled {
			t.Fatalf("%s state = %s", id, got.State)
		}
	}
	events, _, err := db.ListTaskEvents(ctx, parent.ID, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	var cancelled bool
	for _, e := range events {
		if e.Type == domain.EventTaskCancelled {
			cancelled = true
		}
	}
	if !cancelled {
		t.Fatalf("missing task.cancelled event: %+v", events)
	}

	// A second cancel is idempotent and reports no changes.
	n, err = db.CancelTask(ctx, parent.ID, "alice")
	if err != nil || n != 0 {
		t.Fatalf("second cancel n=%d err=%v", n, err)
	}
	if _, err := db.CancelTask(ctx, "missing", "alice"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing cancel err = %v", err)
	}
}

func TestRetryTaskManual(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	task := sampleTask("tsk_1", now)
	task.Attempts = 3
	task.MaxAttempts = 3
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	msg := "provider exploded"
	if err := db.UpdateTask(ctx, task.ID, 1, func(t *domain.Task) error {
		t.State = domain.TaskFailed
		t.InfraFailures = 3
		t.LastError = &domain.TaskError{Code: "provider_error", Message: msg}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	got, err := db.RetryTask(ctx, task.ID, "bob")
	if err != nil {
		t.Fatalf("RetryTask: %v", err)
	}
	if got.State != domain.TaskQueued || got.MaxAttempts != 4 || got.InfraFailures != 0 || got.LastError != nil {
		t.Fatalf("retried task = %+v", got)
	}
	stored, err := db.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != domain.TaskQueued || stored.MaxAttempts != 4 || stored.InfraFailures != 0 || stored.LastError != nil {
		t.Fatalf("stored = %+v", stored)
	}

	events, _, err := db.ListTaskEvents(ctx, task.ID, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	types := make(map[string]bool)
	for _, e := range events {
		types[e.Type] = true
	}
	if !types[domain.EventTaskRetry] || !types[domain.EventTaskQueued] {
		t.Fatalf("missing retry events: %+v", events)
	}

	if _, err := db.RetryTask(ctx, task.ID, "bob"); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("retry queued err = %v", err)
	}
	if _, err := db.RetryTask(ctx, "missing", "bob"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("retry missing err = %v", err)
	}
}

func TestFinishAttemptExactlyOnce(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	task := sampleTask("tsk_1", now)
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
		LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: "att_1", TaskID: task.ID, Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: "tsk_1:1",
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	got, err := db.GetAttempt(ctx, "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if got.State != domain.AttemptDispatching {
		t.Fatalf("state = %s", got.State)
	}

	res := domain.TaskResult{Status: domain.ResultSucceeded, Summary: "ok"}
	if err := db.FinishAttempt(ctx, domain.Attempt{
		ID: "att_1", TaskID: task.ID, State: domain.AttemptSucceeded,
		Usage: domain.Usage{TotalTokens: 3}, RuntimeSessionID: "ses_1",
	}, res); err != nil {
		t.Fatalf("FinishAttempt: %v", err)
	}
	got, err = db.GetAttempt(ctx, "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if got.State != domain.AttemptSucceeded || got.Result == nil || got.Result.Summary != "ok" {
		t.Fatalf("finished attempt = %+v", got)
	}
	if got.FinishedAt == nil || got.Usage.TotalTokens != 3 {
		t.Fatalf("finished fields = %+v", got)
	}

	// The second terminal write loses the CAS and must not overwrite the result.
	if err := db.FinishAttempt(ctx, domain.Attempt{
		ID: "att_1", TaskID: task.ID, State: domain.AttemptFailed,
	}, domain.TaskResult{Status: domain.ResultFailed}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate err = %v", err)
	}
	got, _ = db.GetAttempt(ctx, "att_1")
	if got.State != domain.AttemptSucceeded {
		t.Fatalf("duplicate changed state to %s", got.State)
	}
}

func TestUpdateTaskWithEvent(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	task := sampleTask("tsk_1", now)
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}

	updated, err := db.UpdateTaskWithEvent(ctx, task.ID, 1, func(t *domain.Task) error {
		t.State = domain.TaskScheduled
		t.StateReason = "routed"
		return nil
	}, domain.TaskEvent{Type: domain.EventTaskRouted, Payload: []byte(`{"node_id":"node-a"}`), CreatedAt: now})
	if err != nil {
		t.Fatalf("UpdateTaskWithEvent: %v", err)
	}
	if updated.State != domain.TaskScheduled || updated.Version != 2 {
		t.Fatalf("updated = %+v", updated)
	}
	events, _, err := db.ListTaskEvents(ctx, task.ID, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[1].Type != domain.EventTaskRouted || events[1].Seq != 2 {
		t.Fatalf("events = %+v", events)
	}

	if _, err := db.UpdateTaskWithEvent(ctx, task.ID, 1, func(*domain.Task) error { return nil },
		domain.TaskEvent{Type: domain.EventTaskProgress}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("stale version err = %v", err)
	}
	if _, err := db.UpdateTaskWithEvent(ctx, task.ID, 2, func(t *domain.Task) error {
		t.State = domain.TaskSucceeded
		return nil
	}, domain.TaskEvent{Type: domain.EventTaskSucceeded}); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("illegal transition err = %v", err)
	}
}

func TestTaskMinRuntimeVersionRoundTrip(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	task := sampleTask("tsk_version", now)
	task.MinRuntimeVersion = "1.2.0"
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	got, err := db.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.MinRuntimeVersion != "1.2.0" {
		t.Fatalf("min_runtime_version = %q, want 1.2.0", got.MinRuntimeVersion)
	}
	if err := db.UpdateTask(ctx, task.ID, got.Version, func(tt *domain.Task) error {
		tt.MinRuntimeVersion = "1.3.0"
		return nil
	}); err != nil {
		t.Fatalf("UpdateTask: %v", err)
	}
	updated, err := db.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.MinRuntimeVersion != "1.3.0" {
		t.Fatalf("updated min_runtime_version = %q, want 1.3.0", updated.MinRuntimeVersion)
	}
	// Tasks without a floor keep the zero value after the migration default.
	plain := sampleTask("tsk_plain", now.Add(time.Second))
	if _, _, err := db.CreateTask(ctx, plain, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	storedPlain, err := db.GetTask(ctx, plain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if storedPlain.MinRuntimeVersion != "" {
		t.Fatalf("plain min_runtime_version = %q, want empty", storedPlain.MinRuntimeVersion)
	}
}
