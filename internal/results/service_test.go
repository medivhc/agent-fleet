package results_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

type fixedRand float64

func (r fixedRand) Float64() float64 { return float64(r) }

func newService(t *testing.T, db storeDB, clock *testutil.FakeClock, jitter float64) *results.Service {
	t.Helper()
	return results.New(results.Deps{
		Store:       db,
		Clock:       clock,
		Rand:        fixedRand(0.5),
		BaseBackoff: 10 * time.Second,
		MaxBackoff:  time.Minute,
		Jitter:      jitter,
	})
}

type storeDB = store.Store

func baseTask(id domain.TaskID, parent *domain.TaskID, aggregation string, at time.Time) domain.Task {
	task := domain.Task{
		ID:           id,
		RootID:       id,
		Issuer:       "tester",
		Source:       "api",
		Goal:         "do the thing",
		State:        domain.TaskQueued,
		MaxAttempts:  3,
		ResultFormat: "text",
		Aggregation:  aggregation,
		Metadata:     map[string]string{},
		CreatedAt:    at,
		UpdatedAt:    at,
		Version:      1,
	}
	if parent != nil {
		task.ParentID = parent
		task.RootID = *parent
	}
	return task
}

func runningTask(t *testing.T, db storeDB, id domain.TaskID, parent *domain.TaskID, aggregation string, at time.Time) domain.Task {
	t.Helper()
	ctx := context.Background()
	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
		LastHeartbeat: at, RegisteredAt: at, UpdatedAt: at,
	}); err != nil {
		t.Fatal(err)
	}
	task := baseTask(id, parent, aggregation, at)
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	for _, state := range []domain.TaskState{domain.TaskScheduled, domain.TaskDispatching} {
		cur, err := db.GetTask(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.UpdateTask(ctx, id, cur.Version, func(tt *domain.Task) error {
			tt.State = state
			if state == domain.TaskDispatching {
				tt.Attempts = 1
				tt.AssignedNode = nodePtr("node-a")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: domain.AttemptID("att_" + string(id)), TaskID: id, Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: string(id) + ":1",
		CreatedAt: at, UpdatedAt: at,
	}); err != nil {
		t.Fatal(err)
	}
	task, err := db.GetTask(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return task
}

func nodePtr(id domain.NodeID) *domain.NodeID { return &id }

func TestReportSuccessAggregatesResult(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	db := testutil.NewDB(t)
	clock := testutil.NewFakeClock(now)
	svc := newService(t, db, clock, 0)
	task := runningTask(t, db, "tsk_1", nil, "none", now)

	updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
		AttemptID: "att_tsk_1",
		State:     domain.AttemptSucceeded,
		Result:    domain.TaskResult{Summary: "done", Output: []byte(`{"ok":true}`)},
		Usage:     domain.Usage{PromptTokens: 7, CompletionTokens: 3, TotalTokens: 10},
		SessionID: "ses_1",
		TurnID:    "turn_1",
	})
	if err != nil {
		t.Fatalf("ReportAttempt: %v", err)
	}
	if updated.State != domain.TaskSucceeded {
		t.Fatalf("state = %s", updated.State)
	}
	if updated.Result == nil || updated.Result.Summary != "done" || updated.Result.Status != domain.ResultSucceeded {
		t.Fatalf("result = %+v", updated.Result)
	}
	if updated.UsageWinning.TotalTokens != 10 || updated.UsageTotal.TotalTokens != 10 {
		t.Fatalf("usage winning=%+v total=%+v", updated.UsageWinning, updated.UsageTotal)
	}
	if updated.FinishedAt == nil {
		t.Fatalf("finished_at not set")
	}
	attempts, err := db.ListAttempts(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if attempts[0].State != domain.AttemptSucceeded || attempts[0].Result == nil {
		t.Fatalf("attempt = %+v", attempts[0])
	}

	events, _, _ := db.ListTaskEvents(ctx, task.ID, 0, 50)
	if !hasEvent(events, domain.EventTaskSucceeded) || !hasEvent(events, domain.EventTaskRunning) {
		t.Fatalf("events = %+v", eventTypes(events))
	}

	// Replaying the same terminal report is an idempotent no-op.
	before := updated.Version
	replayed, err := svc.ReportAttempt(ctx, task.ID, results.Report{
		AttemptID: "att_tsk_1", State: domain.AttemptSucceeded,
	})
	if !errors.Is(err, results.ErrAlreadyFinished) {
		t.Fatalf("replay err = %v", err)
	}
	if replayed.Version != before || replayed.State != domain.TaskSucceeded {
		t.Fatalf("replay changed task: %+v", replayed)
	}
}

func TestReportFailureSchedulesRetryOnce(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	db := testutil.NewDB(t)
	clock := testutil.NewFakeClock(now)
	svc := newService(t, db, clock, 0)
	task := runningTask(t, db, "tsk_2", nil, "none", now)

	rep := results.Report{
		AttemptID: "att_tsk_2",
		State:     domain.AttemptFailed,
		Error: &domain.TaskError{
			Code: "provider_error", Message: "provider exploded", Retryable: true,
		},
		Usage: domain.Usage{TotalTokens: 4},
	}
	updated, err := svc.ReportAttempt(ctx, task.ID, rep)
	if err != nil {
		t.Fatalf("ReportAttempt: %v", err)
	}
	if updated.State != domain.TaskRetryWait {
		t.Fatalf("state = %s", updated.State)
	}
	if updated.NextAttemptAt == nil || !updated.NextAttemptAt.Equal(now.Add(10*time.Second)) {
		t.Fatalf("next_attempt_at = %v", updated.NextAttemptAt)
	}
	if updated.LastError == nil || updated.LastError.Code != "provider_error" {
		t.Fatalf("last error = %+v", updated.LastError)
	}
	if updated.UsageTotal.TotalTokens != 4 || updated.UsageWinning.TotalTokens != 4 {
		t.Fatalf("usage total=%+v winning=%+v, want both 4 tokens",
			updated.UsageTotal, updated.UsageWinning)
	}

	// A duplicate report must not schedule a second retry or move the version.
	before := updated.Version
	again, err := svc.ReportAttempt(ctx, task.ID, rep)
	if !errors.Is(err, results.ErrAlreadyFinished) {
		t.Fatalf("duplicate err = %v", err)
	}
	if again.Version != before || again.State != domain.TaskRetryWait {
		t.Fatalf("duplicate changed task: %+v", again)
	}

	if n, err := svc.PromoteDueRetries(ctx, 10); err != nil || n != 0 {
		t.Fatalf("early promote n=%d err=%v", n, err)
	}
	clock.Advance(10 * time.Second)
	if n, err := svc.PromoteDueRetries(ctx, 10); err != nil || n != 1 {
		t.Fatalf("due promote n=%d err=%v", n, err)
	}
	promoted, err := db.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if promoted.State != domain.TaskQueued || promoted.NextAttemptAt != nil {
		t.Fatalf("promoted = %+v", promoted)
	}
	if n, err := svc.PromoteDueRetries(ctx, 10); err != nil || n != 0 {
		t.Fatalf("second promote n=%d err=%v", n, err)
	}
}

func TestTaskUsageTotalsAndWinningAcrossAttempts(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	u1 := domain.Usage{PromptTokens: 2, CompletionTokens: 3, TotalTokens: 5, CostUSD: 0.125}
	u2 := domain.Usage{PromptTokens: 7, CompletionTokens: 3, TotalTokens: 10, CostUSD: 0.25}
	wantTotal := domain.Usage{PromptTokens: 9, CompletionTokens: 6, TotalTokens: 15, CostUSD: 0.375}

	// startAttempt2 advances a promoted retry_wait task to scheduled and inserts
	// attempt 2 so the second report exercises the real multi-attempt path.
	startAttempt2 := func(t *testing.T, db storeDB, clock *testutil.FakeClock, svc *results.Service, taskID domain.TaskID) {
		t.Helper()
		clock.Advance(10 * time.Second)
		if n, err := svc.PromoteDueRetries(ctx, 10); err != nil || n != 1 {
			t.Fatalf("PromoteDueRetries n=%d err=%v", n, err)
		}
		updateStoredTask(t, db, taskID, func(tt *domain.Task) {
			tt.State = domain.TaskScheduled
			tt.Attempts = 2
			tt.AssignedNode = nodePtr("node-a")
		})
		if err := db.CreateAttempt(ctx, domain.Attempt{
			ID: "att_second", TaskID: taskID, Number: 2, NodeID: "node-a",
			State: domain.AttemptDispatching, IdempotencyKey: string(taskID) + ":2",
			CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatalf("CreateAttempt 2: %v", err)
		}
	}

	t.Run("success after failed retry", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_usage_ok", nil, "none", now)

		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_usage_ok", State: domain.AttemptFailed,
			Error: &domain.TaskError{Code: "provider_overloaded", Message: "busy", Retryable: true},
			Usage: u1,
		})
		if err != nil {
			t.Fatalf("ReportAttempt 1: %v", err)
		}
		if updated.State != domain.TaskRetryWait || updated.UsageTotal != u1 || updated.UsageWinning != u1 {
			t.Fatalf("retry_wait usage total=%+v winning=%+v state=%s",
				updated.UsageTotal, updated.UsageWinning, updated.State)
		}

		startAttempt2(t, db, clock, svc, task.ID)
		updated, err = svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_second", State: domain.AttemptSucceeded,
			Result: domain.TaskResult{Summary: "done", Output: []byte(`{"ok":true}`)},
			Usage:  u2,
		})
		if err != nil {
			t.Fatalf("ReportAttempt 2: %v", err)
		}
		if updated.State != domain.TaskSucceeded || updated.UsageTotal != wantTotal ||
			updated.UsageWinning != u2 || updated.Result == nil || updated.Result.Usage != u2 {
			t.Fatalf("succeeded usage total=%+v winning=%+v result=%+v state=%s",
				updated.UsageTotal, updated.UsageWinning, updated.Result, updated.State)
		}
	})

	t.Run("exhausted failures use last attempt as winning", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_usage_fail", nil, "none", now)
		updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
			tt.MaxAttempts = 2
		})

		if _, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_usage_fail", State: domain.AttemptFailed,
			Error: &domain.TaskError{Code: "provider_overloaded", Message: "busy", Retryable: true},
			Usage: u1,
		}); err != nil {
			t.Fatalf("ReportAttempt 1: %v", err)
		}
		startAttempt2(t, db, clock, svc, task.ID)
		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_second", State: domain.AttemptFailed,
			Error: &domain.TaskError{Code: "provider_overloaded", Message: "busy", Retryable: true},
			Usage: u2,
		})
		if err != nil {
			t.Fatalf("ReportAttempt 2: %v", err)
		}
		if updated.State != domain.TaskFailed || updated.UsageTotal != wantTotal ||
			updated.UsageWinning != u2 || updated.Result == nil || updated.Result.Usage != u2 {
			t.Fatalf("failed usage total=%+v winning=%+v result=%+v state=%s",
				updated.UsageTotal, updated.UsageWinning, updated.Result, updated.State)
		}
	})

	t.Run("awaiting human failure exposes winning usage", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_usage_human", nil, "none", now)
		updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
			tt.MaxAttempts = 1
			tt.Metadata = map[string]string{"on_exhausted": "human"}
		})
		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_usage_human", State: domain.AttemptFailed,
			Error: &domain.TaskError{Code: "provider_overloaded", Message: "busy", Retryable: true},
			Usage: u1,
		})
		if err != nil {
			t.Fatalf("ReportAttempt: %v", err)
		}
		if updated.State != domain.TaskAwaitingHuman || updated.UsageTotal != u1 ||
			updated.UsageWinning != u1 || updated.Result == nil || updated.Result.Usage != u1 {
			t.Fatalf("awaiting usage total=%+v winning=%+v result=%+v state=%s",
				updated.UsageTotal, updated.UsageWinning, updated.Result, updated.State)
		}
	})
}

func TestReportFailureExhausted(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	for _, tc := range []struct {
		name       string
		metadata   map[string]string
		wantState  domain.TaskState
		wantCode   string
		maxAttempt int
	}{
		{"failed", nil, domain.TaskFailed, "attempts_exhausted", 1},
		{"awaiting human", map[string]string{"on_exhausted": "human"}, domain.TaskAwaitingHuman, "attempts_exhausted", 1},
		{"non retryable", nil, domain.TaskFailed, "tool_error", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testutil.NewDB(t)
			clock := testutil.NewFakeClock(now)
			svc := newService(t, db, clock, 0)
			task := runningTask(t, db, "tsk_3", nil, "none", now)
			if tc.metadata != nil {
				if err := db.UpdateTask(ctx, task.ID, task.Version, func(tt *domain.Task) error {
					tt.Metadata = tc.metadata
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			if tc.maxAttempt != 3 {
				cur, _ := db.GetTask(ctx, task.ID)
				if err := db.UpdateTask(ctx, task.ID, cur.Version, func(tt *domain.Task) error {
					tt.MaxAttempts = tc.maxAttempt
					tt.Attempts = tc.maxAttempt
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			retryable := tc.name != "non retryable"
			updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
				AttemptID: "att_tsk_3",
				State:     domain.AttemptFailed,
				Error: &domain.TaskError{
					Code: tc.wantCode, Message: "boom", Retryable: retryable,
				},
			})
			if err != nil {
				t.Fatalf("ReportAttempt: %v", err)
			}
			if updated.State != tc.wantState {
				t.Fatalf("state = %s, want %s", updated.State, tc.wantState)
			}
			if tc.wantCode == "attempts_exhausted" {
				if updated.LastError == nil || updated.LastError.Code != "attempts_exhausted" || updated.LastError.Retryable {
					t.Fatalf("last error = %+v", updated.LastError)
				}
			}
		})
	}
}

func updateStoredTask(t *testing.T, db storeDB, id domain.TaskID, fn func(*domain.Task)) {
	t.Helper()
	cur, err := db.GetTask(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateTask(context.Background(), id, cur.Version, func(task *domain.Task) error {
		fn(task)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestReportInfraFailureBudgetAndRetryRoutingState(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()

	t.Run("infra failure increments budget and clears dead session", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_infra", nil, "none", now)
		updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
			tt.MaxAttempts = 5
			tt.MaxInfraFailures = 3
			tt.RuntimeSessionID = "ses_old"
			tt.RuntimeTurnID = "turn_old"
		})
		rep := results.Report{
			AttemptID: "att_tsk_infra", State: domain.AttemptFailed,
			Error: &domain.TaskError{Code: "node_unreachable", Message: "connection refused", Retryable: true},
		}
		updated, err := svc.ReportAttempt(ctx, task.ID, rep)
		if err != nil {
			t.Fatalf("ReportAttempt: %v", err)
		}
		if updated.State != domain.TaskRetryWait || updated.InfraFailures != 1 {
			t.Fatalf("state=%s infra_failures=%d", updated.State, updated.InfraFailures)
		}
		if updated.RuntimeSessionID != "" || updated.RuntimeTurnID != "" {
			t.Fatalf("dead session retained: session=%q turn=%q", updated.RuntimeSessionID, updated.RuntimeTurnID)
		}
		if updated.LastError == nil || updated.LastError.NodeID != "node-a" {
			t.Fatalf("last error = %+v", updated.LastError)
		}
		// A duplicate terminal report must not consume a second infra budget.
		if _, err := svc.ReportAttempt(ctx, task.ID, rep); !errors.Is(err, results.ErrAlreadyFinished) {
			t.Fatalf("duplicate err = %v", err)
		}
		stored, err := db.GetTask(ctx, task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if stored.InfraFailures != 1 {
			t.Fatalf("duplicate incremented infra_failures to %d", stored.InfraFailures)
		}
	})

	t.Run("session_not_found clears session without infra count", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_sess", nil, "none", now)
		updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
			tt.MaxAttempts = 5
			tt.RuntimeSessionID = "ses_gone"
			tt.RuntimeTurnID = "turn_gone"
		})
		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_sess", State: domain.AttemptLost,
			Error: &domain.TaskError{Code: "session_not_found", Message: "404", Retryable: true},
		})
		if err != nil {
			t.Fatalf("ReportAttempt: %v", err)
		}
		if updated.State != domain.TaskRetryWait || updated.InfraFailures != 0 {
			t.Fatalf("state=%s infra_failures=%d", updated.State, updated.InfraFailures)
		}
		if updated.RuntimeSessionID != "" || updated.RuntimeTurnID != "" {
			t.Fatalf("session retained: %q/%q", updated.RuntimeSessionID, updated.RuntimeTurnID)
		}
	})

	t.Run("business failure keeps session and skips infra budget", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_biz", nil, "none", now)
		updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
			tt.MaxAttempts = 5
			tt.RuntimeSessionID = "ses_live"
			tt.RuntimeTurnID = "turn_live"
		})
		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_biz", State: domain.AttemptFailed,
			Error: &domain.TaskError{Code: "provider_overloaded", Message: "busy", Retryable: true},
		})
		if err != nil {
			t.Fatalf("ReportAttempt: %v", err)
		}
		if updated.State != domain.TaskRetryWait || updated.InfraFailures != 0 {
			t.Fatalf("state=%s infra_failures=%d", updated.State, updated.InfraFailures)
		}
		if updated.RuntimeSessionID != "ses_live" || updated.RuntimeTurnID != "turn_live" {
			t.Fatalf("session cleared: %q/%q", updated.RuntimeSessionID, updated.RuntimeTurnID)
		}
	})

	t.Run("infra budget exhaustion fails infra_exhausted", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_exhaust", nil, "none", now)
		updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
			tt.MaxAttempts = 10
			tt.MaxInfraFailures = 2
			tt.InfraFailures = 1
		})
		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_exhaust", State: domain.AttemptFailed,
			Error: &domain.TaskError{Code: "unavailable", Message: "503", Retryable: true},
		})
		if err != nil {
			t.Fatalf("ReportAttempt: %v", err)
		}
		if updated.State != domain.TaskFailed || updated.InfraFailures != 2 {
			t.Fatalf("state=%s infra_failures=%d", updated.State, updated.InfraFailures)
		}
		if updated.LastError == nil || updated.LastError.Code != "infra_exhausted" ||
			updated.LastError.Retryable || updated.NextAttemptAt != nil {
			t.Fatalf("last error=%+v next=%v", updated.LastError, updated.NextAttemptAt)
		}
	})

	t.Run("infra exhaustion honors on_exhausted human and manual retry resets", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_human", nil, "none", now)
		updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
			tt.MaxAttempts = 10
			tt.MaxInfraFailures = 1
			tt.Metadata = map[string]string{"on_exhausted": "human"}
		})
		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_human", State: domain.AttemptFailed,
			Error: &domain.TaskError{Code: "rate_limited", Message: "429", Retryable: true},
		})
		if err != nil {
			t.Fatalf("ReportAttempt: %v", err)
		}
		if updated.State != domain.TaskAwaitingHuman || updated.InfraFailures != 1 ||
			updated.LastError == nil || updated.LastError.Code != "infra_exhausted" {
			t.Fatalf("awaiting task = state=%s infra=%d err=%+v", updated.State, updated.InfraFailures, updated.LastError)
		}
		retried, err := db.RetryTask(ctx, task.ID, "tester")
		if err != nil {
			t.Fatalf("RetryTask: %v", err)
		}
		if retried.State != domain.TaskQueued || retried.InfraFailures != 0 {
			t.Fatalf("manual retry = state=%s infra=%d", retried.State, retried.InfraFailures)
		}
	})

	t.Run("attempts exhaustion persists the infra count", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_attempts", nil, "none", now)
		updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
			tt.MaxAttempts = 1
			tt.MaxInfraFailures = 5
		})
		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_attempts", State: domain.AttemptFailed,
			Error: &domain.TaskError{Code: "internal_error", Message: "500", Retryable: true},
		})
		if err != nil {
			t.Fatalf("ReportAttempt: %v", err)
		}
		if updated.State != domain.TaskFailed || updated.InfraFailures != 1 ||
			updated.LastError == nil || updated.LastError.Code != "attempts_exhausted" {
			t.Fatalf("task = state=%s infra=%d err=%+v", updated.State, updated.InfraFailures, updated.LastError)
		}
	})
}

func TestReportAttemptAfterDeadlineFailsWithoutRetry(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()

	for _, tc := range []struct {
		name  string
		state domain.AttemptState
		err   *domain.TaskError
	}{
		{
			name:  "retryable failure becomes deadline_exceeded",
			state: domain.AttemptFailed,
			err:   &domain.TaskError{Code: "provider_error", Message: "boom", Retryable: true},
		},
		{
			name:  "late success still fails at deadline",
			state: domain.AttemptSucceeded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testutil.NewDB(t)
			clock := testutil.NewFakeClock(now)
			svc := newService(t, db, clock, 0)
			id := domain.TaskID("tsk_deadline_" + tc.state)
			task := runningTask(t, db, id, nil, "none", now)
			deadline := now.Add(-time.Second)
			updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
				tt.Deadline = &deadline
				tt.MaxAttempts = 5
				tt.Metadata = map[string]string{"on_exhausted": "human"}
			})
			updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
				AttemptID: domain.AttemptID("att_" + string(id)),
				State:     tc.state,
				Error:     tc.err,
				Result:    domain.TaskResult{Summary: "late"},
			})
			if err != nil {
				t.Fatalf("ReportAttempt: %v", err)
			}
			if updated.State != domain.TaskFailed || updated.LastError == nil ||
				updated.LastError.Code != "deadline_exceeded" || updated.LastError.Retryable ||
				updated.NextAttemptAt != nil || updated.InfraFailures != 0 ||
				updated.FinishedAt == nil || !updated.FinishedAt.Equal(now) {
				t.Fatalf("deadline task = %+v last_error=%+v", updated, updated.LastError)
			}
			events, _, err := db.ListTaskEvents(ctx, task.ID, 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			if hasEvent(events, domain.EventTaskRetry) || !hasEvent(events, domain.EventTaskFailed) {
				t.Fatalf("events = %v, want task.failed without task.retry", eventTypes(events))
			}
		})
	}
}

func TestParentAggregationAllSuccess(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	db := testutil.NewDB(t)
	clock := testutil.NewFakeClock(now)
	svc := newService(t, db, clock, 0)

	parent := runningTask(t, db, "tsk_p", nil, "all_success", now)
	parentID := parent.ID
	child := runningTask(t, db, "tsk_c", &parentID, "none", now)

	updated, err := svc.ReportAttempt(ctx, parent.ID, results.Report{
		AttemptID: "att_tsk_p", State: domain.AttemptSucceeded,
		Result: domain.TaskResult{Summary: "parent done"},
	})
	if err != nil {
		t.Fatalf("parent report: %v", err)
	}
	if updated.State != domain.TaskAggregating {
		t.Fatalf("parent state = %s, want aggregating", updated.State)
	}

	updated, err = svc.ReportAttempt(ctx, child.ID, results.Report{
		AttemptID: "att_tsk_c", State: domain.AttemptSucceeded,
		Result: domain.TaskResult{Summary: "child done"},
	})
	if err != nil {
		t.Fatalf("child report: %v", err)
	}
	if updated.State != domain.TaskSucceeded {
		t.Fatalf("child state = %s", updated.State)
	}
	parent, err = db.GetTask(ctx, parentID)
	if err != nil {
		t.Fatal(err)
	}
	if parent.State != domain.TaskSucceeded {
		t.Fatalf("parent state = %s, want succeeded", parent.State)
	}
	if parent.Result == nil || len(parent.Result.Children) != 1 || parent.Result.Children[0].TaskID != child.ID {
		t.Fatalf("parent result children = %+v", parent.Result)
	}
}

func TestBackoff(t *testing.T) {
	base := 10 * time.Second
	max := time.Minute
	if got := results.Backoff(1, base, max, 0, fixedRand(0.9)); got != base {
		t.Fatalf("attempt 1 = %v", got)
	}
	if got := results.Backoff(2, base, max, 0, fixedRand(0.9)); got != 20*time.Second {
		t.Fatalf("attempt 2 = %v", got)
	}
	if got := results.Backoff(10, base, max, 0, fixedRand(0.9)); got != max {
		t.Fatalf("capped = %v", got)
	}
	if got := results.Backoff(1, base, max, 1, fixedRand(0.5)); got != 5*time.Second {
		t.Fatalf("full jitter = %v", got)
	}
}

func hasEvent(events []domain.TaskEvent, typ string) bool {
	for _, e := range events {
		if e.Type == typ {
			return true
		}
	}
	return false
}

func eventTypes(events []domain.TaskEvent) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		out = append(out, e.Type)
	}
	return out
}

func TestParentAggregationChildFailure(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	db := testutil.NewDB(t)
	clock := testutil.NewFakeClock(now)
	svc := newService(t, db, clock, 0)

	parent := runningTask(t, db, "tsk_p2", nil, "all_success", now)
	parentID := parent.ID
	child := runningTask(t, db, "tsk_c2", &parentID, "none", now)

	if _, err := svc.ReportAttempt(ctx, parent.ID, results.Report{
		AttemptID: "att_tsk_p2", State: domain.AttemptSucceeded,
		Result: domain.TaskResult{Summary: "parent done"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ReportAttempt(ctx, child.ID, results.Report{
		AttemptID: "att_tsk_c2", State: domain.AttemptFailed,
		Error: &domain.TaskError{Code: "tool_error", Message: "child broke", Retryable: false},
	}); err != nil {
		t.Fatal(err)
	}
	parent, err := db.GetTask(ctx, parentID)
	if err != nil {
		t.Fatal(err)
	}
	if parent.State != domain.TaskFailed {
		t.Fatalf("parent state = %s, want failed", parent.State)
	}
	if parent.LastError == nil || parent.LastError.Code != "child_failed" {
		t.Fatalf("parent error = %+v", parent.LastError)
	}
	if parent.Result == nil || len(parent.Result.Children) != 1 || parent.Result.Children[0].Status != domain.TaskFailed {
		t.Fatalf("parent children = %+v", parent.Result)
	}
}

func TestPromoteRetriesConcurrentSingleWinner(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	db := testutil.NewDB(t)
	clock := testutil.NewFakeClock(now)
	svc := newService(t, db, clock, 0)
	task := runningTask(t, db, "tsk_race", nil, "none", now)

	if _, err := svc.ReportAttempt(ctx, task.ID, results.Report{
		AttemptID: "att_tsk_race", State: domain.AttemptFailed,
		Error: &domain.TaskError{Code: "provider_error", Message: "boom", Retryable: true},
	}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(10 * time.Second)

	var wg sync.WaitGroup
	resultsCh := make(chan int, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, err := svc.PromoteDueRetries(ctx, 10)
			if err != nil {
				t.Errorf("PromoteDueRetries: %v", err)
			}
			resultsCh <- n
		}()
	}
	wg.Wait()
	close(resultsCh)
	total := 0
	for n := range resultsCh {
		total += n
	}
	if total != 1 {
		t.Fatalf("promoted %d tasks, want exactly 1", total)
	}
	stored, err := db.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != domain.TaskQueued {
		t.Fatalf("state = %s", stored.State)
	}
}

func TestReportJSONResultValidation(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()

	t.Run("invalid output fails", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_json", nil, "none", now)
		if err := db.UpdateTask(ctx, task.ID, task.Version, func(tt *domain.Task) error {
			tt.ResultFormat = "json"
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_json", State: domain.AttemptSucceeded,
			Result: domain.TaskResult{Summary: "not json", Output: []byte(`{broken`)},
		})
		if err != nil {
			t.Fatalf("ReportAttempt: %v", err)
		}
		if updated.State != domain.TaskFailed || updated.LastError == nil || updated.LastError.Code != "result_invalid" {
			t.Fatalf("task = %s last_error = %+v", updated.State, updated.LastError)
		}
	})

	t.Run("valid output kept and artifacts sanitized", func(t *testing.T) {
		db := testutil.NewDB(t)
		clock := testutil.NewFakeClock(now)
		svc := newService(t, db, clock, 0)
		task := runningTask(t, db, "tsk_json_ok", nil, "none", now)
		if err := db.UpdateTask(ctx, task.ID, task.Version, func(tt *domain.Task) error {
			tt.ResultFormat = "json"
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
			AttemptID: "att_tsk_json_ok", State: domain.AttemptSucceeded,
			Result: domain.TaskResult{
				Summary: "ok", Output: []byte(`{"ok":true}`),
				Artifacts: []domain.ArtifactRef{
					{Kind: "file", URI: "file:///tmp/out"},
					{Kind: "evil", URI: "ftp://example.com/x"},
				},
			},
		})
		if err != nil {
			t.Fatalf("ReportAttempt: %v", err)
		}
		if updated.State != domain.TaskSucceeded || updated.Result == nil {
			t.Fatalf("task = %+v", updated)
		}
		if string(updated.Result.Output) != `{"ok":true}` {
			t.Fatalf("output = %s", updated.Result.Output)
		}
		if len(updated.Result.Artifacts) != 1 || updated.Result.Artifacts[0].Metadata["unverified"] != "true" {
			t.Fatalf("artifacts = %+v", updated.Result.Artifacts)
		}
	})
}

func TestReportAttemptPersistsDeclaredArtifacts(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	clock := testutil.NewFakeClock(time.Unix(1_700_000_000, 0).UTC())
	svc := newService(t, db, clock, 0)
	task := runningTask(t, db, "tsk_art_report", nil, "none", clock.Now())

	updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
		AttemptID: "att_tsk_art_report", State: domain.AttemptSucceeded,
		Result: domain.TaskResult{
			Summary: "done",
			Artifacts: []domain.ArtifactRef{
				{Kind: "file", URI: "file:///tmp/report.json", SHA256: "deadbeef", Size: 7},
				{Kind: "url", URI: "https://example.com/out"},
				{Kind: "evil", URI: "ftp://example.com/dropped"},
			},
		},
	})
	if err != nil {
		t.Fatalf("ReportAttempt: %v", err)
	}
	if updated.State != domain.TaskSucceeded {
		t.Fatalf("state = %s", updated.State)
	}

	recs, err := db.ListArtifacts(ctx, task.ID)
	if err != nil {
		t.Fatalf("ListArtifacts: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("persisted artifacts = %d, want 2 (ftp dropped): %+v", len(recs), recs)
	}
	for _, rec := range recs {
		if rec.AttemptID == nil || *rec.AttemptID != "att_tsk_art_report" {
			t.Fatalf("attempt id = %v", rec.AttemptID)
		}
		if rec.Verified {
			t.Fatalf("artifact must be unverified: %+v", rec)
		}
		if rec.Metadata["unverified"] != "true" {
			t.Fatalf("metadata = %+v", rec.Metadata)
		}
	}

	// A duplicate report is idempotent and must not duplicate artifact rows.
	if _, err := svc.ReportAttempt(ctx, task.ID, results.Report{
		AttemptID: "att_tsk_art_report", State: domain.AttemptSucceeded,
		Result: domain.TaskResult{Summary: "done again"},
	}); !errors.Is(err, results.ErrAlreadyFinished) {
		t.Fatalf("duplicate report err = %v", err)
	}
	recs, err = db.ListArtifacts(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("duplicate report changed artifacts: %+v", recs)
	}
}

func TestReportAttemptDropsAllDisallowedArtifacts(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	clock := testutil.NewFakeClock(time.Unix(1_700_000_100, 0).UTC())
	svc := newService(t, db, clock, 0)
	task := runningTask(t, db, "tsk_art_none", nil, "none", clock.Now())

	// Every declared reference is off the allow-list, so the attempt still
	// succeeds but nothing is persisted and the result carries no artifacts.
	updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
		AttemptID: "att_tsk_art_none", State: domain.AttemptSucceeded,
		Result: domain.TaskResult{
			Summary: "done",
			Artifacts: []domain.ArtifactRef{
				{Kind: "evil", URI: "ftp://example.com/a"},
				{Kind: "evil", URI: "javascript:alert(1)"},
				{Kind: "file", URI: "file:///tmp/has space"},
			},
		},
	})
	if err != nil {
		t.Fatalf("ReportAttempt: %v", err)
	}
	if updated.State != domain.TaskSucceeded || updated.Result == nil {
		t.Fatalf("task = %+v", updated)
	}
	if len(updated.Result.Artifacts) != 0 {
		t.Fatalf("result artifacts = %+v, want none", updated.Result.Artifacts)
	}
	recs, err := db.ListArtifacts(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 0 {
		t.Fatalf("persisted artifacts = %+v, want none", recs)
	}
}

func TestReportAttemptCapsArtifactsPerAttempt(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	clock := testutil.NewFakeClock(time.Unix(1_700_000_200, 0).UTC())
	svc := newService(t, db, clock, 0)
	task := runningTask(t, db, "tsk_art_cap", nil, "none", clock.Now())

	refs := make([]domain.ArtifactRef, 0, domain.MaxArtifactsPerAttempt+5)
	for i := 0; i < domain.MaxArtifactsPerAttempt+5; i++ {
		refs = append(refs, domain.ArtifactRef{
			Kind: "file",
			URI:  "file:///tmp/cap-" + strconv.Itoa(i),
		})
	}
	if _, err := svc.ReportAttempt(ctx, task.ID, results.Report{
		AttemptID: "att_tsk_art_cap", State: domain.AttemptSucceeded,
		Result: domain.TaskResult{Summary: "done", Artifacts: refs},
	}); err != nil {
		t.Fatalf("ReportAttempt: %v", err)
	}
	recs, err := db.ListArtifacts(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != domain.MaxArtifactsPerAttempt {
		t.Fatalf("persisted = %d, want %d", len(recs), domain.MaxArtifactsPerAttempt)
	}
	seen := map[string]bool{}
	for _, rec := range recs {
		if seen[rec.URI] {
			t.Fatalf("duplicate uri persisted: %s", rec.URI)
		}
		seen[rec.URI] = true
		if rec.Metadata["unverified"] != "true" {
			t.Fatalf("metadata = %+v", rec.Metadata)
		}
	}
}
