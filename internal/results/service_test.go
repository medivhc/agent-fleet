package results_test

import (
	"context"
	"errors"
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
