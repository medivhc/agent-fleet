package results_test

import (
	"context"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

func TestW39ReportAttemptAfterDeadlineFailsWithoutRetry(t *testing.T) {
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
			id := domain.TaskID("tsk_w39_deadline_" + tc.state)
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
			if updated.State != domain.TaskFailed || updated.StateReason != "deadline_exceeded" ||
				updated.LastError == nil || updated.LastError.Code != "deadline_exceeded" ||
				updated.LastError.Retryable || updated.NextAttemptAt != nil ||
				updated.InfraFailures != 0 || updated.FinishedAt == nil || !updated.FinishedAt.Equal(now) {
				t.Fatalf("deadline task = %+v last_error=%+v", updated, updated.LastError)
			}
			attempt, err := db.GetAttempt(ctx, domain.AttemptID("att_"+string(id)))
			if err != nil {
				t.Fatal(err)
			}
			if attempt.State != domain.AttemptFailed || attempt.Error == nil ||
				attempt.Error.Code != "deadline_exceeded" || attempt.Error.Retryable {
				t.Fatalf("deadline attempt = %+v err=%+v", attempt, attempt.Error)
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

func TestW39ReportAttemptBeforeDeadlineStillRetries(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	db := testutil.NewDB(t)
	clock := testutil.NewFakeClock(now)
	svc := newService(t, db, clock, 0)
	task := runningTask(t, db, "tsk_w39_before", nil, "none", now)
	deadline := now.Add(time.Hour)
	updateStoredTask(t, db, task.ID, func(tt *domain.Task) {
		tt.Deadline = &deadline
		tt.MaxAttempts = 3
	})
	updated, err := svc.ReportAttempt(ctx, task.ID, results.Report{
		AttemptID: "att_tsk_w39_before", State: domain.AttemptFailed,
		Error: &domain.TaskError{Code: "provider_error", Message: "boom", Retryable: true},
	})
	if err != nil {
		t.Fatalf("ReportAttempt: %v", err)
	}
	if updated.State != domain.TaskRetryWait || updated.LastError == nil ||
		updated.LastError.Code != "provider_error" || updated.NextAttemptAt == nil {
		t.Fatalf("task before deadline = %+v last_error=%+v", updated, updated.LastError)
	}
}
