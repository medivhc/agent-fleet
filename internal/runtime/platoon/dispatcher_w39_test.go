package platoon

import (
	"context"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func expireFixtureTask(t *testing.T, fx dispatcherFixture) domain.Task {
	t.Helper()
	ctx := context.Background()
	cur, err := fx.db.GetTask(ctx, fx.cl.Task.ID)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().UTC().Add(-time.Second)
	if err := fx.db.UpdateTask(ctx, cur.ID, cur.Version, func(task *domain.Task) error {
		task.Deadline = &deadline
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	cur, err = fx.db.GetTask(ctx, cur.ID)
	if err != nil {
		t.Fatal(err)
	}
	return cur
}

func TestW39PlatoonDispatchDeadlineFailsBeforeSubmit(t *testing.T) {
	sp := newScriptedPlatoon(t, "", []scriptedResponse{resp(200, TaskSnapshot{ID: "unused", Status: "accepted"})},
		[]scriptedResponse{resp(200, TaskSnapshot{ID: "unused", Status: "running"})},
		[]scriptedResponse{resp(200, TaskSnapshot{ID: "unused", Status: "cancelled"})})
	fx := newDispatcherFixture(t, "tsk_w39_platoon_dispatch_deadline")
	task := expireFixtureTask(t, fx)
	d := newDispatcherUnderTest(t, sp, "", fx)

	out, err := d.Dispatch(context.Background(), task, fx.node, fx.cl.Attempt)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if out.ID == "" {
		t.Fatal("Dispatch returned zero attempt")
	}
	final, err := fx.db.GetTask(context.Background(), task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final.State != domain.TaskFailed || final.StateReason != "deadline_exceeded" ||
		final.LastError == nil || final.LastError.Code != "deadline_exceeded" ||
		final.LastError.Retryable {
		t.Fatalf("task = %+v last_error=%+v", final, final.LastError)
	}
	attempt, err := fx.db.GetAttempt(context.Background(), fx.cl.Attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if attempt.State != domain.AttemptFailed || attempt.Error == nil ||
		attempt.Error.Code != "deadline_exceeded" || attempt.Error.Retryable {
		t.Fatalf("attempt = %+v err=%+v", attempt, attempt.Error)
	}
	submits, gets, cancels := sp.counts()
	if submits != 0 || gets != 0 || cancels != 0 {
		t.Fatalf("platoon calls submit=%d get=%d cancel=%d, want 0/0/0", submits, gets, cancels)
	}
}

func TestW39PlatoonReconcileDeadlineCancelsAndFails(t *testing.T) {
	sp := newScriptedPlatoon(t, "",
		[]scriptedResponse{resp(200, TaskSnapshot{ID: "unused", Status: "accepted"})},
		[]scriptedResponse{resp(200, TaskSnapshot{ID: "pt_w39_deadline", Status: "running"})},
		[]scriptedResponse{resp(200, TaskSnapshot{ID: "pt_w39_deadline", Status: "cancelled"})})
	fx := newDispatcherFixture(t, "tsk_w39_platoon_reconcile_deadline")
	task := expireFixtureTask(t, fx)
	attempt := fx.cl.Attempt
	attempt.RuntimeSessionID = "pt_w39_deadline"
	if err := fx.db.UpdateAttempt(context.Background(), attempt, domain.AttemptDispatching); err != nil {
		t.Fatal(err)
	}
	d := newDispatcherUnderTest(t, sp, "", fx)

	if _, err := d.Reconcile(context.Background(), task, attempt); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	final, err := fx.db.GetTask(context.Background(), task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final.State != domain.TaskFailed || final.StateReason != "deadline_exceeded" ||
		final.LastError == nil || final.LastError.Code != "deadline_exceeded" {
		t.Fatalf("task = %+v last_error=%+v", final, final.LastError)
	}
	gotAttempt, err := fx.db.GetAttempt(context.Background(), attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotAttempt.State != domain.AttemptFailed || gotAttempt.Error == nil ||
		gotAttempt.Error.Code != "deadline_exceeded" {
		t.Fatalf("attempt = %+v err=%+v", gotAttempt, gotAttempt.Error)
	}
	submits, gets, cancels := sp.counts()
	if submits != 0 || gets != 0 || cancels != 1 {
		t.Fatalf("platoon calls submit=%d get=%d cancel=%d, want 0/0/1", submits, gets, cancels)
	}
}
