package store

import (
	"context"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestListQueuedForClaimPriorityAndAging(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC()
	mk := func(id string, issuer string, priority int, created time.Time) domain.Task {
		task := sampleTask(domain.TaskID(id), created)
		task.Issuer = issuer
		task.Priority = priority
		return task
	}
	tasks := []domain.Task{
		mk("tsk_old_low", "alice", 2, base.Add(-10*time.Minute)),
		mk("tsk_new_med", "alice", 3, base.Add(-time.Minute)),
		mk("tsk_old_nine", "bob", 9, base.Add(-10*time.Minute)),
		mk("tsk_new_ten", "bob", 10, base.Add(-time.Minute)),
	}
	for _, task := range tasks {
		if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
			t.Fatalf("CreateTask %s: %v", task.ID, err)
		}
	}

	// Aging +1: old_low (2→3) ties new_med (3) and wins on earlier created_at;
	// old_nine (9→10) ties new_ten (10) and wins on earlier created_at.
	got, err := db.ListQueuedForClaim(ctx, base, 5*time.Minute, 10)
	if err != nil {
		t.Fatal(err)
	}
	want := []domain.TaskID{"tsk_old_nine", "tsk_new_ten", "tsk_old_low", "tsk_new_med"}
	assertTaskOrder(t, got, want)

	// With aging disabled, raw priority order applies.
	got, err = db.ListQueuedForClaim(ctx, base, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	want = []domain.TaskID{"tsk_new_ten", "tsk_old_nine", "tsk_new_med", "tsk_old_low"}
	assertTaskOrder(t, got, want)

	// Limit applies after ordering.
	got, err = db.ListQueuedForClaim(ctx, base, 5*time.Minute, 2)
	if err != nil {
		t.Fatal(err)
	}
	assertTaskOrder(t, got, []domain.TaskID{"tsk_old_nine", "tsk_new_ten"})

	// Claiming removes a task from the queued result.
	task, err := db.GetTask(ctx, "tsk_old_nine")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateTask(ctx, task.ID, task.Version, func(t *domain.Task) error {
		t.State = domain.TaskScheduled
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got, err = db.ListQueuedForClaim(ctx, base, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	assertTaskOrder(t, got, []domain.TaskID{"tsk_new_ten", "tsk_new_med", "tsk_old_low"})
}

func assertTaskOrder(t *testing.T, got []domain.Task, want []domain.TaskID) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("tasks = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i] {
			ids := make([]domain.TaskID, len(got))
			for j := range got {
				ids[j] = got[j].ID
			}
			t.Fatalf("order = %v, want %v", ids, want)
		}
	}
}

func TestCountActiveTasksByIssuer(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC()
	for _, id := range []string{"tsk_a1", "tsk_a2", "tsk_a3", "tsk_a4", "tsk_b1"} {
		issuer := "alice"
		if id == "tsk_b1" {
			issuer = "bob"
		}
		task := sampleTask(domain.TaskID(id), base)
		task.Issuer = issuer
		if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
			t.Fatal(err)
		}
	}
	advance := func(id domain.TaskID, states ...domain.TaskState) {
		t.Helper()
		for _, state := range states {
			task, err := db.GetTask(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.UpdateTask(ctx, id, task.Version, func(t *domain.Task) error {
				t.State = state
				return nil
			}); err != nil {
				t.Fatalf("advance %s -> %s: %v", id, state, err)
			}
		}
	}
	advance("tsk_a1", domain.TaskScheduled)
	advance("tsk_a2", domain.TaskScheduled, domain.TaskDispatching)
	advance("tsk_a3", domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning)
	advance("tsk_a4", domain.TaskFailed)

	counts, err := db.CountActiveTasksByIssuer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts["alice"] != 3 || counts["bob"] != 0 {
		t.Fatalf("active by issuer = %+v, want alice=3 bob=0", counts)
	}
}
