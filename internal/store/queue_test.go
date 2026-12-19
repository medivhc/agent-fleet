package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestCreateTaskWithQueueLimit(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0).UTC()
	t1 := sampleTask("tsk_q1", now)
	t1.IdempotencyKey = "k1"
	rec := domain.IdempotencyRecord{Scope: "scope", Key: "k1", RequestHash: "h1"}
	got, created, err := db.CreateTaskWithQueueLimit(ctx, t1, rec, 1)
	if err != nil || !created || got.ID != t1.ID {
		t.Fatalf("first = %+v created=%v err=%v", got, created, err)
	}

	// Same idempotency key replays even though the queue is full.
	replay, created, err := db.CreateTaskWithQueueLimit(ctx, sampleTask("tsk_q1b", now), rec, 1)
	if err != nil || created || replay.ID != t1.ID {
		t.Fatalf("replay = %+v created=%v err=%v", replay, created, err)
	}
	if _, _, err := db.CreateTaskWithQueueLimit(ctx, sampleTask("tsk_q2", now), domain.IdempotencyRecord{}, 1); !errors.Is(err, domain.ErrQueueFull) {
		t.Fatalf("second err = %v, want ErrQueueFull", err)
	}
	// Unlimited CreateTask still works for direct store callers.
	if _, _, err := db.CreateTask(ctx, sampleTask("tsk_q3", now), domain.IdempotencyRecord{}); err != nil {
		t.Fatalf("unlimited create: %v", err)
	}
	if _, err := db.CancelTask(ctx, t1.ID, "test"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.CreateTaskWithQueueLimit(ctx, sampleTask("tsk_q4", now), domain.IdempotencyRecord{}, 2); err != nil {
		t.Fatalf("create after cancel: %v", err)
	}
}
