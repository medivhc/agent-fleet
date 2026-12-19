package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func seedTaskAndAttempt(t *testing.T, db *DB, at time.Time) (domain.Task, domain.Attempt) {
	t.Helper()
	ctx := context.Background()
	for _, id := range []domain.NodeID{"node-a", "node-b"} {
		if err := db.UpsertNode(ctx, domain.Node{
			ID: id, Endpoint: "http://" + string(id), Status: domain.NodeHealthy,
			Capabilities: map[string]string{}, Labels: map[string]string{},
			MaxConcurrent: 2, RegisteredAt: at, UpdatedAt: at, LastHeartbeat: at,
		}); err != nil {
			t.Fatalf("UpsertNode %s: %v", id, err)
		}
	}
	task := sampleTask("tsk_mig", at)
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	started := at
	attempt := domain.Attempt{
		ID:               "att_old",
		TaskID:           task.ID,
		Number:           1,
		NodeID:           "node-a",
		State:            domain.AttemptRunning,
		IdempotencyKey:   "tsk_mig:1",
		RuntimeSessionID: "ses_old",
		RuntimeTurnID:    "trn_old",
		DispatchAt:       &started,
		StartedAt:        &started,
		CreatedAt:        at,
		UpdatedAt:        at,
	}
	if err := db.CreateAttempt(ctx, attempt); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	return task, attempt
}

func TestMigrationRepositoryRoundTrip(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC()
	task, attempt := seedTaskAndAttempt(t, db, base)
	attemptID := attempt.ID

	m := domain.Migration{
		ID:        "mig_1",
		TaskID:    task.ID,
		AttemptID: &attemptID,
		FromNode:  "node-a",
		ToNode:    "node-b",
		Mode:      domain.MigrationLogical,
		State:     domain.MigrationPlanned,
		CreatedAt: base,
		UpdatedAt: base,
	}
	if err := db.CreateMigration(ctx, m); err != nil {
		t.Fatalf("CreateMigration: %v", err)
	}
	got, err := db.GetMigration(ctx, m.ID)
	if err != nil {
		t.Fatalf("GetMigration: %v", err)
	}
	if got.TaskID != task.ID || got.FromNode != "node-a" || got.ToNode != "node-b" ||
		got.Mode != domain.MigrationLogical || got.State != domain.MigrationPlanned {
		t.Fatalf("migration = %+v", got)
	}
	if got.AttemptID == nil || *got.AttemptID != attemptID {
		t.Fatalf("attempt id = %v", got.AttemptID)
	}
	if !got.CreatedAt.Equal(base) || !got.UpdatedAt.Equal(base) {
		t.Fatalf("timestamps = %v / %v", got.CreatedAt, got.UpdatedAt)
	}

	done := base.Add(5 * time.Second)
	got.State = domain.MigrationCompleted
	got.BundleRef = "logical:handoff:abc"
	got.CompletedAt = &done
	got.UpdatedAt = done
	if err := db.UpdateMigration(ctx, got); err != nil {
		t.Fatalf("UpdateMigration: %v", err)
	}
	updated, err := db.GetMigration(ctx, m.ID)
	if err != nil {
		t.Fatalf("GetMigration updated: %v", err)
	}
	if updated.State != domain.MigrationCompleted || updated.BundleRef != "logical:handoff:abc" {
		t.Fatalf("updated = %+v", updated)
	}
	if updated.CompletedAt == nil || !updated.CompletedAt.Equal(done) {
		t.Fatalf("completed_at = %v", updated.CompletedAt)
	}

	list, err := db.ListMigrations(ctx, task.ID)
	if err != nil || len(list) != 1 || list[0].ID != m.ID {
		t.Fatalf("ListMigrations = %+v err=%v", list, err)
	}
	empty, err := db.ListMigrations(ctx, "tsk_other")
	if err != nil || len(empty) != 0 {
		t.Fatalf("ListMigrations other = %+v err=%v", empty, err)
	}

	if _, err := db.GetMigration(ctx, "mig_missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing GetMigration err = %v", err)
	}
	missing := m
	missing.ID = "mig_missing"
	if err := db.UpdateMigration(ctx, missing); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing UpdateMigration err = %v", err)
	}
	if err := db.CreateMigration(ctx, domain.Migration{ID: "mig_bad", TaskID: task.ID}); err == nil {
		t.Fatal("CreateMigration with no nodes should fail")
	}
}

func TestCommitMigrationAtomicallySwitchesAttemptAndTask(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC()
	task, oldAttempt := seedTaskAndAttempt(t, db, base)
	attemptID := oldAttempt.ID

	mig := domain.Migration{
		ID:        "mig_commit",
		TaskID:    task.ID,
		AttemptID: &attemptID,
		FromNode:  "node-a",
		ToNode:    "node-b",
		Mode:      domain.MigrationLogical,
		State:     domain.MigrationPlanned,
	}
	newAttempt := domain.Attempt{
		ID:               "att_new",
		TaskID:           task.ID,
		Number:           2,
		NodeID:           "node-b",
		State:            domain.AttemptRunning,
		IdempotencyKey:   "tsk_mig:2:migrate",
		RuntimeSessionID: "ses_new",
		RuntimeTurnID:    "trn_new",
	}
	commit := MigrationCommit{
		TaskID:        task.ID,
		ExpectVersion: task.Version,
		OldAttemptID:  oldAttempt.ID,
		Migration:     mig,
		NewAttempt:    newAttempt,
	}

	// Stale version must roll back without writing anything.
	stale := commit
	stale.ExpectVersion = task.Version + 7
	if _, err := db.CommitMigration(ctx, stale); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("stale commit err = %v", err)
	}
	if a, _ := db.GetAttempt(ctx, oldAttempt.ID); a.State != domain.AttemptRunning {
		t.Fatalf("old attempt mutated on rollback: %+v", a)
	}
	if _, err := db.GetAttempt(ctx, "att_new"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("new attempt exists after rollback: %v", err)
	}
	if _, err := db.GetMigration(ctx, "mig_commit"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("migration exists after rollback: %v", err)
	}

	// Illegal task transition also rolls back the whole handoff.
	bad := commit
	bad.Migration = mig
	bad.Apply = func(task *domain.Task) error {
		task.State = domain.TaskSucceeded
		return nil
	}
	if _, err := db.CommitMigration(ctx, bad); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("illegal transition err = %v", err)
	}
	if _, err := db.GetMigration(ctx, "mig_commit"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("migration exists after illegal transition: %v", err)
	}

	// Successful commit: old attempt lost, new attempt running, task switched,
	// migration completed and task.migrated event appended.
	var to domain.NodeID = "node-b"
	commit.Apply = func(task *domain.Task) error {
		task.AssignedNode = &to
		task.RuntimeSessionID = "ses_new"
		task.RuntimeTurnID = "trn_new"
		task.Attempts = 2
		return nil
	}
	got, err := db.CommitMigration(ctx, commit)
	if err != nil {
		t.Fatalf("CommitMigration: %v", err)
	}
	if got.Version != task.Version+1 || got.Attempts != 2 || got.RuntimeSessionID != "ses_new" {
		t.Fatalf("task after commit = %+v", got)
	}
	if got.AssignedNode == nil || *got.AssignedNode != "node-b" {
		t.Fatalf("assigned node = %v", got.AssignedNode)
	}

	old, err := db.GetAttempt(ctx, oldAttempt.ID)
	if err != nil {
		t.Fatalf("GetAttempt old: %v", err)
	}
	if old.State != domain.AttemptLost || old.FinishedAt == nil {
		t.Fatalf("old attempt = %+v", old)
	}
	cur, err := db.GetAttempt(ctx, "att_new")
	if err != nil {
		t.Fatalf("GetAttempt new: %v", err)
	}
	if cur.State != domain.AttemptRunning || cur.NodeID != "node-b" ||
		cur.RuntimeSessionID != "ses_new" || cur.RuntimeTurnID != "trn_new" {
		t.Fatalf("new attempt = %+v", cur)
	}
	attempts, err := db.ListAttempts(ctx, task.ID)
	if err != nil || len(attempts) != 2 || attempts[1].ID != "att_new" {
		t.Fatalf("attempts = %+v err=%v", attempts, err)
	}

	storedMig, err := db.GetMigration(ctx, "mig_commit")
	if err != nil {
		t.Fatalf("GetMigration after commit: %v", err)
	}
	if storedMig.State != domain.MigrationCompleted || storedMig.CompletedAt == nil {
		t.Fatalf("migration after commit = %+v", storedMig)
	}
	reused, ok, err := db.FindCompletedMigration(ctx, task.ID, oldAttempt.ID)
	if err != nil || !ok || reused.ID != "mig_commit" {
		t.Fatalf("FindCompletedMigration = %+v ok=%v err=%v", reused, ok, err)
	}
	if _, ok, err := db.FindCompletedMigration(ctx, task.ID, "att_new"); err != nil || ok {
		t.Fatalf("FindCompletedMigration new = ok=%v err=%v", ok, err)
	}

	events, _, err := db.ListTaskEvents(ctx, task.ID, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ev := range events {
		if ev.Type == domain.EventTaskMigrated {
			found = true
			if ev.AttemptID == nil || *ev.AttemptID != "att_new" {
				t.Fatalf("migrated event attempt = %v", ev.AttemptID)
			}
		}
	}
	if !found {
		t.Fatalf("task.migrated event missing: %+v", events)
	}
}
