package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func artifactFixture(t *testing.T) (*DB, domain.TaskID, domain.AttemptID) {
	t.Helper()
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	task := sampleTask("tsk_art", now)
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
		LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	attemptID := domain.AttemptID("att_art")
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: attemptID, TaskID: task.ID, Number: 1, NodeID: "node-a",
		State: domain.AttemptRunning, IdempotencyKey: "tsk_art:1",
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	return db, task.ID, attemptID
}

func TestPutArtifactsPersistsDeclaredReferences(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	refs := []domain.ArtifactRef{
		{Kind: "file", URI: "file:///tmp/out.json", SHA256: "abc123", Size: 42,
			Metadata: map[string]string{"unverified": "true"}},
		{Kind: "url", URI: "https://example.com/log.txt"},
	}
	n, err := db.PutArtifacts(ctx, taskID, attemptID, refs)
	if err != nil {
		t.Fatalf("PutArtifacts: %v", err)
	}
	if n != 2 {
		t.Fatalf("inserted = %d, want 2", n)
	}

	got, err := db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatalf("ListArtifacts: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("rows = %d, want 2: %+v", len(got), got)
	}
	byURI := map[string]ArtifactRecord{}
	for _, rec := range got {
		byURI[rec.URI] = rec
	}
	file, ok := byURI["file:///tmp/out.json"]
	if !ok {
		t.Fatalf("file artifact missing: %+v", got)
	}
	if file.Kind != "file" || file.SHA256 != "abc123" || file.Size != 42 {
		t.Fatalf("file artifact = %+v", file)
	}
	if file.Verified {
		t.Fatalf("artifact must stay unverified until a verifier exists: %+v", file)
	}
	if file.Metadata["unverified"] != "true" {
		t.Fatalf("metadata = %+v", file.Metadata)
	}
	if file.AttemptID == nil || *file.AttemptID != attemptID {
		t.Fatalf("attempt id = %v", file.AttemptID)
	}
	if file.ID != ArtifactID(attemptID, "file:///tmp/out.json") {
		t.Fatalf("id = %q, want deterministic id", file.ID)
	}
	if file.CreatedAt.IsZero() {
		t.Fatalf("created_at not persisted")
	}
}

func TestPutArtifactsIsIdempotentPerAttemptURI(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	refs := []domain.ArtifactRef{{Kind: "file", URI: "file:///tmp/a"}}
	if n, err := db.PutArtifacts(ctx, taskID, attemptID, refs); err != nil || n != 1 {
		t.Fatalf("first PutArtifacts = %d, %v", n, err)
	}
	// A replayed terminal report must not duplicate the reference.
	if n, err := db.PutArtifacts(ctx, taskID, attemptID, refs); err != nil || n != 0 {
		t.Fatalf("replay PutArtifacts = %d, %v (want 0 inserted)", n, err)
	}
	got, err := db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("rows = %d, want 1", len(got))
	}
}

func TestPutArtifactsRejectsEmptyURIAndMissingOwner(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	if _, err := db.PutArtifacts(ctx, taskID, attemptID, []domain.ArtifactRef{{Kind: "file"}}); err == nil {
		t.Fatalf("empty uri accepted")
	}
	if _, err := db.PutArtifacts(ctx, "", attemptID, []domain.ArtifactRef{{URI: "file:///tmp/a"}}); err == nil {
		t.Fatalf("empty task accepted")
	}
	if _, err := db.PutArtifacts(ctx, taskID, "", []domain.ArtifactRef{{URI: "file:///tmp/a"}}); err == nil {
		t.Fatalf("empty attempt accepted")
	}
	got, err := db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("rejected writes must not persist: %+v", got)
	}
}

func TestListArtifactsEmptyForUnknownTask(t *testing.T) {
	ctx := context.Background()
	db, _, _ := artifactFixture(t)
	got, err := db.ListArtifacts(ctx, "tsk_missing")
	if err != nil {
		t.Fatalf("ListArtifacts: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("rows = %d, want 0", len(got))
	}
	if _, err := db.ListArtifacts(ctx, ""); err == nil {
		t.Fatalf("empty task id accepted")
	}
}

func TestArtifactAttemptURIUniqueIndexGuardsRawInsert(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	// The deterministic id already prevents duplicates, so write a second row
	// with a hand-made id to prove the (attempt_id, uri) index is the real guard.
	insert := func(id string) error {
		_, err := db.write.ExecContext(ctx, `
INSERT INTO artifacts (id, task_id, attempt_id, kind, uri, sha256, size, verified, metadata_json, created_at)
VALUES (?, ?, ?, 'file', 'file:///tmp/dup', '', 0, 0, '{}', ?)`,
			id, string(taskID), string(attemptID), millis(time.Now().UTC()))
		return err
	}
	if err := insert("art_manual_one"); err != nil {
		t.Fatalf("first manual insert: %v", err)
	}
	if err := insert("art_manual_two"); err == nil {
		t.Fatalf("duplicate (attempt_id, uri) accepted despite unique index")
	}
	got, err := db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("rows = %d, want 1: %+v", len(got), got)
	}
}

func TestFinishAttemptWithArtifactsIsAtomic(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	// A reference with an empty URI is rejected before the transaction, so the
	// attempt must stay non-terminal (nothing was silently half-applied).
	if _, err := db.FinishAttemptWithArtifacts(ctx, domain.Attempt{
		ID: attemptID, TaskID: taskID, State: domain.AttemptSucceeded,
	}, domain.TaskResult{Status: domain.ResultSucceeded, Summary: "ok"},
		[]domain.ArtifactRef{{Kind: "file", URI: ""}}); err == nil {
		t.Fatalf("empty uri accepted")
	}
	got, err := db.GetAttempt(ctx, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != domain.AttemptRunning {
		t.Fatalf("attempt state = %s, want running after rejected finish", got.State)
	}
	recs, err := db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 0 {
		t.Fatalf("rejected finish persisted artifacts: %+v", recs)
	}

	// The successful call writes both the terminal attempt and its rows.
	inserted, err := db.FinishAttemptWithArtifacts(ctx, domain.Attempt{
		ID: attemptID, TaskID: taskID, State: domain.AttemptSucceeded,
	}, domain.TaskResult{Status: domain.ResultSucceeded, Summary: "ok"},
		[]domain.ArtifactRef{
			{Kind: "file", URI: "file:///tmp/a"},
			{Kind: "file", URI: "file:///tmp/a"}, // duplicate in one report
			{Kind: "url", URI: "https://example.com/b"},
		})
	if err != nil {
		t.Fatalf("FinishAttemptWithArtifacts: %v", err)
	}
	if inserted != 2 {
		t.Fatalf("inserted = %d, want 2 (in-report duplicate ignored)", inserted)
	}
	got, err = db.GetAttempt(ctx, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != domain.AttemptSucceeded || got.Result == nil || got.Result.Summary != "ok" {
		t.Fatalf("attempt = %+v", got)
	}
	recs, err = db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("rows = %d, want 2: %+v", len(recs), recs)
	}

	// A replay loses the CAS and must not add rows.
	if _, err := db.FinishAttemptWithArtifacts(ctx, domain.Attempt{
		ID: attemptID, TaskID: taskID, State: domain.AttemptSucceeded,
	}, domain.TaskResult{Status: domain.ResultSucceeded},
		[]domain.ArtifactRef{{Kind: "file", URI: "file:///tmp/c"}}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("replay err = %v, want ErrConflict", err)
	}
	recs, err = db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("replay added artifacts: %+v", recs)
	}
}
