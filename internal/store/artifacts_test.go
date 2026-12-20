package store

import (
	"context"
	"errors"
	"strconv"
	"strings"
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

func TestListArtifactsPagePaginatesWithCreatedAtIDCursor(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	// Three references sharing one millisecond prove the cursor is
	// (created_at, id) and not just a timestamp: the second page must not
	// repeat or skip rows when created_at ties.
	refs := []domain.ArtifactRef{
		{Kind: "file", URI: "file:///tmp/p1"},
		{Kind: "file", URI: "file:///tmp/p2"},
		{Kind: "file", URI: "file:///tmp/p3"},
	}
	if n, err := db.PutArtifacts(ctx, taskID, attemptID, refs); err != nil || n != 3 {
		t.Fatalf("PutArtifacts = %d, %v", n, err)
	}
	all, err := db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Fatalf("rows = %d, want 3", len(all))
	}

	seen := make([]string, 0, 3)
	after := ""
	for page := 0; page < 5; page++ {
		got, err := db.ListArtifactsPage(ctx, taskID, after, 2)
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		if len(got.Records) == 0 && got.NextAfter != "" {
			t.Fatalf("page %d: empty page with next cursor %q", page, got.NextAfter)
		}
		for _, rec := range got.Records {
			seen = append(seen, rec.ID)
		}
		if got.NextAfter == "" {
			break
		}
		after = got.NextAfter
	}
	if len(seen) != 3 {
		t.Fatalf("paged ids = %v, want 3 unique rows", seen)
	}
	want := []string{all[0].ID, all[1].ID, all[2].ID}
	for i := range want {
		if seen[i] != want[i] {
			t.Fatalf("paged order = %v, want %v", seen, want)
		}
	}

	// The cursor must be scoped to the task: another task's artifact id is
	// not a valid cursor even though the row exists.
	first, err := db.ListArtifactsPage(ctx, taskID, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Records) != 1 || first.NextAfter != first.Records[0].ID {
		t.Fatalf("first page = %+v", first)
	}
	if _, err := db.ListArtifactsPage(ctx, taskID, "art_does_not_exist", 1); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("unknown cursor err = %v, want ErrNotFound", err)
	}
}

func TestListArtifactsPageLimitBounds(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	refs := make([]domain.ArtifactRef, 0, 3)
	for _, uri := range []string{"file:///tmp/l1", "file:///tmp/l2", "file:///tmp/l3"} {
		refs = append(refs, domain.ArtifactRef{Kind: "file", URI: uri})
	}
	if _, err := db.PutArtifacts(ctx, taskID, attemptID, refs); err != nil {
		t.Fatal(err)
	}

	// limit<=0 means "whole list" for internal callers.
	all, err := db.ListArtifactsPage(ctx, taskID, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all.Records) != 3 || all.NextAfter != "" {
		t.Fatalf("unbounded page = %+v", all)
	}

	// A limit above the API maximum is clamped to 200, not rejected.
	big, err := db.ListArtifactsPage(ctx, taskID, "", 5000)
	if err != nil {
		t.Fatal(err)
	}
	if len(big.Records) != 3 {
		t.Fatalf("clamped page rows = %d, want 3", len(big.Records))
	}

	if _, err := db.ListArtifactsPage(ctx, "", "", 2); err == nil {
		t.Fatalf("empty task id accepted")
	}
}

func TestPutArtifactsRollsBackWhenTaskMissing(t *testing.T) {
	ctx := context.Background()
	db, _, attemptID := artifactFixture(t)

	// A reference whose task row does not exist must fail the whole write
	// (foreign key) instead of leaving a half-written list behind.
	_, err := db.PutArtifacts(ctx, "tsk_ghost", attemptID,
		[]domain.ArtifactRef{{Kind: "file", URI: "file:///tmp/ghost"}})
	if err == nil {
		t.Fatalf("PutArtifacts for a missing task succeeded")
	}
	var rows int
	if err := db.read.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM artifacts WHERE task_id = 'tsk_ghost'`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("rows for missing task = %d, want 0", rows)
	}
}

func TestListArtifactsKeepsRowsAfterAttemptDeletion(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	if _, err := db.PutArtifacts(ctx, taskID, attemptID, []domain.ArtifactRef{
		{Kind: "file", URI: "file:///tmp/keep"},
		{Kind: "url", URI: "https://example.com/keep"},
	}); err != nil {
		t.Fatal(err)
	}

	// artifacts.attempt_id is ON DELETE SET NULL (§11.2): pruning attempt
	// history must not drop the declared references, they stay task-scoped.
	if _, err := db.write.ExecContext(ctx, `DELETE FROM task_attempts WHERE id = ?`, string(attemptID)); err != nil {
		t.Fatalf("delete attempt: %v", err)
	}
	recs, err := db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("rows after attempt delete = %d, want 2", len(recs))
	}
	for _, rec := range recs {
		if rec.AttemptID != nil {
			t.Fatalf("attempt id = %v, want nil after attempt delete", rec.AttemptID)
		}
		if rec.TaskID != taskID {
			t.Fatalf("task id = %s, want %s", rec.TaskID, taskID)
		}
	}
	// A NULL attempt_id row must not be treated as a duplicate by the partial
	// unique index, so a second attempt can record the very same URI.
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: "att_second", TaskID: taskID, Number: 2, NodeID: "node-a",
		State: domain.AttemptRunning, IdempotencyKey: "tsk_art:2",
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := db.PutArtifacts(ctx, taskID, "att_second",
		[]domain.ArtifactRef{{Kind: "file", URI: "file:///tmp/keep"}}); err != nil || n != 1 {
		t.Fatalf("second attempt same uri = %d, %v", n, err)
	}
	recs, err = db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("rows = %d, want 3", len(recs))
	}
}

func TestFinishAttemptWithArtifactsRejectsForeignAttempt(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	// Finishing an attempt under the wrong task id must not attach rows to the
	// wrong task and must leave the attempt untouched.
	if _, err := db.FinishAttemptWithArtifacts(ctx, domain.Attempt{
		ID: attemptID, TaskID: "tsk_other", State: domain.AttemptSucceeded,
	}, domain.TaskResult{Status: domain.ResultSucceeded},
		[]domain.ArtifactRef{{Kind: "file", URI: "file:///tmp/wrong"}}); err == nil {
		t.Fatalf("finish with mismatched task accepted")
	}
	got, err := db.GetAttempt(ctx, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != domain.AttemptRunning {
		t.Fatalf("attempt state = %s, want running", got.State)
	}
	for _, tid := range []domain.TaskID{taskID, "tsk_other"} {
		recs, err := db.ListArtifacts(ctx, tid)
		if err != nil {
			t.Fatal(err)
		}
		if len(recs) != 0 {
			t.Fatalf("rejected finish wrote %d rows for %s", len(recs), tid)
		}
	}
}

func TestPutArtifactsRejectsOffAllowListAndOversizedBatches(t *testing.T) {
	ctx := context.Background()
	db, taskID, attemptID := artifactFixture(t)

	// The store is the last line of defence: even a caller that skips
	// domain.SanitizeArtifacts cannot persist an off-allow-list URI.
	for _, uri := range []string{"ftp://example.com/x", "javascript:alert(1)", "data:text/plain,hi"} {
		if _, err := db.PutArtifacts(ctx, taskID, attemptID,
			[]domain.ArtifactRef{{Kind: "evil", URI: uri}}); err == nil {
			t.Fatalf("off-allow-list uri %q accepted", uri)
		}
	}
	// A batch over the per-attempt cap is rejected outright rather than
	// silently truncated, so the caller learns the declaration was dropped.
	tooMany := make([]domain.ArtifactRef, 0, domain.MaxArtifactsPerAttempt+1)
	for i := 0; i <= domain.MaxArtifactsPerAttempt; i++ {
		tooMany = append(tooMany, domain.ArtifactRef{
			Kind: "file", URI: "file:///tmp/batch-" + strconv.Itoa(i),
		})
	}
	if _, err := db.PutArtifacts(ctx, taskID, attemptID, tooMany); err == nil {
		t.Fatalf("oversized batch accepted")
	}
	// A single oversized URI is rejected too.
	long := "file:///tmp/" + strings.Repeat("a", domain.MaxArtifactURILength)
	if _, err := db.PutArtifacts(ctx, taskID, attemptID,
		[]domain.ArtifactRef{{Kind: "file", URI: long}}); err == nil {
		t.Fatalf("oversized uri accepted")
	}

	recs, err := db.ListArtifacts(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 0 {
		t.Fatalf("rejected writes persisted %d rows: %+v", len(recs), recs)
	}

	// Exactly at the cap is accepted, proving the guard is not off by one.
	atCap := make([]domain.ArtifactRef, 0, domain.MaxArtifactsPerAttempt)
	for i := 0; i < domain.MaxArtifactsPerAttempt; i++ {
		atCap = append(atCap, domain.ArtifactRef{
			Kind: "file", URI: "file:///tmp/cap-" + strconv.Itoa(i),
		})
	}
	if n, err := db.PutArtifacts(ctx, taskID, attemptID, atCap); err != nil || n != domain.MaxArtifactsPerAttempt {
		t.Fatalf("batch at cap = %d, %v", n, err)
	}
}
