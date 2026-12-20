package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// GetAttempt returns one attempt or domain.ErrNotFound.
func (d *DB) GetAttempt(ctx context.Context, id domain.AttemptID) (domain.Attempt, error) {
	a, err := scanAttempt(d.read.QueryRowContext(ctx, `
SELECT id, task_id, attempt_no, node_id, state, idempotency_key, runtime_session_id,
    runtime_turn_id, last_event_id, last_message_seq, dispatch_at, started_at,
    finished_at, result_json, error_json, usage_json, created_at, updated_at
FROM task_attempts WHERE id = ?`, string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Attempt{}, fmt.Errorf("store.GetAttempt %s: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Attempt{}, fmt.Errorf("store.GetAttempt %s: %w", id, err)
	}
	return a, nil
}

// FinishAttempt applies one terminal attempt result exactly once. The first
// caller wins; a duplicate report returns domain.ErrConflict so the results
// service never schedules a second retry for the same attempt (§9.4).
func (d *DB) FinishAttempt(ctx context.Context, a domain.Attempt, r domain.TaskResult) error {
	_, err := d.FinishAttemptWithArtifacts(ctx, a, r, nil)
	return err
}

// FinishAttemptWithArtifacts finishes an attempt and records its declared
// artifact references in the same transaction (§9.2/§11.2). Committing them
// together means a partial failure can never leave a terminal attempt whose
// references were silently dropped, and a replayed report cannot add rows
// because the attempt CAS already lost. It returns the number of artifact rows
// inserted (duplicates per (attempt, uri) are ignored).
func (d *DB) FinishAttemptWithArtifacts(ctx context.Context, a domain.Attempt, r domain.TaskResult, refs []domain.ArtifactRef) (int, error) {
	if a.ID == "" {
		return 0, fmt.Errorf("store.FinishAttempt: id is required")
	}
	for _, ref := range refs {
		if ref.URI == "" {
			return 0, fmt.Errorf("store.FinishAttempt %s: artifact uri is required", a.ID)
		}
	}

	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store.FinishAttempt %s: begin: %w", a.ID, err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := scanAttempt(tx.QueryRowContext(ctx, `
SELECT id, task_id, attempt_no, node_id, state, idempotency_key, runtime_session_id,
    runtime_turn_id, last_event_id, last_message_seq, dispatch_at, started_at,
    finished_at, result_json, error_json, usage_json, created_at, updated_at
FROM task_attempts WHERE id = ?`, string(a.ID)))
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("store.FinishAttempt %s: %w", a.ID, domain.ErrNotFound)
	}
	if err != nil {
		return 0, fmt.Errorf("store.FinishAttempt %s: %w", a.ID, err)
	}
	if a.TaskID != "" && cur.TaskID != a.TaskID {
		return 0, fmt.Errorf("store.FinishAttempt %s: task %s does not match attempt task %s", a.ID, a.TaskID, cur.TaskID)
	}
	if domain.IsTerminalAttemptState(cur.State) {
		return 0, fmt.Errorf("store.FinishAttempt %s: already %s: %w", a.ID, cur.State, domain.ErrConflict)
	}
	if !domain.CanTransitionAttempt(cur.State, a.State) {
		return 0, fmt.Errorf("store.FinishAttempt %s: %w: %s -> %s", a.ID, domain.ErrInvalidTransition, cur.State, a.State)
	}

	now := time.Now().UTC()
	expect := cur.State
	if cur.RuntimeSessionID == "" {
		cur.RuntimeSessionID = a.RuntimeSessionID
	}
	if cur.RuntimeTurnID == "" {
		cur.RuntimeTurnID = a.RuntimeTurnID
	}
	cur.State = a.State
	cur.Error = a.Error
	cur.Usage = a.Usage
	cur.Result = a.Result
	if a.State == domain.AttemptSucceeded {
		cur.Result = &r
		if r.Usage != (domain.Usage{}) {
			cur.Usage = r.Usage
		}
	}
	cur.FinishedAt = &now
	cur.UpdatedAt = now

	args, err := attemptArgs(cur)
	if err != nil {
		return 0, fmt.Errorf("store.FinishAttempt %s: %w", a.ID, err)
	}
	res, err := tx.ExecContext(ctx, `
UPDATE task_attempts SET
    task_id = ?, attempt_no = ?, node_id = ?, state = ?, idempotency_key = ?,
    runtime_session_id = ?, runtime_turn_id = ?, last_event_id = ?, last_message_seq = ?,
    dispatch_at = ?, started_at = ?, finished_at = ?, result_json = ?, error_json = ?,
    usage_json = ?, created_at = ?, updated_at = ?
WHERE id = ? AND state = ?`, append(args[1:], string(cur.ID), string(expect))...)
	if err != nil {
		return 0, fmt.Errorf("store.FinishAttempt %s: %w", a.ID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store.FinishAttempt %s: rows affected: %w", a.ID, err)
	}
	if n == 0 {
		return 0, fmt.Errorf("store.FinishAttempt %s: state %s: %w", a.ID, expect, domain.ErrConflict)
	}

	inserted, err := insertArtifactsTx(ctx, tx, cur.TaskID, a.ID, refs, now)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store.FinishAttempt %s: commit: %w", a.ID, err)
	}
	return inserted, nil
}
