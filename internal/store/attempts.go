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
	if a.ID == "" {
		return fmt.Errorf("store.FinishAttempt: id is required")
	}
	cur, err := d.GetAttempt(ctx, a.ID)
	if err != nil {
		return err
	}
	if a.TaskID != "" && cur.TaskID != a.TaskID {
		return fmt.Errorf("store.FinishAttempt %s: task %s does not match attempt task %s", a.ID, a.TaskID, cur.TaskID)
	}
	if domain.IsTerminalAttemptState(cur.State) {
		return fmt.Errorf("store.FinishAttempt %s: already %s: %w", a.ID, cur.State, domain.ErrConflict)
	}
	if !domain.CanTransitionAttempt(cur.State, a.State) {
		return fmt.Errorf("store.FinishAttempt %s: %w: %s -> %s", a.ID, domain.ErrInvalidTransition, cur.State, a.State)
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
	return d.UpdateAttempt(ctx, cur, expect)
}
