package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// ListExpiredTasks returns non-terminal tasks whose absolute deadline is at or
// before now, ordered by deadline and id. The scheduler uses it every queue and
// reconcile tick so task deadlines are enforced in every active state, not only
// while a task is still queued (§5.2/§14.3).
func (d *DB) ListExpiredTasks(ctx context.Context, now time.Time, limit int) ([]domain.Task, error) {
	if limit <= 0 {
		limit = 200
	}
	if limit > 200 {
		limit = 200
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	rows, err := d.read.QueryContext(ctx, `
SELECT `+taskColumns+` FROM tasks
WHERE deadline IS NOT NULL AND deadline <= ?
  AND state NOT IN (?, ?, ?, ?)
ORDER BY deadline ASC, id ASC
LIMIT ?`,
		millis(now.UTC()),
		string(domain.TaskSucceeded), string(domain.TaskFailed),
		string(domain.TaskCancelled), string(domain.TaskAwaitingHuman),
		limit)
	if err != nil {
		return nil, fmt.Errorf("store.ListExpiredTasks: %w", err)
	}
	defer rows.Close()

	out := make([]domain.Task, 0, limit)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListExpiredTasks: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListExpiredTasks: %w", err)
	}
	return out, nil
}

// ExpireTask atomically fails a non-terminal task whose deadline has passed
// and closes any active (dispatching/running) attempts with the same
// deadline_exceeded error. It returns the updated task and the attempts that
// were active before the update so the scheduler can cancel their runtime
// sessions asynchronously. Expiring an already terminal task, a task without a
// deadline, or a task whose deadline has not arrived returns domain.ErrConflict.
func (d *DB) ExpireTask(ctx context.Context, id domain.TaskID, now time.Time) (domain.Task, []domain.Attempt, error) {
	if id == "" {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask: task id is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: begin: %w", id, err)
	}
	defer func() { _ = tx.Rollback() }()

	t, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: %w", id, err)
	}
	if domain.IsTerminalTaskState(t.State) {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: state %s: %w", id, t.State, domain.ErrConflict)
	}
	if t.Deadline == nil || now.Before(*t.Deadline) {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: deadline not reached: %w", id, domain.ErrConflict)
	}

	active, err := listActiveAttemptsTx(ctx, tx, id)
	if err != nil {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: active attempts: %w", id, err)
	}
	taskErr := &domain.TaskError{
		Code: "deadline_exceeded", Message: "task deadline passed", Retryable: false,
	}
	errJSON, err := json.Marshal(taskErr)
	if err != nil {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: error payload: %w", id, err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE task_attempts
   SET state = ?, finished_at = COALESCE(finished_at, ?), error_json = ?, updated_at = ?
 WHERE task_id = ? AND state IN (?, ?)`,
		string(domain.AttemptFailed), millis(now), string(errJSON), millis(now), string(id),
		string(domain.AttemptDispatching), string(domain.AttemptRunning),
	); err != nil {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: attempts: %w", id, err)
	}

	oldState := t.State
	t.State = domain.TaskFailed
	t.StateReason = "deadline_exceeded"
	t.LastError = taskErr
	t.FinishedAt = &now
	t.NextAttemptAt = nil
	t.LeaseOwner = ""
	t.LeaseUntil = nil
	if !domain.CanTransition(oldState, t.State) {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: %w: %s -> %s",
			id, domain.ErrInvalidTransition, oldState, t.State)
	}
	expect := t.Version
	t.Version = expect + 1
	t.UpdatedAt = now
	if err := updateTaskTx(ctx, tx, t, expect); err != nil {
		return domain.Task{}, nil, err
	}

	payload := map[string]any{
		"task_id": string(t.ID), "state": string(t.State), "code": "deadline_exceeded",
	}
	var attemptID *domain.AttemptID
	if len(active) > 0 {
		latest := active[len(active)-1]
		payload["attempt"] = latest.Number
		payload["attempt_id"] = string(latest.ID)
		idCopy := latest.ID
		attemptID = &idCopy
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: event payload: %w", id, err)
	}
	if _, err := insertEventTx(ctx, tx, id, attemptID, domain.EventTaskFailed, raw, now); err != nil {
		return domain.Task{}, nil, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Task{}, nil, fmt.Errorf("store.ExpireTask %s: commit: %w", id, err)
	}

	for i := range active {
		active[i].State = domain.AttemptFailed
		active[i].Error = taskErr
		if active[i].FinishedAt == nil {
			active[i].FinishedAt = &now
		}
		active[i].UpdatedAt = now
	}
	return t, active, nil
}

func listActiveAttemptsTx(ctx context.Context, tx *sql.Tx, taskID domain.TaskID) ([]domain.Attempt, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT id, task_id, attempt_no, node_id, state, idempotency_key, runtime_session_id,
    runtime_turn_id, last_event_id, last_message_seq, dispatch_at, started_at,
    finished_at, result_json, error_json, usage_json, created_at, updated_at
FROM task_attempts
WHERE task_id = ? AND state IN (?, ?)
ORDER BY attempt_no ASC, id ASC`,
		string(taskID), string(domain.AttemptDispatching), string(domain.AttemptRunning))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]domain.Attempt, 0, 1)
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
