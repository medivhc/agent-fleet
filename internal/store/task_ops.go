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

// CancelTask cancels a task tree depth-first (children before parents, §5.4).
// Only succeeded/failed/cancelled tasks are left untouched; a task waiting for
// a human is still cancellable. Active attempts are marked lost because the
// runtime-side cancel call belongs to the dispatcher (W-12); the task state is
// committed first so callers are not blocked on a slow node.
//
// It returns the number of tasks that changed state.
func (d *DB) CancelTask(ctx context.Context, id domain.TaskID, actor string) (int, error) {
	now := time.Now().UTC()
	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store.CancelTask %s: begin: %w", id, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, string(id))); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("store.CancelTask %s: %w", id, domain.ErrNotFound)
		}
		return 0, fmt.Errorf("store.CancelTask %s: %w", id, err)
	}

	// Post-order walk: cancel every non-final child before its parent.
	order, err := postOrder(ctx, tx, id)
	if err != nil {
		return 0, fmt.Errorf("store.CancelTask %s: %w", id, err)
	}

	cancelled := 0
	for _, taskID := range order {
		t, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, string(taskID)))
		if err != nil {
			return 0, fmt.Errorf("store.CancelTask %s: load %s: %w", id, taskID, err)
		}
		switch t.State {
		case domain.TaskSucceeded, domain.TaskFailed, domain.TaskCancelled:
			continue
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE tasks
   SET state = ?, state_reason = ?, lease_owner = '', lease_until = NULL,
       version = version + 1, updated_at = ?
 WHERE id = ? AND version = ?`,
			string(domain.TaskCancelled), "cancelled by "+actor, millis(now),
			string(t.ID), t.Version,
		); err != nil {
			return 0, fmt.Errorf("store.CancelTask %s: update %s: %w", id, taskID, err)
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE task_attempts
   SET state = ?, finished_at = COALESCE(finished_at, ?), updated_at = ?
 WHERE task_id = ? AND state IN (?, ?)`,
			string(domain.AttemptLost), millis(now), millis(now), string(t.ID),
			string(domain.AttemptDispatching), string(domain.AttemptRunning),
		); err != nil {
			return 0, fmt.Errorf("store.CancelTask %s: attempts %s: %w", id, taskID, err)
		}
		payload, err := json.Marshal(map[string]string{
			"task_id": string(t.ID), "actor": actor, "reason": "cancelled",
		})
		if err != nil {
			return 0, fmt.Errorf("store.CancelTask %s: payload: %w", id, err)
		}
		if _, err := insertEventTx(ctx, tx, t.ID, nil, domain.EventTaskCancelled, payload, now); err != nil {
			return 0, err
		}
		cancelled++
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store.CancelTask %s: commit: %w", id, err)
	}
	return cancelled, nil
}

// RetryTask is the manual retry from §9.6: failed/awaiting_human return to
// queued, the error is cleared and the attempt budget grows when exhausted so
// the next attempt number stays unique.
func (d *DB) RetryTask(ctx context.Context, id domain.TaskID, actor string) (domain.Task, error) {
	now := time.Now().UTC()
	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.RetryTask %s: begin: %w", id, err)
	}
	defer func() { _ = tx.Rollback() }()

	t, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Task{}, fmt.Errorf("store.RetryTask %s: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.RetryTask %s: %w", id, err)
	}
	if t.State != domain.TaskFailed && t.State != domain.TaskAwaitingHuman {
		return domain.Task{}, fmt.Errorf("store.RetryTask %s: state %s: %w", id, t.State, domain.ErrInvalidTransition)
	}
	if t.Attempts >= t.MaxAttempts {
		t.MaxAttempts = t.Attempts + 1
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE tasks
   SET state = ?, state_reason = ?, max_attempts = ?, infra_failures = 0,
       assigned_node = NULL, runtime_session_id = '', runtime_turn_id = '',
       result_json = NULL, last_error_json = NULL, next_attempt_at = NULL,
       lease_owner = '', lease_until = NULL, started_at = NULL, finished_at = NULL,
       version = version + 1, updated_at = ?
 WHERE id = ? AND version = ?`,
		string(domain.TaskQueued), "manual retry by "+actor, t.MaxAttempts, millis(now),
		string(t.ID), t.Version,
	); err != nil {
		return domain.Task{}, fmt.Errorf("store.RetryTask %s: update: %w", id, err)
	}

	retryPayload, err := json.Marshal(map[string]string{
		"task_id": string(t.ID), "actor": actor, "previous_state": string(t.State),
	})
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.RetryTask %s: payload: %w", id, err)
	}
	if _, err := insertEventTx(ctx, tx, t.ID, nil, domain.EventTaskRetry, retryPayload, now); err != nil {
		return domain.Task{}, err
	}
	queuedPayload, err := json.Marshal(map[string]string{
		"task_id": string(t.ID), "state": string(domain.TaskQueued), "actor": actor,
	})
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.RetryTask %s: payload: %w", id, err)
	}
	if _, err := insertEventTx(ctx, tx, t.ID, nil, domain.EventTaskQueued, queuedPayload, now); err != nil {
		return domain.Task{}, err
	}

	if err := tx.Commit(); err != nil {
		return domain.Task{}, fmt.Errorf("store.RetryTask %s: commit: %w", id, err)
	}
	t.State = domain.TaskQueued
	t.StateReason = "manual retry by " + actor
	t.AssignedNode = nil
	t.RuntimeSessionID = ""
	t.RuntimeTurnID = ""
	t.Result = nil
	t.LastError = nil
	t.InfraFailures = 0
	t.NextAttemptAt = nil
	t.LeaseOwner = ""
	t.LeaseUntil = nil
	t.StartedAt = nil
	t.FinishedAt = nil
	t.Version++
	t.UpdatedAt = now
	return t, nil
}

// UpdateTaskWithEvent is UpdateTask plus one event in the same transaction. It
// is the write path for result aggregation and retry promotion, where a state
// change without its event would leave SSE subscribers and recovery blind.
func (d *DB) UpdateTaskWithEvent(ctx context.Context, id domain.TaskID, expectVersion int64, fn func(*domain.Task) error, event domain.TaskEvent) (domain.Task, error) {
	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.UpdateTaskWithEvent %s: begin: %w", id, err)
	}
	defer func() { _ = tx.Rollback() }()

	t, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Task{}, fmt.Errorf("store.UpdateTaskWithEvent %s: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.UpdateTaskWithEvent %s: %w", id, err)
	}
	if t.Version != expectVersion {
		return domain.Task{}, fmt.Errorf("store.UpdateTaskWithEvent %s: version %d, expected %d: %w", id, t.Version, expectVersion, domain.ErrConflict)
	}

	oldState := t.State
	if err := fn(&t); err != nil {
		return domain.Task{}, err
	}
	if t.State != oldState && !domain.CanTransition(oldState, t.State) {
		return domain.Task{}, fmt.Errorf("store.UpdateTaskWithEvent %s: %w: %s -> %s", id, domain.ErrInvalidTransition, oldState, t.State)
	}
	t.Version = expectVersion + 1
	t.UpdatedAt = time.Now().UTC()

	if err := updateTaskTx(ctx, tx, t, expectVersion); err != nil {
		return domain.Task{}, err
	}
	event.TaskID = id
	if event.CreatedAt.IsZero() {
		event.CreatedAt = t.UpdatedAt
	}
	if _, err := insertEventTx(ctx, tx, id, event.AttemptID, event.Type, event.Payload, event.CreatedAt); err != nil {
		return domain.Task{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Task{}, fmt.Errorf("store.UpdateTaskWithEvent %s: commit: %w", id, err)
	}
	return t, nil
}

// postOrder returns task ids in depth-first post-order (children first).
func postOrder(ctx context.Context, tx *sql.Tx, id domain.TaskID) ([]domain.TaskID, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id FROM tasks WHERE parent_id = ? ORDER BY created_at ASC, id ASC`, string(id))
	if err != nil {
		return nil, err
	}
	children := make([]domain.TaskID, 0)
	for rows.Next() {
		var child string
		if err := rows.Scan(&child); err != nil {
			_ = rows.Close()
			return nil, err
		}
		children = append(children, domain.TaskID(child))
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	out := make([]domain.TaskID, 0, len(children)+1)
	for _, child := range children {
		sub, err := postOrder(ctx, tx, child)
		if err != nil {
			return nil, err
		}
		out = append(out, sub...)
	}
	return append(out, id), nil
}

// nextTaskEventSeqTx returns the next per-task seq inside an existing write
// transaction. It considers both remaining rows and the retention watermark so
// that pruning a task's entire history never restarts seq at 1 (W-34).
func nextTaskEventSeqTx(ctx context.Context, tx *sql.Tx, taskID domain.TaskID) (int64, error) {
	var maxExisting, pruned int64
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) FROM task_events WHERE task_id = ?`, string(taskID),
	).Scan(&maxExisting); err != nil {
		return 0, fmt.Errorf("store: next event seq %s: %w", taskID, err)
	}
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE((SELECT pruned_through_seq FROM task_event_state WHERE task_id = ?), 0)`,
		string(taskID),
	).Scan(&pruned); err != nil {
		return 0, fmt.Errorf("store: event watermark %s: %w", taskID, err)
	}
	if pruned > maxExisting {
		maxExisting = pruned
	}
	return maxExisting + 1, nil
}

// insertEventTx assigns the next per-task sequence inside an existing
// transaction so state changes and their event commit atomically.
func insertEventTx(ctx context.Context, tx *sql.Tx, taskID domain.TaskID, attemptID *domain.AttemptID, typ string, payload []byte, at time.Time) (int64, error) {
	seq, err := nextTaskEventSeqTx(ctx, tx, taskID)
	if err != nil {
		return 0, fmt.Errorf("store.insertEventTx %s: %w", taskID, err)
	}
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	var attempt any
	if attemptID != nil {
		attempt = string(*attemptID)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO task_events (task_id, seq, attempt_id, type, payload_json, created_at)
VALUES (?, ?, ?, ?, ?, ?)`,
		string(taskID), seq, attempt, typ, string(payload), millis(at),
	); err != nil {
		return 0, fmt.Errorf("store.insertEventTx %s: %w", taskID, err)
	}
	return seq, nil
}
