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

// ClaimTask atomically routes one queued task to nodeID and creates its next
// attempt. The task moves queued -> scheduled, the attempt row is inserted in
// dispatching and a task.routed event is written in the same transaction, so a
// concurrent worker (or a crash) can never observe a scheduled task without a
// matching attempt or a routed task without its event (§8.7, §11.3).
func (d *DB) ClaimTask(ctx context.Context, taskID domain.TaskID, nodeID domain.NodeID, attempt domain.Attempt, owner string, ttl time.Duration, routePayload []byte, now time.Time) (domain.Claim, error) {
	if taskID == "" || nodeID == "" || attempt.ID == "" {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask: task id, node id and attempt id are required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if ttl <= 0 {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: lease ttl must be > 0", taskID)
	}

	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: begin: %w", taskID, err)
	}
	defer func() { _ = tx.Rollback() }()

	t, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, string(taskID)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: %w", taskID, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: %w", taskID, err)
	}
	if t.State != domain.TaskQueued {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: state %s: %w", taskID, t.State, domain.ErrConflict)
	}
	if attempt.Number != t.Attempts+1 {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: attempt number %d, want %d: %w",
			taskID, attempt.Number, t.Attempts+1, domain.ErrConflict)
	}
	if t.Deadline != nil && !now.Before(*t.Deadline) {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: deadline passed: %w", taskID, domain.ErrConflict)
	}
	var node string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM nodes WHERE id = ?`, string(nodeID)).Scan(&node); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: node %s: %w", taskID, nodeID, domain.ErrNotFound)
		}
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: node %s: %w", taskID, nodeID, err)
	}

	attempt.TaskID = taskID
	attempt.NodeID = nodeID
	if attempt.State == "" {
		attempt.State = domain.AttemptDispatching
	}
	if attempt.State != domain.AttemptDispatching {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: attempt state %s must be dispatching", taskID, attempt.State)
	}
	if attempt.CreatedAt.IsZero() {
		attempt.CreatedAt = now
	}
	if attempt.UpdatedAt.IsZero() {
		attempt.UpdatedAt = attempt.CreatedAt
	}
	if attempt.DispatchAt == nil {
		dispatch := now
		attempt.DispatchAt = &dispatch
	}
	if attempt.IdempotencyKey == "" {
		attempt.IdempotencyKey = fmt.Sprintf("%s:%d", taskID, attempt.Number)
	}

	args, err := attemptArgs(attempt)
	if err != nil {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: %w", taskID, err)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO task_attempts (id, task_id, attempt_no, node_id, state, idempotency_key,
    runtime_session_id, runtime_turn_id, last_event_id, last_message_seq, dispatch_at,
    started_at, finished_at, result_json, error_json, usage_json, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, args...); err != nil {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: insert attempt: %w", taskID, err)
	}

	expect := t.Version
	until := now.Add(ttl)
	t.State = domain.TaskScheduled
	t.StateReason = ""
	t.AssignedNode = &nodeID
	t.LeaseOwner = owner
	t.LeaseUntil = &until
	t.Attempts = attempt.Number
	t.Version = expect + 1
	t.UpdatedAt = now
	if !domain.CanTransition(domain.TaskQueued, t.State) {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: %w: queued -> %s", taskID, domain.ErrInvalidTransition, t.State)
	}
	if err := updateTaskTx(ctx, tx, t, expect); err != nil {
		return domain.Claim{}, err
	}

	if len(routePayload) == 0 {
		routePayload, _ = json.Marshal(map[string]any{
			"task_id": string(taskID), "attempt": attempt.Number, "node_id": string(nodeID),
		})
	}
	if _, err := insertEventTx(ctx, tx, taskID, &attempt.ID, domain.EventTaskRouted, routePayload, now); err != nil {
		return domain.Claim{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Claim{}, fmt.Errorf("store.ClaimTask %s: commit: %w", taskID, err)
	}
	return domain.Claim{Task: t, Attempt: attempt}, nil
}
