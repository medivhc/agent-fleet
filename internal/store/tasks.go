package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// taskColumns is the canonical tasks SELECT/INSERT column order. Keep it in
// sync with scanTask and the DDL in migrations/0001_init.sql.
const taskColumns = `id, parent_id, root_id, issuer, source, idempotency_key, goal,
	acceptance, capabilities_json, inputs_json, priority, state, state_reason,
	attempts, max_attempts, infra_failures, max_infra_failures, timeout_ms, result_format, aggregation, assigned_node,
	runtime_session_id, runtime_turn_id, result_json, usage_total_json,
	usage_winning_json, last_error_json, deadline, next_attempt_at, lease_owner,
	lease_until, version, metadata_json, created_at, updated_at, started_at,
	finished_at, min_runtime_version`

const defaultIdempotencyTTL = 24 * time.Hour

// CreateTask inserts a queued task, its task.created event and (optionally) an
// idempotency record in one transaction. A hit on (scope, key) returns the
// stored task with created=false; a different request hash is a conflict.
func (d *DB) CreateTask(ctx context.Context, t domain.Task, rec domain.IdempotencyRecord) (domain.Task, bool, error) {
	return d.createTask(ctx, t, rec, 0)
}

// CreateTaskWithQueueLimit is CreateTask with an atomic queue-depth check.
// maxQueue <= 0 means unlimited. An idempotent replay is checked before the
// limit so clients can still read back a previously accepted task.
func (d *DB) CreateTaskWithQueueLimit(ctx context.Context, t domain.Task, rec domain.IdempotencyRecord, maxQueue int) (domain.Task, bool, error) {
	return d.createTask(ctx, t, rec, maxQueue)
}

func (d *DB) createTask(ctx context.Context, t domain.Task, rec domain.IdempotencyRecord, maxQueue int) (domain.Task, bool, error) {
	now := time.Now().UTC()
	if t.ID == "" {
		return domain.Task{}, false, fmt.Errorf("store.CreateTask: task id is required")
	}
	if t.State == "" {
		t.State = domain.TaskQueued
	}
	if t.State != domain.TaskQueued {
		return domain.Task{}, false, fmt.Errorf("store.CreateTask %s: new task must be queued, got %s", t.ID, t.State)
	}
	if t.RootID == "" {
		t.RootID = t.ID
	}
	if t.MaxAttempts < 1 {
		t.MaxAttempts = 1
	}
	if t.MaxInfraFailures < 1 {
		t.MaxInfraFailures = domain.DefaultMaxInfraFailures
	}
	if t.CreatedAt.IsZero() {
		t.CreatedAt = now
	}
	if t.UpdatedAt.IsZero() {
		t.UpdatedAt = t.CreatedAt
	}
	if t.Version < 1 {
		t.Version = 1
	}
	if t.IdempotencyKey == "" && rec.Key != "" {
		t.IdempotencyKey = rec.Key
	}

	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return domain.Task{}, false, fmt.Errorf("store.CreateTask %s: begin: %w", t.ID, err)
	}
	defer func() { _ = tx.Rollback() }()

	if rec.Key != "" {
		existing, found, err := lookupIdempotentTask(ctx, tx, rec)
		if err != nil {
			return domain.Task{}, false, err
		}
		if found {
			if err := tx.Commit(); err != nil {
				return domain.Task{}, false, fmt.Errorf("store.CreateTask %s: commit: %w", t.ID, err)
			}
			return existing, false, nil
		}
	}

	if maxQueue > 0 {
		var queued int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(1) FROM tasks WHERE state = ?`, string(domain.TaskQueued),
		).Scan(&queued); err != nil {
			return domain.Task{}, false, fmt.Errorf("store.CreateTask %s: count queue: %w", t.ID, err)
		}
		if queued >= maxQueue {
			return domain.Task{}, false, fmt.Errorf("store.CreateTask %s: %w", t.ID, domain.ErrQueueFull)
		}
	}

	if err := insertTaskTx(ctx, tx, t); err != nil {
		return domain.Task{}, false, err
	}

	payload, err := json.Marshal(map[string]any{
		"task_id": t.ID, "state": t.State, "issuer": t.Issuer,
	})
	if err != nil {
		return domain.Task{}, false, fmt.Errorf("store.CreateTask %s: created event: %w", t.ID, err)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO task_events (task_id, seq, attempt_id, type, payload_json, created_at)
VALUES (?, 1, NULL, ?, ?, ?)`,
		string(t.ID), domain.EventTaskCreated, string(payload), millis(t.CreatedAt),
	); err != nil {
		return domain.Task{}, false, fmt.Errorf("store.CreateTask %s: created event: %w", t.ID, err)
	}

	if rec.Key != "" {
		if rec.Status == 0 {
			rec.Status = 201
		}
		if rec.CreatedAt.IsZero() {
			rec.CreatedAt = t.CreatedAt
		}
		if rec.ExpiresAt.IsZero() {
			rec.ExpiresAt = rec.CreatedAt.Add(defaultIdempotencyTTL)
		}
		snapshot, err := json.Marshal(t)
		if err != nil {
			return domain.Task{}, false, fmt.Errorf("store.CreateTask %s: idempotency snapshot: %w", t.ID, err)
		}
		rec.ResponseJSON = snapshot
		if err := putIdempotencyTx(ctx, tx, rec); err != nil {
			return domain.Task{}, false, err
		}
	}

	if err := tx.Commit(); err != nil {
		return domain.Task{}, false, fmt.Errorf("store.CreateTask %s: commit: %w", t.ID, err)
	}
	return t, true, nil
}

func lookupIdempotentTask(ctx context.Context, tx *sql.Tx, rec domain.IdempotencyRecord) (domain.Task, bool, error) {
	var (
		hash     string
		response string
	)
	err := tx.QueryRowContext(ctx,
		`SELECT request_hash, response_json FROM idempotency_keys WHERE scope = ? AND key = ?`,
		rec.Scope, rec.Key,
	).Scan(&hash, &response)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return domain.Task{}, false, nil
	case err != nil:
		return domain.Task{}, false, fmt.Errorf("store.CreateTask: lookup idempotency: %w", err)
	}
	if hash != rec.RequestHash {
		return domain.Task{}, false, fmt.Errorf("store.CreateTask: %w", domain.ErrIdempotencyConflict)
	}
	var existing domain.Task
	if err := json.Unmarshal([]byte(response), &existing); err != nil {
		return domain.Task{}, false, fmt.Errorf("store.CreateTask: decode idempotent task: %w", err)
	}
	return existing, true, nil
}

// GetTask returns one task or domain.ErrNotFound.
func (d *DB) GetTask(ctx context.Context, id domain.TaskID) (domain.Task, error) {
	t, err := scanTask(d.read.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Task{}, fmt.Errorf("store.GetTask %s: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.GetTask %s: %w", id, err)
	}
	return t, nil
}

// ListTasks returns tasks ordered by (created_at, id) ascending and a next
// cursor. after is the id of the last task from the previous page.
func (d *DB) ListTasks(ctx context.Context, f domain.TaskFilter) ([]domain.Task, string, error) {
	where := []string{"1 = 1"}
	args := make([]any, 0, 6)
	if f.State != "" {
		where = append(where, "state = ?")
		args = append(args, string(f.State))
	}
	if f.ParentID != nil {
		where = append(where, "parent_id = ?")
		args = append(args, string(*f.ParentID))
	}
	if f.Issuer != "" {
		where = append(where, "issuer = ?")
		args = append(args, f.Issuer)
	}
	if f.After != "" {
		var created int64
		err := d.read.QueryRowContext(ctx, `SELECT created_at FROM tasks WHERE id = ?`, f.After).Scan(&created)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", fmt.Errorf("store.ListTasks: cursor %s: %w", f.After, domain.ErrNotFound)
		}
		if err != nil {
			return nil, "", fmt.Errorf("store.ListTasks: cursor %s: %w", f.After, err)
		}
		where = append(where, "(created_at > ? OR (created_at = ? AND id > ?))")
		args = append(args, created, created, f.After)
	}

	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	args = append(args, limit+1)

	rows, err := d.read.QueryContext(ctx,
		`SELECT `+taskColumns+` FROM tasks WHERE `+strings.Join(where, " AND ")+
			` ORDER BY created_at ASC, id ASC LIMIT ?`, args...)
	if err != nil {
		return nil, "", fmt.Errorf("store.ListTasks: %w", err)
	}
	defer rows.Close()

	out := make([]domain.Task, 0, limit)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, "", fmt.Errorf("store.ListTasks: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("store.ListTasks: %w", err)
	}

	next := ""
	if len(out) > limit {
		next = string(out[limit-1].ID)
		out = out[:limit]
	}
	return out, next, nil
}

// UpdateTask applies fn inside a write transaction, validates the state
// transition and bumps version. A stale expectVersion is domain.ErrConflict.
func (d *DB) UpdateTask(ctx context.Context, id domain.TaskID, expectVersion int64, fn func(*domain.Task) error) error {
	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.UpdateTask %s: begin: %w", id, err)
	}
	defer func() { _ = tx.Rollback() }()

	t, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("store.UpdateTask %s: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return fmt.Errorf("store.UpdateTask %s: %w", id, err)
	}
	if t.Version != expectVersion {
		return fmt.Errorf("store.UpdateTask %s: version %d, expected %d: %w", id, t.Version, expectVersion, domain.ErrConflict)
	}

	oldState := t.State
	if err := fn(&t); err != nil {
		return err
	}
	if t.State != oldState && !domain.CanTransition(oldState, t.State) {
		return fmt.Errorf("store.UpdateTask %s: %w: %s -> %s", id, domain.ErrInvalidTransition, oldState, t.State)
	}
	t.Version = expectVersion + 1
	t.UpdatedAt = time.Now().UTC()

	if err := updateTaskTx(ctx, tx, t, expectVersion); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.UpdateTask %s: commit: %w", id, err)
	}
	return nil
}

// CreateAttempt inserts one attempt row. The caller owns the ID and number.
func (d *DB) CreateAttempt(ctx context.Context, a domain.Attempt) error {
	if a.ID == "" || a.TaskID == "" {
		return fmt.Errorf("store.CreateAttempt: id and task id are required")
	}
	if a.State == "" {
		a.State = domain.AttemptDispatching
	}
	if a.CreatedAt.IsZero() {
		a.CreatedAt = time.Now().UTC()
	}
	if a.UpdatedAt.IsZero() {
		a.UpdatedAt = a.CreatedAt
	}
	args, err := attemptArgs(a)
	if err != nil {
		return fmt.Errorf("store.CreateAttempt %s: %w", a.ID, err)
	}
	_, err = d.write.ExecContext(ctx, `
INSERT INTO task_attempts (id, task_id, attempt_no, node_id, state, idempotency_key,
    runtime_session_id, runtime_turn_id, last_event_id, last_message_seq, dispatch_at,
    started_at, finished_at, result_json, error_json, usage_json, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, args...)
	if err != nil {
		return fmt.Errorf("store.CreateAttempt %s: %w", a.ID, err)
	}
	return nil
}

// UpdateAttempt updates an attempt only if its current state equals expectState.
func (d *DB) UpdateAttempt(ctx context.Context, a domain.Attempt, expectState domain.AttemptState) error {
	if a.ID == "" {
		return fmt.Errorf("store.UpdateAttempt: id is required")
	}
	a.UpdatedAt = time.Now().UTC()
	args, err := attemptArgs(a)
	if err != nil {
		return fmt.Errorf("store.UpdateAttempt %s: %w", a.ID, err)
	}
	res, err := d.write.ExecContext(ctx, `
UPDATE task_attempts SET
    task_id = ?, attempt_no = ?, node_id = ?, state = ?, idempotency_key = ?,
    runtime_session_id = ?, runtime_turn_id = ?, last_event_id = ?, last_message_seq = ?,
    dispatch_at = ?, started_at = ?, finished_at = ?, result_json = ?, error_json = ?,
    usage_json = ?, created_at = ?, updated_at = ?
WHERE id = ? AND state = ?`, append(args[1:], string(a.ID), string(expectState))...)
	if err != nil {
		return fmt.Errorf("store.UpdateAttempt %s: %w", a.ID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store.UpdateAttempt %s: %w", a.ID, err)
	}
	if n == 0 {
		return fmt.Errorf("store.UpdateAttempt %s: state %s: %w", a.ID, expectState, domain.ErrConflict)
	}
	return nil
}

// ListAttempts returns attempts ordered by attempt number.
func (d *DB) ListAttempts(ctx context.Context, taskID domain.TaskID) ([]domain.Attempt, error) {
	rows, err := d.read.QueryContext(ctx, `
SELECT id, task_id, attempt_no, node_id, state, idempotency_key, runtime_session_id,
    runtime_turn_id, last_event_id, last_message_seq, dispatch_at, started_at,
    finished_at, result_json, error_json, usage_json, created_at, updated_at
FROM task_attempts WHERE task_id = ? ORDER BY attempt_no ASC`, string(taskID))
	if err != nil {
		return nil, fmt.Errorf("store.ListAttempts %s: %w", taskID, err)
	}
	defer rows.Close()

	out := make([]domain.Attempt, 0)
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListAttempts %s: %w", taskID, err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListAttempts %s: %w", taskID, err)
	}
	return out, nil
}

// AppendTaskEvent assigns the next per-task sequence and inserts the event.
func (d *DB) AppendTaskEvent(ctx context.Context, e domain.TaskEvent) (int64, error) {
	if e.TaskID == "" {
		return 0, fmt.Errorf("store.AppendTaskEvent: task id is required")
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	payload := string(e.Payload)
	if payload == "" {
		payload = "{}"
	}
	var attempt any
	if e.AttemptID != nil {
		attempt = string(*e.AttemptID)
	}

	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store.AppendTaskEvent %s: begin: %w", e.TaskID, err)
	}
	defer func() { _ = tx.Rollback() }()

	seq, err := nextTaskEventSeqTx(ctx, tx, e.TaskID)
	if err != nil {
		return 0, fmt.Errorf("store.AppendTaskEvent %s: %w", e.TaskID, err)
	}
	if e.Seq != 0 {
		seq = e.Seq
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO task_events (task_id, seq, attempt_id, type, payload_json, created_at)
VALUES (?, ?, ?, ?, ?, ?)`,
		string(e.TaskID), seq, attempt, e.Type, payload, millis(e.CreatedAt),
	); err != nil {
		return 0, fmt.Errorf("store.AppendTaskEvent %s: %w", e.TaskID, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store.AppendTaskEvent %s: commit: %w", e.TaskID, err)
	}
	return seq, nil
}

// ListTaskEvents returns events with seq > after, oldest first.
func (d *DB) ListTaskEvents(ctx context.Context, id domain.TaskID, after int64, limit int) ([]domain.TaskEvent, int64, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	rows, err := d.read.QueryContext(ctx, `
SELECT task_id, seq, attempt_id, type, payload_json, created_at
FROM task_events WHERE task_id = ? AND seq > ? ORDER BY seq ASC LIMIT ?`,
		string(id), after, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("store.ListTaskEvents %s: %w", id, err)
	}
	defer rows.Close()

	out := make([]domain.TaskEvent, 0, limit)
	last := after
	for rows.Next() {
		var (
			e       domain.TaskEvent
			attempt sql.NullString
			payload string
			created int64
		)
		if err := rows.Scan(&e.TaskID, &e.Seq, &attempt, &e.Type, &payload, &created); err != nil {
			return nil, 0, fmt.Errorf("store.ListTaskEvents %s: %w", id, err)
		}
		if attempt.Valid {
			a := domain.AttemptID(attempt.String)
			e.AttemptID = &a
		}
		e.Payload = json.RawMessage(payload)
		e.CreatedAt = timeFromMillis(created)
		out = append(out, e)
		last = e.Seq
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("store.ListTaskEvents %s: %w", id, err)
	}
	return out, last, nil
}

// TaskEventPrunedThroughSeq returns the highest seq ever removed by retention
// for the task (0 when nothing has been pruned). A replay cursor below this
// value has lost events, which lets the SSE endpoint set
// X-Fleet-Replay-Truncated (§12.5, W-34).
func (d *DB) TaskEventPrunedThroughSeq(ctx context.Context, id domain.TaskID) (int64, error) {
	var seq int64
	if err := d.read.QueryRowContext(ctx, `
SELECT COALESCE((SELECT pruned_through_seq FROM task_event_state WHERE task_id = ?), 0)`,
		string(id)).Scan(&seq); err != nil {
		return 0, fmt.Errorf("store.TaskEventPrunedThroughSeq %s: %w", id, err)
	}
	return seq, nil
}

// PutIdempotency stores the first response for (scope, key); replays are
// ignored so a concurrent caller cannot rewrite the stored response.
func (d *DB) PutIdempotency(ctx context.Context, rec domain.IdempotencyRecord) error {
	now := time.Now().UTC()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = now
	}
	if rec.ExpiresAt.IsZero() {
		rec.ExpiresAt = rec.CreatedAt.Add(defaultIdempotencyTTL)
	}
	if _, err := d.write.ExecContext(ctx, `
INSERT INTO idempotency_keys (scope, key, request_hash, status, response_json, created_at, expires_at)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(scope, key) DO NOTHING`,
		rec.Scope, rec.Key, rec.RequestHash, rec.Status, string(rec.ResponseJSON),
		millis(rec.CreatedAt), millis(rec.ExpiresAt),
	); err != nil {
		return fmt.Errorf("store.PutIdempotency %s/%s: %w", rec.Scope, rec.Key, err)
	}
	return nil
}

// GetIdempotency returns a stored response or domain.ErrNotFound.
func (d *DB) GetIdempotency(ctx context.Context, scope, key string) (domain.IdempotencyRecord, error) {
	var (
		rec     domain.IdempotencyRecord
		body    string
		created int64
		expires int64
	)
	err := d.read.QueryRowContext(ctx, `
SELECT scope, key, request_hash, status, response_json, created_at, expires_at
FROM idempotency_keys WHERE scope = ? AND key = ?`, scope, key,
	).Scan(&rec.Scope, &rec.Key, &rec.RequestHash, &rec.Status, &body, &created, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.IdempotencyRecord{}, fmt.Errorf("store.GetIdempotency %s/%s: %w", scope, key, domain.ErrNotFound)
	}
	if err != nil {
		return domain.IdempotencyRecord{}, fmt.Errorf("store.GetIdempotency %s/%s: %w", scope, key, err)
	}
	rec.ResponseJSON = []byte(body)
	rec.CreatedAt = timeFromMillis(created)
	rec.ExpiresAt = timeFromMillis(expires)
	return rec, nil
}

func insertTaskTx(ctx context.Context, tx *sql.Tx, t domain.Task) error {
	args, err := taskArgs(t)
	if err != nil {
		return fmt.Errorf("store.CreateTask %s: %w", t.ID, err)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO tasks (`+taskColumns+`)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		args...,
	); err != nil {
		return fmt.Errorf("store.CreateTask %s: insert: %w", t.ID, err)
	}
	return nil
}

func updateTaskTx(ctx context.Context, tx *sql.Tx, t domain.Task, expectVersion int64) error {
	args, err := taskArgs(t)
	if err != nil {
		return fmt.Errorf("store.UpdateTask %s: %w", t.ID, err)
	}
	res, err := tx.ExecContext(ctx, `
UPDATE tasks SET
    parent_id = ?, root_id = ?, issuer = ?, source = ?, idempotency_key = ?, goal = ?,
    acceptance = ?, capabilities_json = ?, inputs_json = ?, priority = ?, state = ?,
    state_reason = ?, attempts = ?, max_attempts = ?, infra_failures = ?, max_infra_failures = ?, timeout_ms = ?, result_format = ?,
    aggregation = ?, assigned_node = ?, runtime_session_id = ?, runtime_turn_id = ?,
    result_json = ?, usage_total_json = ?, usage_winning_json = ?, last_error_json = ?,
    deadline = ?, next_attempt_at = ?, lease_owner = ?, lease_until = ?, version = ?,
    metadata_json = ?, created_at = ?, updated_at = ?, started_at = ?, finished_at = ?,
    min_runtime_version = ?
WHERE id = ? AND version = ?`,
		append(args[1:], string(t.ID), expectVersion)...,
	)
	if err != nil {
		return fmt.Errorf("store.UpdateTask %s: %w", t.ID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store.UpdateTask %s: %w", t.ID, err)
	}
	if n == 0 {
		return fmt.Errorf("store.UpdateTask %s: %w", t.ID, domain.ErrConflict)
	}
	return nil
}

func taskArgs(t domain.Task) ([]any, error) {
	caps, err := json.Marshal(t.Capabilities)
	if err != nil {
		return nil, fmt.Errorf("capabilities: %w", err)
	}
	inputs, err := json.Marshal(t.Inputs)
	if err != nil {
		return nil, fmt.Errorf("inputs: %w", err)
	}
	if t.Inputs == nil {
		inputs = []byte("[]")
	}
	metadata, err := json.Marshal(t.Metadata)
	if err != nil {
		return nil, fmt.Errorf("metadata: %w", err)
	}
	if t.Metadata == nil {
		metadata = []byte("{}")
	}
	result, err := marshalOptional(t.Result)
	if err != nil {
		return nil, fmt.Errorf("result: %w", err)
	}
	lastError, err := marshalOptional(t.LastError)
	if err != nil {
		return nil, fmt.Errorf("last error: %w", err)
	}
	usageTotal, err := json.Marshal(t.UsageTotal)
	if err != nil {
		return nil, fmt.Errorf("usage total: %w", err)
	}
	usageWinning, err := json.Marshal(t.UsageWinning)
	if err != nil {
		return nil, fmt.Errorf("usage winning: %w", err)
	}

	var parent any
	if t.ParentID != nil {
		parent = string(*t.ParentID)
	}
	var assigned any
	if t.AssignedNode != nil {
		assigned = string(*t.AssignedNode)
	}
	var timeout any
	if t.Timeout > 0 {
		timeout = t.Timeout.Milliseconds()
	}

	return []any{
		string(t.ID), parent, string(t.RootID), t.Issuer, t.Source, nullString(t.IdempotencyKey),
		t.Goal, t.Acceptance, string(caps), string(inputs), t.Priority, string(t.State),
		t.StateReason, t.Attempts, t.MaxAttempts, t.InfraFailures, t.MaxInfraFailures, timeout, t.ResultFormat, t.Aggregation,
		assigned, t.RuntimeSessionID, t.RuntimeTurnID, result, string(usageTotal),
		string(usageWinning), lastError, nullTime(t.Deadline), nullTime(t.NextAttemptAt),
		t.LeaseOwner, nullTime(t.LeaseUntil), t.Version, string(metadata), millis(t.CreatedAt),
		millis(t.UpdatedAt), nullTime(t.StartedAt), nullTime(t.FinishedAt),
		t.MinRuntimeVersion,
	}, nil
}

func scanTask(s scanner) (domain.Task, error) {
	var (
		t            domain.Task
		parent       sql.NullString
		assigned     sql.NullString
		idempotency  sql.NullString
		caps         string
		inputs       string
		timeoutMS    sql.NullInt64
		result       sql.NullString
		usageTotal   sql.NullString
		usageWinning sql.NullString
		lastError    sql.NullString
		deadline     sql.NullInt64
		nextAttempt  sql.NullInt64
		leaseUntil   sql.NullInt64
		metadata     string
		created      int64
		updated      int64
		started      sql.NullInt64
		finished     sql.NullInt64
		minRuntime   string
	)
	if err := s.Scan(
		&t.ID, &parent, &t.RootID, &t.Issuer, &t.Source, &idempotency, &t.Goal,
		&t.Acceptance, &caps, &inputs, &t.Priority, &t.State, &t.StateReason, &t.Attempts,
		&t.MaxAttempts, &t.InfraFailures, &t.MaxInfraFailures, &timeoutMS, &t.ResultFormat, &t.Aggregation, &assigned,
		&t.RuntimeSessionID, &t.RuntimeTurnID, &result, &usageTotal, &usageWinning,
		&lastError, &deadline, &nextAttempt, &t.LeaseOwner, &leaseUntil, &t.Version,
		&metadata, &created, &updated, &started, &finished, &minRuntime,
	); err != nil {
		return domain.Task{}, err
	}

	if parent.Valid {
		id := domain.TaskID(parent.String)
		t.ParentID = &id
	}
	if idempotency.Valid {
		t.IdempotencyKey = idempotency.String
	}
	if assigned.Valid {
		id := domain.NodeID(assigned.String)
		t.AssignedNode = &id
	}
	if err := json.Unmarshal([]byte(caps), &t.Capabilities); err != nil {
		return domain.Task{}, fmt.Errorf("capabilities: %w", err)
	}
	if inputs != "" && inputs != "[]" {
		if err := json.Unmarshal([]byte(inputs), &t.Inputs); err != nil {
			return domain.Task{}, fmt.Errorf("inputs: %w", err)
		}
	}
	if timeoutMS.Valid && timeoutMS.Int64 > 0 {
		t.Timeout = time.Duration(timeoutMS.Int64) * time.Millisecond
	}
	if result.Valid && result.String != "" {
		var r domain.TaskResult
		if err := json.Unmarshal([]byte(result.String), &r); err != nil {
			return domain.Task{}, fmt.Errorf("result: %w", err)
		}
		t.Result = &r
	}
	if usageTotal.Valid && usageTotal.String != "" {
		if err := json.Unmarshal([]byte(usageTotal.String), &t.UsageTotal); err != nil {
			return domain.Task{}, fmt.Errorf("usage total: %w", err)
		}
	}
	if usageWinning.Valid && usageWinning.String != "" {
		if err := json.Unmarshal([]byte(usageWinning.String), &t.UsageWinning); err != nil {
			return domain.Task{}, fmt.Errorf("usage winning: %w", err)
		}
	}
	if lastError.Valid && lastError.String != "" {
		var e domain.TaskError
		if err := json.Unmarshal([]byte(lastError.String), &e); err != nil {
			return domain.Task{}, fmt.Errorf("last error: %w", err)
		}
		t.LastError = &e
	}
	if deadline.Valid {
		v := timeFromMillis(deadline.Int64)
		t.Deadline = &v
	}
	if nextAttempt.Valid {
		v := timeFromMillis(nextAttempt.Int64)
		t.NextAttemptAt = &v
	}
	if leaseUntil.Valid {
		v := timeFromMillis(leaseUntil.Int64)
		t.LeaseUntil = &v
	}
	if metadata != "" && metadata != "{}" {
		if err := json.Unmarshal([]byte(metadata), &t.Metadata); err != nil {
			return domain.Task{}, fmt.Errorf("metadata: %w", err)
		}
	}
	if t.Metadata == nil {
		t.Metadata = map[string]string{}
	}
	t.CreatedAt = timeFromMillis(created)
	t.UpdatedAt = timeFromMillis(updated)
	if started.Valid {
		v := timeFromMillis(started.Int64)
		t.StartedAt = &v
	}
	if finished.Valid {
		v := timeFromMillis(finished.Int64)
		t.FinishedAt = &v
	}
	t.MinRuntimeVersion = minRuntime
	return t, nil
}

func attemptArgs(a domain.Attempt) ([]any, error) {
	result, err := marshalOptional(a.Result)
	if err != nil {
		return nil, fmt.Errorf("result: %w", err)
	}
	lastError, err := marshalOptional(a.Error)
	if err != nil {
		return nil, fmt.Errorf("error: %w", err)
	}
	usage, err := json.Marshal(a.Usage)
	if err != nil {
		return nil, fmt.Errorf("usage: %w", err)
	}
	return []any{
		string(a.ID), string(a.TaskID), a.Number, string(a.NodeID), string(a.State),
		a.IdempotencyKey, a.RuntimeSessionID, a.RuntimeTurnID, a.LastEventID,
		a.LastMessageSeq, nullTime(a.DispatchAt), nullTime(a.StartedAt), nullTime(a.FinishedAt),
		result, lastError, string(usage), millis(a.CreatedAt), millis(a.UpdatedAt),
	}, nil
}

func scanAttempt(s scanner) (domain.Attempt, error) {
	var (
		a         domain.Attempt
		result    sql.NullString
		lastError sql.NullString
		usage     sql.NullString
		dispatch  sql.NullInt64
		started   sql.NullInt64
		finished  sql.NullInt64
		created   int64
		updated   int64
	)
	if err := s.Scan(
		&a.ID, &a.TaskID, &a.Number, &a.NodeID, &a.State, &a.IdempotencyKey,
		&a.RuntimeSessionID, &a.RuntimeTurnID, &a.LastEventID, &a.LastMessageSeq,
		&dispatch, &started, &finished, &result, &lastError, &usage, &created, &updated,
	); err != nil {
		return domain.Attempt{}, err
	}
	if dispatch.Valid {
		v := timeFromMillis(dispatch.Int64)
		a.DispatchAt = &v
	}
	if started.Valid {
		v := timeFromMillis(started.Int64)
		a.StartedAt = &v
	}
	if finished.Valid {
		v := timeFromMillis(finished.Int64)
		a.FinishedAt = &v
	}
	if result.Valid && result.String != "" {
		var r domain.TaskResult
		if err := json.Unmarshal([]byte(result.String), &r); err != nil {
			return domain.Attempt{}, fmt.Errorf("result: %w", err)
		}
		a.Result = &r
	}
	if lastError.Valid && lastError.String != "" {
		var e domain.TaskError
		if err := json.Unmarshal([]byte(lastError.String), &e); err != nil {
			return domain.Attempt{}, fmt.Errorf("error: %w", err)
		}
		a.Error = &e
	}
	if usage.Valid && usage.String != "" {
		if err := json.Unmarshal([]byte(usage.String), &a.Usage); err != nil {
			return domain.Attempt{}, fmt.Errorf("usage: %w", err)
		}
	}
	a.CreatedAt = timeFromMillis(created)
	a.UpdatedAt = timeFromMillis(updated)
	return a, nil
}

func putIdempotencyTx(ctx context.Context, tx *sql.Tx, rec domain.IdempotencyRecord) error {
	if _, err := tx.ExecContext(ctx, `
INSERT INTO idempotency_keys (scope, key, request_hash, status, response_json, created_at, expires_at)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
		rec.Scope, rec.Key, rec.RequestHash, rec.Status, string(rec.ResponseJSON),
		millis(rec.CreatedAt), millis(rec.ExpiresAt),
	); err != nil {
		return fmt.Errorf("store.CreateTask: idempotency insert: %w", err)
	}
	return nil
}

func marshalOptional(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Ptr && rv.IsNil() {
		return nil, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

func nullString(s string) any {
	if s == "" {
		return nil
	}
	return s
}
