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

const migrationColumns = `id, task_id, attempt_id, from_node, to_node, mode, state,
	bundle_ref, last_error, created_at, updated_at, completed_at`

// CreateMigration inserts a session_migrations row in its planned state.
// Idempotency is the caller's responsibility (a duplicate handoff should
// return the existing completed migration instead of creating a new session).
func (d *DB) CreateMigration(ctx context.Context, m domain.Migration) error {
	if m.ID == "" || m.TaskID == "" {
		return fmt.Errorf("store.CreateMigration: id and task id are required")
	}
	if m.Mode == "" {
		m.Mode = domain.MigrationLogical
	}
	if m.State == "" {
		m.State = domain.MigrationPlanned
	}
	now := time.Now().UTC()
	if m.CreatedAt.IsZero() {
		m.CreatedAt = now
	}
	if m.UpdatedAt.IsZero() {
		m.UpdatedAt = m.CreatedAt
	}
	if m.FromNode == "" || m.ToNode == "" {
		return fmt.Errorf("store.CreateMigration %s: from and to nodes are required", m.ID)
	}
	_, err := d.write.ExecContext(ctx, `
INSERT INTO session_migrations (id, task_id, attempt_id, from_node, to_node, mode, state,
    bundle_ref, last_error, created_at, updated_at, completed_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		string(m.ID), string(m.TaskID), nullableAttempt(m.AttemptID), string(m.FromNode),
		string(m.ToNode), string(m.Mode), string(m.State), m.BundleRef, m.LastError,
		millis(m.CreatedAt), millis(m.UpdatedAt), nullableTime(m.CompletedAt),
	)
	if err != nil {
		return fmt.Errorf("store.CreateMigration %s: %w", m.ID, err)
	}
	return nil
}

// UpdateMigration rewrites a migration row by id. Callers use the state
// field for progress (planned → extracting → seeding → verifying → completed
// or failed) and record last_error on failure.
func (d *DB) UpdateMigration(ctx context.Context, m domain.Migration) error {
	if m.ID == "" {
		return fmt.Errorf("store.UpdateMigration: id is required")
	}
	if m.TaskID == "" {
		return fmt.Errorf("store.UpdateMigration %s: task id is required", m.ID)
	}
	if m.UpdatedAt.IsZero() {
		m.UpdatedAt = time.Now().UTC()
	}
	res, err := d.write.ExecContext(ctx, `
UPDATE session_migrations SET
    task_id = ?, attempt_id = ?, from_node = ?, to_node = ?, mode = ?, state = ?,
    bundle_ref = ?, last_error = ?, created_at = ?, updated_at = ?, completed_at = ?
WHERE id = ?`,
		string(m.TaskID), nullableAttempt(m.AttemptID), string(m.FromNode), string(m.ToNode),
		string(m.Mode), string(m.State), m.BundleRef, m.LastError,
		millis(m.CreatedAt), millis(m.UpdatedAt), nullableTime(m.CompletedAt), string(m.ID),
	)
	if err != nil {
		return fmt.Errorf("store.UpdateMigration %s: %w", m.ID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store.UpdateMigration %s: %w", m.ID, err)
	}
	if n == 0 {
		return fmt.Errorf("store.UpdateMigration %s: %w", m.ID, domain.ErrNotFound)
	}
	return nil
}

// GetMigration returns one migration record or domain.ErrNotFound.
func (d *DB) GetMigration(ctx context.Context, id domain.MigrationID) (domain.Migration, error) {
	m, err := scanMigration(d.read.QueryRowContext(ctx,
		`SELECT `+migrationColumns+` FROM session_migrations WHERE id = ?`, string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Migration{}, fmt.Errorf("store.GetMigration %s: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Migration{}, fmt.Errorf("store.GetMigration %s: %w", id, err)
	}
	return m, nil
}

// ListMigrations returns a task's migrations oldest first.
func (d *DB) ListMigrations(ctx context.Context, taskID domain.TaskID) ([]domain.Migration, error) {
	rows, err := d.read.QueryContext(ctx, `
SELECT `+migrationColumns+` FROM session_migrations
WHERE task_id = ? ORDER BY created_at ASC, id ASC`, string(taskID))
	if err != nil {
		return nil, fmt.Errorf("store.ListMigrations %s: %w", taskID, err)
	}
	defer rows.Close()

	out := make([]domain.Migration, 0)
	for rows.Next() {
		m, err := scanMigration(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListMigrations %s: %w", taskID, err)
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListMigrations %s: %w", taskID, err)
	}
	return out, nil
}

// MigrationCommit is the atomic handoff transaction: the new attempt is
// inserted, the old attempt becomes lost, the task switches session/node and
// version, the migration record becomes completed, and one task.migrated
// event is appended. Any CAS mismatch rolls everything back.
type MigrationCommit struct {
	TaskID        domain.TaskID
	ExpectVersion int64
	OldAttemptID  domain.AttemptID
	Migration     domain.Migration
	NewAttempt    domain.Attempt
	Apply         func(*domain.Task) error
	EventPayload  []byte
}

// CommitMigration executes a logical-handoff commit transaction.
func (d *DB) CommitMigration(ctx context.Context, c MigrationCommit) (domain.Task, error) {
	if c.TaskID == "" || c.OldAttemptID == "" {
		return domain.Task{}, fmt.Errorf("store.CommitMigration: task and old attempt are required")
	}
	if c.NewAttempt.TaskID == "" {
		c.NewAttempt.TaskID = c.TaskID
	}
	if c.NewAttempt.TaskID != c.TaskID {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: new attempt task %s does not match", c.TaskID, c.NewAttempt.TaskID)
	}
	if c.NewAttempt.ID == "" || c.NewAttempt.NodeID == "" {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: new attempt id and node are required", c.TaskID)
	}
	if c.Migration.ID == "" {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: migration id is required", c.TaskID)
	}

	now := time.Now().UTC()
	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: begin: %w", c.TaskID, err)
	}
	defer func() { _ = tx.Rollback() }()

	t, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = ?`, string(c.TaskID)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: %w", c.TaskID, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: %w", c.TaskID, err)
	}
	if t.Version != c.ExpectVersion {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: version %d, expected %d: %w", c.TaskID, t.Version, c.ExpectVersion, domain.ErrConflict)
	}

	old, err := scanAttempt(tx.QueryRowContext(ctx, `SELECT id, task_id, attempt_no, node_id, state, idempotency_key, runtime_session_id,
    runtime_turn_id, last_event_id, last_message_seq, dispatch_at, started_at,
    finished_at, result_json, error_json, usage_json, created_at, updated_at
FROM task_attempts WHERE id = ?`, string(c.OldAttemptID)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: old attempt: %w", c.TaskID, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: old attempt: %w", c.TaskID, err)
	}
	if old.TaskID != c.TaskID {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: old attempt belongs to %s", c.TaskID, old.TaskID)
	}
	if domain.IsTerminalAttemptState(old.State) && old.State != domain.AttemptLost {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: old attempt is %s: %w", c.TaskID, old.State, domain.ErrConflict)
	}
	if !domain.IsTerminalAttemptState(old.State) {
		if _, err := tx.ExecContext(ctx, `
UPDATE task_attempts SET state = ?, finished_at = COALESCE(finished_at, ?), updated_at = ?
WHERE id = ? AND state = ?`,
			string(domain.AttemptLost), millis(now), millis(now), string(old.ID), string(old.State),
		); err != nil {
			return domain.Task{}, fmt.Errorf("store.CommitMigration %s: old attempt: %w", c.TaskID, err)
		}
	}

	if c.NewAttempt.State == "" {
		c.NewAttempt.State = domain.AttemptRunning
	}
	if c.NewAttempt.CreatedAt.IsZero() {
		c.NewAttempt.CreatedAt = now
	}
	c.NewAttempt.UpdatedAt = now
	if c.NewAttempt.StartedAt == nil {
		c.NewAttempt.StartedAt = &now
	}
	if c.NewAttempt.Number <= 0 {
		c.NewAttempt.Number = old.Number + 1
	}
	args, err := attemptArgs(c.NewAttempt)
	if err != nil {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: new attempt: %w", c.TaskID, err)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO task_attempts (id, task_id, attempt_no, node_id, state, idempotency_key,
    runtime_session_id, runtime_turn_id, last_event_id, last_message_seq, dispatch_at,
    started_at, finished_at, result_json, error_json, usage_json, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, args...); err != nil {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: new attempt: %w", c.TaskID, err)
	}

	oldState := t.State
	if c.Apply != nil {
		if err := c.Apply(&t); err != nil {
			return domain.Task{}, err
		}
	}
	if t.State != oldState && !domain.CanTransition(oldState, t.State) {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: %w: %s -> %s", c.TaskID, domain.ErrInvalidTransition, oldState, t.State)
	}
	t.Version = c.ExpectVersion + 1
	t.UpdatedAt = now
	if err := updateTaskTx(ctx, tx, t, c.ExpectVersion); err != nil {
		return domain.Task{}, err
	}

	c.Migration.TaskID = c.TaskID
	c.Migration.State = domain.MigrationCompleted
	oldAttemptID := c.OldAttemptID
	if c.Migration.AttemptID == nil {
		c.Migration.AttemptID = &oldAttemptID
	}
	c.Migration.UpdatedAt = now
	if c.Migration.CompletedAt == nil {
		c.Migration.CompletedAt = &now
	}
	if c.Migration.CreatedAt.IsZero() {
		c.Migration.CreatedAt = now
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO session_migrations (id, task_id, attempt_id, from_node, to_node, mode, state,
    bundle_ref, last_error, created_at, updated_at, completed_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
    task_id = excluded.task_id, attempt_id = excluded.attempt_id,
    from_node = excluded.from_node, to_node = excluded.to_node, mode = excluded.mode,
    state = excluded.state, bundle_ref = excluded.bundle_ref,
    last_error = excluded.last_error, updated_at = excluded.updated_at,
    completed_at = excluded.completed_at`,
		string(c.Migration.ID), string(c.Migration.TaskID), nullableAttempt(c.Migration.AttemptID),
		string(c.Migration.FromNode), string(c.Migration.ToNode), string(c.Migration.Mode),
		string(c.Migration.State), c.Migration.BundleRef, c.Migration.LastError,
		millis(c.Migration.CreatedAt), millis(c.Migration.UpdatedAt), nullableTime(c.Migration.CompletedAt),
	); err != nil {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: migration row: %w", c.TaskID, err)
	}

	payload := c.EventPayload
	if len(payload) == 0 {
		payload, _ = json.Marshal(map[string]any{
			"migration_id": string(c.Migration.ID),
			"mode":         string(c.Migration.Mode),
			"from_node":    string(c.Migration.FromNode),
			"to_node":      string(c.Migration.ToNode),
			"session_id":   c.NewAttempt.RuntimeSessionID,
			"turn_id":      c.NewAttempt.RuntimeTurnID,
		})
	}
	newAttemptID := c.NewAttempt.ID
	if _, err := insertEventTx(ctx, tx, c.TaskID, &newAttemptID, domain.EventTaskMigrated, payload, now); err != nil {
		return domain.Task{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Task{}, fmt.Errorf("store.CommitMigration %s: commit: %w", c.TaskID, err)
	}
	return t, nil
}

// FindCompletedMigration returns the newest completed migration for the given
// task and old attempt, if any. It backs handoff idempotency: re-running the
// same handoff returns the existing session instead of creating a second one.
func (d *DB) FindCompletedMigration(ctx context.Context, taskID domain.TaskID, oldAttemptID domain.AttemptID) (domain.Migration, bool, error) {
	m, err := scanMigration(d.read.QueryRowContext(ctx, `
SELECT `+migrationColumns+` FROM session_migrations
WHERE task_id = ? AND attempt_id = ? AND state = ?
ORDER BY created_at DESC, id DESC LIMIT 1`,
		string(taskID), string(oldAttemptID), string(domain.MigrationCompleted)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Migration{}, false, nil
	}
	if err != nil {
		return domain.Migration{}, false, fmt.Errorf("store.FindCompletedMigration %s: %w", taskID, err)
	}
	return m, true, nil
}

func scanMigration(s scanner) (domain.Migration, error) {
	var (
		m         domain.Migration
		attemptID sql.NullString
		bundleRef sql.NullString
		lastError sql.NullString
		created   int64
		updated   int64
		completed sql.NullInt64
	)
	if err := s.Scan(
		&m.ID, &m.TaskID, &attemptID, &m.FromNode, &m.ToNode, &m.Mode, &m.State,
		&bundleRef, &lastError, &created, &updated, &completed,
	); err != nil {
		return domain.Migration{}, err
	}
	if attemptID.Valid && attemptID.String != "" {
		v := domain.AttemptID(attemptID.String)
		m.AttemptID = &v
	}
	m.BundleRef = bundleRef.String
	m.LastError = lastError.String
	if created > 0 {
		m.CreatedAt = timeFromMillis(created)
	}
	if updated > 0 {
		m.UpdatedAt = timeFromMillis(updated)
	}
	if completed.Valid {
		v := timeFromMillis(completed.Int64)
		m.CompletedAt = &v
	}
	return m, nil
}

func nullableAttempt(id *domain.AttemptID) any {
	if id == nil {
		return nil
	}
	return string(*id)
}

func nullableTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return millis(*t)
}
