package store

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// WALCheckpointResult mirrors the three columns returned by
// PRAGMA wal_checkpoint(TRUNCATE): whether the checkpoint was blocked, the WAL
// frame count and how many frames were checkpointed.
type WALCheckpointResult struct {
	Busy         int
	LogFrames    int
	Checkpointed int
}

// CheckIntegrity runs SQLite PRAGMA quick_check (quick=true) or integrity_check
// against the database. Any non-"ok" row fails with an error naming the DB path
// so startup can refuse a corrupt database (§11.6).
func (d *DB) CheckIntegrity(ctx context.Context, quick bool) error {
	pragma := "PRAGMA integrity_check"
	if quick {
		pragma = "PRAGMA quick_check"
	}
	rows, err := d.write.QueryContext(ctx, pragma)
	if err != nil {
		return fmt.Errorf("store: integrity check %s: %w", d.path, err)
	}
	defer rows.Close()

	var problems []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return fmt.Errorf("store: integrity check %s: %w", d.path, err)
		}
		if line != "ok" {
			problems = append(problems, line)
			if len(problems) >= 5 {
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("store: integrity check %s: %w", d.path, err)
	}
	if len(problems) > 0 {
		return fmt.Errorf("store: database %s failed integrity check: %s", d.path, strings.Join(problems, "; "))
	}
	return nil
}

// CheckpointWAL runs PRAGMA wal_checkpoint(TRUNCATE) (§11.5) to bound WAL
// growth after batches of writes. A busy result is reported to the caller
// without turning a successful PRAGMA into an error.
func (d *DB) CheckpointWAL(ctx context.Context) (WALCheckpointResult, error) {
	rows, err := d.write.QueryContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
	if err != nil {
		return WALCheckpointResult{}, fmt.Errorf("store: wal_checkpoint: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return WALCheckpointResult{}, fmt.Errorf("store: wal_checkpoint: %w", err)
		}
		return WALCheckpointResult{}, fmt.Errorf("store: wal_checkpoint returned no row")
	}
	var res WALCheckpointResult
	if err := rows.Scan(&res.Busy, &res.LogFrames, &res.Checkpointed); err != nil {
		return WALCheckpointResult{}, fmt.Errorf("store: wal_checkpoint: %w", err)
	}
	if err := rows.Err(); err != nil {
		return WALCheckpointResult{}, fmt.Errorf("store: wal_checkpoint: %w", err)
	}
	return res, nil
}

// Backup creates a consistent online snapshot of the database at dest using
// VACUUM INTO (§11.6). It refuses to overwrite an existing file, writes via a
// temporary file in the destination directory and leaves the backup 0600.
func (d *DB) Backup(ctx context.Context, dest string) error {
	if strings.TrimSpace(dest) == "" {
		return fmt.Errorf("store: backup destination is required")
	}
	if _, err := os.Stat(dest); err == nil {
		return fmt.Errorf("store: backup destination %s already exists", dest)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("store: backup destination %s: %w", dest, err)
	}
	dir := filepath.Dir(dest)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("store: backup create directory %s: %w", dir, err)
	}
	tmp := fmt.Sprintf("%s.tmp-%d", dest, time.Now().UnixNano())
	if _, err := os.Stat(tmp); err == nil {
		return fmt.Errorf("store: backup temporary path %s already exists", tmp)
	}
	_, err := d.write.ExecContext(ctx, "VACUUM INTO "+sqliteStringLiteral(tmp))
	if err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("store: backup to %s: %w", dest, err)
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("store: backup chmod %s: %w", dest, err)
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("store: backup move to %s: %w", dest, err)
	}
	return nil
}

func sqliteStringLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func clampCleanupBatch(limit int) int {
	if limit <= 0 {
		return 1000
	}
	if limit > 1000 {
		return 1000
	}
	return limit
}

// PruneTaskEvents deletes at most limit task_events rows older than cutoff
// (§11.5: batches of <=1000, indexed by created_at) and advances the per-task
// retention watermark in the same transaction so SSE replay can detect lost
// events and next-seq stays monotonic (W-34). It returns rows deleted; callers
// loop until it returns fewer than limit.
func (d *DB) PruneTaskEvents(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	limit = clampCleanupBatch(limit)
	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store: prune task_events: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
SELECT rowid, task_id, seq FROM task_events
WHERE created_at < ? ORDER BY created_at ASC, rowid ASC LIMIT ?`, millis(cutoff), limit)
	if err != nil {
		return 0, fmt.Errorf("store: prune task_events: select: %w", err)
	}
	var (
		rowids    []int64
		maxByTask = make(map[string]int64)
	)
	for rows.Next() {
		var (
			rowid  int64
			taskID string
			seq    int64
		)
		if err := rows.Scan(&rowid, &taskID, &seq); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("store: prune task_events: scan: %w", err)
		}
		rowids = append(rowids, rowid)
		if seq > maxByTask[taskID] {
			maxByTask[taskID] = seq
		}
	}
	if err := rows.Close(); err != nil {
		return 0, fmt.Errorf("store: prune task_events: close: %w", err)
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("store: prune task_events: %w", err)
	}
	if len(rowids) == 0 {
		return 0, nil
	}

	placeholders := make([]string, len(rowids))
	args := make([]any, len(rowids))
	for i, rowid := range rowids {
		placeholders[i] = "?"
		args[i] = rowid
	}
	res, err := tx.ExecContext(ctx,
		`DELETE FROM task_events WHERE rowid IN (`+strings.Join(placeholders, ",")+`)`, args...)
	if err != nil {
		return 0, fmt.Errorf("store: prune task_events: delete: %w", err)
	}
	for taskID, seq := range maxByTask {
		if _, err := tx.ExecContext(ctx, `
INSERT INTO task_event_state (task_id, pruned_through_seq) VALUES (?, ?)
ON CONFLICT(task_id) DO UPDATE SET
    pruned_through_seq = MAX(pruned_through_seq, excluded.pruned_through_seq)`,
			taskID, seq,
		); err != nil {
			return 0, fmt.Errorf("store: prune task_events: watermark %s: %w", taskID, err)
		}
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: prune task_events: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store: prune task_events: commit: %w", err)
	}
	return n, nil
}

// DeleteExpiredIdempotencyKeys deletes at most limit rows whose expires_at is
// at or before now (§11.5: 24h TTL swept in batches).
func (d *DB) DeleteExpiredIdempotencyKeys(ctx context.Context, now time.Time, limit int) (int64, error) {
	limit = clampCleanupBatch(limit)
	res, err := d.write.ExecContext(ctx, `
DELETE FROM idempotency_keys
WHERE rowid IN (
    SELECT rowid FROM idempotency_keys WHERE expires_at <= ? ORDER BY expires_at ASC, rowid ASC LIMIT ?
)`, millis(now), limit)
	if err != nil {
		return 0, fmt.Errorf("store: delete expired idempotency keys: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: delete expired idempotency keys: %w", err)
	}
	return n, nil
}

// ArchivedArtifact is the JSONL representation of one artifacts row.
type ArchivedArtifact struct {
	ID        string          `json:"id"`
	TaskID    string          `json:"task_id"`
	AttemptID *string         `json:"attempt_id,omitempty"`
	Kind      string          `json:"kind"`
	URI       string          `json:"uri"`
	SHA256    string          `json:"sha256"`
	Size      int64           `json:"size"`
	Verified  bool            `json:"verified"`
	Metadata  json.RawMessage `json:"metadata"`
	CreatedAt time.Time       `json:"created_at"`
}

// ArchivedTask is one JSONL line written before a terminal task is deleted
// from SQLite. It includes every child row that cascades with the task.
type ArchivedTask struct {
	ArchivedAt time.Time          `json:"archived_at"`
	Task       domain.Task        `json:"task"`
	Attempts   []domain.Attempt   `json:"attempts"`
	Events     []domain.TaskEvent `json:"events"`
	Migrations []domain.Migration `json:"migrations"`
	Artifacts  []ArchivedArtifact `json:"artifacts"`
}

// TaskArchiveResult reports one archive-and-delete batch.
type TaskArchiveResult struct {
	Archived    int64
	Deleted     int64
	ArchivePath string
}

// ArchiveAndDeleteTerminalTasks archives at most limit terminal tasks
// (succeeded/failed/cancelled) whose finish/update time is before cutoff to a
// new JSONL file in archiveDir, then deletes them (cascading attempts, events,
// migrations and artifacts) in one transaction. Active or non-terminal tasks
// are never selected. If archive writing fails nothing is deleted; a failed
// commit removes the just-written archive file.
func (d *DB) ArchiveAndDeleteTerminalTasks(ctx context.Context, cutoff time.Time, archiveDir string, limit int) (TaskArchiveResult, error) {
	if strings.TrimSpace(archiveDir) == "" {
		return TaskArchiveResult{}, fmt.Errorf("store: archive directory is required")
	}
	limit = clampCleanupBatch(limit)

	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: begin: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	cutoffMS := millis(cutoff)
	rows, err := tx.QueryContext(ctx, `
SELECT `+taskColumns+` FROM tasks
WHERE state IN (?, ?, ?)
  AND COALESCE(finished_at, updated_at) < ?
  AND NOT EXISTS (
      SELECT 1 FROM tasks child
      WHERE child.parent_id = tasks.id AND child.state NOT IN (?, ?, ?)
  )
ORDER BY COALESCE(finished_at, updated_at) ASC, id ASC
LIMIT ?`,
		string(domain.TaskSucceeded), string(domain.TaskFailed), string(domain.TaskCancelled), cutoffMS,
		string(domain.TaskSucceeded), string(domain.TaskFailed), string(domain.TaskCancelled), limit)
	if err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: select: %w", err)
	}
	var tasks []domain.Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			rows.Close()
			return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: scan: %w", err)
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: select: %w", err)
	}
	rows.Close()
	if len(tasks) == 0 {
		if err := tx.Commit(); err != nil {
			return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: commit: %w", err)
		}
		committed = true
		return TaskArchiveResult{}, nil
	}

	now := time.Now().UTC()
	lines := make([]ArchivedTask, 0, len(tasks))
	for _, t := range tasks {
		line, err := loadArchivedTaskTx(ctx, tx, t, now)
		if err != nil {
			return TaskArchiveResult{}, err
		}
		lines = append(lines, line)
	}

	if err := os.MkdirAll(archiveDir, 0o700); err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: mkdir %s: %w", archiveDir, err)
	}
	tmpFile, err := os.CreateTemp(archiveDir, "tasks-*.jsonl.tmp")
	if err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: create file: %w", err)
	}
	tmpPath := tmpFile.Name()
	finalPath := strings.TrimSuffix(tmpPath, ".tmp")
	failed := true
	archiveWritten := false
	defer func() {
		if failed {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			if archiveWritten {
				_ = os.Remove(finalPath)
			}
		}
	}()

	w := bufio.NewWriter(tmpFile)
	for _, line := range lines {
		body, err := json.Marshal(line)
		if err != nil {
			return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: encode: %w", err)
		}
		if _, err := w.Write(body); err != nil {
			return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: write: %w", err)
		}
		if err := w.WriteByte('\n'); err != nil {
			return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: write: %w", err)
		}
	}
	if err := w.Flush(); err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: flush: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: sync: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: close: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: chmod: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: rename: %w", err)
	}
	archiveWritten = true

	var deleted int64
	for _, t := range tasks {
		res, err := tx.ExecContext(ctx, `
DELETE FROM tasks
WHERE id = ? AND state IN (?, ?, ?) AND COALESCE(finished_at, updated_at) < ?`,
			string(t.ID), string(domain.TaskSucceeded), string(domain.TaskFailed), string(domain.TaskCancelled), cutoffMS)
		if err != nil {
			return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: delete %s: %w", t.ID, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: delete %s: %w", t.ID, err)
		}
		if n != 1 {
			return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: delete %s affected %d rows: %w", t.ID, n, domain.ErrConflict)
		}
		deleted++
	}
	if err := tx.Commit(); err != nil {
		return TaskArchiveResult{}, fmt.Errorf("store: archive tasks: commit: %w", err)
	}
	committed = true
	failed = false
	return TaskArchiveResult{Archived: int64(len(lines)), Deleted: deleted, ArchivePath: finalPath}, nil
}

func loadArchivedTaskTx(ctx context.Context, tx *sql.Tx, t domain.Task, archivedAt time.Time) (ArchivedTask, error) {
	line := ArchivedTask{
		ArchivedAt: archivedAt,
		Task:       t,
		Attempts:   make([]domain.Attempt, 0),
		Events:     make([]domain.TaskEvent, 0),
		Migrations: make([]domain.Migration, 0),
		Artifacts:  make([]ArchivedArtifact, 0),
	}

	rows, err := tx.QueryContext(ctx, `
SELECT id, task_id, attempt_no, node_id, state, idempotency_key, runtime_session_id,
    runtime_turn_id, last_event_id, last_message_seq, dispatch_at, started_at,
    finished_at, result_json, error_json, usage_json, created_at, updated_at
FROM task_attempts WHERE task_id = ? ORDER BY attempt_no ASC`, string(t.ID))
	if err != nil {
		return ArchivedTask{}, fmt.Errorf("store: archive tasks: attempts %s: %w", t.ID, err)
	}
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			rows.Close()
			return ArchivedTask{}, fmt.Errorf("store: archive tasks: attempts %s: %w", t.ID, err)
		}
		line.Attempts = append(line.Attempts, a)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return ArchivedTask{}, fmt.Errorf("store: archive tasks: attempts %s: %w", t.ID, err)
	}
	rows.Close()

	rows, err = tx.QueryContext(ctx, `
SELECT task_id, seq, attempt_id, type, payload_json, created_at
FROM task_events WHERE task_id = ? ORDER BY seq ASC`, string(t.ID))
	if err != nil {
		return ArchivedTask{}, fmt.Errorf("store: archive tasks: events %s: %w", t.ID, err)
	}
	for rows.Next() {
		var (
			e       domain.TaskEvent
			attempt sql.NullString
			payload string
			created int64
		)
		if err := rows.Scan(&e.TaskID, &e.Seq, &attempt, &e.Type, &payload, &created); err != nil {
			rows.Close()
			return ArchivedTask{}, fmt.Errorf("store: archive tasks: events %s: %w", t.ID, err)
		}
		if attempt.Valid {
			a := domain.AttemptID(attempt.String)
			e.AttemptID = &a
		}
		e.Payload = json.RawMessage(payload)
		e.CreatedAt = timeFromMillis(created)
		line.Events = append(line.Events, e)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return ArchivedTask{}, fmt.Errorf("store: archive tasks: events %s: %w", t.ID, err)
	}
	rows.Close()

	rows, err = tx.QueryContext(ctx, `
SELECT `+migrationColumns+` FROM session_migrations
WHERE task_id = ? ORDER BY created_at ASC, id ASC`, string(t.ID))
	if err != nil {
		return ArchivedTask{}, fmt.Errorf("store: archive tasks: migrations %s: %w", t.ID, err)
	}
	for rows.Next() {
		m, err := scanMigration(rows)
		if err != nil {
			rows.Close()
			return ArchivedTask{}, fmt.Errorf("store: archive tasks: migrations %s: %w", t.ID, err)
		}
		line.Migrations = append(line.Migrations, m)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return ArchivedTask{}, fmt.Errorf("store: archive tasks: migrations %s: %w", t.ID, err)
	}
	rows.Close()

	rows, err = tx.QueryContext(ctx, `
SELECT id, task_id, attempt_id, kind, uri, sha256, size, verified, metadata_json, created_at
FROM artifacts WHERE task_id = ? ORDER BY created_at ASC, id ASC`, string(t.ID))
	if err != nil {
		return ArchivedTask{}, fmt.Errorf("store: archive tasks: artifacts %s: %w", t.ID, err)
	}
	for rows.Next() {
		var (
			a         ArchivedArtifact
			attemptID sql.NullString
			metadata  string
			verified  int64
			createdMS int64
		)
		if err := rows.Scan(&a.ID, &a.TaskID, &attemptID, &a.Kind, &a.URI, &a.SHA256,
			&a.Size, &verified, &metadata, &createdMS); err != nil {
			rows.Close()
			return ArchivedTask{}, fmt.Errorf("store: archive tasks: artifacts %s: %w", t.ID, err)
		}
		if attemptID.Valid {
			v := attemptID.String
			a.AttemptID = &v
		}
		a.Verified = verified != 0
		if metadata == "" {
			metadata = "{}"
		}
		a.Metadata = json.RawMessage(metadata)
		a.CreatedAt = timeFromMillis(createdMS)
		line.Artifacts = append(line.Artifacts, a)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return ArchivedTask{}, fmt.Errorf("store: archive tasks: artifacts %s: %w", t.ID, err)
	}
	rows.Close()

	return line, nil
}
