package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// ArtifactRecord is one persisted artifacts row (§9.2/§11.2). Fleet only ever
// records references an agent explicitly declared; it never fetches or
// verifies the target, so Verified stays false unless a future work item adds
// an explicit verification step.
type ArtifactRecord struct {
	ID        string
	TaskID    domain.TaskID
	AttemptID *domain.AttemptID
	Kind      string
	URI       string
	SHA256    string
	Size      int64
	Verified  bool
	Metadata  map[string]string
	CreatedAt time.Time
}

// ArtifactID derives a stable artifact id from the owning attempt and the URI.
// A replayed attempt report therefore maps onto the same row instead of
// creating a second reference; the (attempt_id, uri) unique index is the
// durable guard behind it.
func ArtifactID(attemptID domain.AttemptID, uri string) string {
	sum := sha256.Sum256([]byte(string(attemptID) + "\x00" + uri))
	return domain.PrefixArtifact + hex.EncodeToString(sum[:16])
}

// PutArtifacts records declared artifact references for one attempt. It is
// idempotent: duplicate (attempt, uri) rows are ignored, so a retried report
// never doubles the reference list. Empty URIs are rejected before touching
// SQLite. It returns the number of rows actually inserted.
func (d *DB) PutArtifacts(ctx context.Context, taskID domain.TaskID, attemptID domain.AttemptID, refs []domain.ArtifactRef) (int, error) {
	if taskID == "" {
		return 0, fmt.Errorf("store.PutArtifacts: task id is required")
	}
	if attemptID == "" {
		return 0, fmt.Errorf("store.PutArtifacts %s: attempt id is required", taskID)
	}
	for _, ref := range refs {
		if ref.URI == "" {
			return 0, fmt.Errorf("store.PutArtifacts %s: artifact uri is required", taskID)
		}
	}
	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store.PutArtifacts %s: begin: %w", taskID, err)
	}
	defer func() { _ = tx.Rollback() }()

	inserted, err := insertArtifactsTx(ctx, tx, taskID, attemptID, refs, time.Now().UTC())
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store.PutArtifacts %s: commit: %w", taskID, err)
	}
	return inserted, nil
}

// insertArtifactsTx writes the rows inside an existing transaction so attempt
// completion and its references commit together. Duplicate (attempt, uri)
// pairs are ignored rather than failing the whole report.
func insertArtifactsTx(ctx context.Context, tx *sql.Tx, taskID domain.TaskID, attemptID domain.AttemptID, refs []domain.ArtifactRef, now time.Time) (int, error) {
	inserted := 0
	for _, ref := range refs {
		metadata, err := json.Marshal(ref.Metadata)
		if err != nil {
			return inserted, fmt.Errorf("store.PutArtifacts %s: metadata: %w", taskID, err)
		}
		if ref.Metadata == nil {
			metadata = []byte("{}")
		}
		res, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO artifacts (id, task_id, attempt_id, kind, uri, sha256, size, verified, metadata_json, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?)`,
			ArtifactID(attemptID, ref.URI), string(taskID), string(attemptID),
			ref.Kind, ref.URI, ref.SHA256, ref.Size, string(metadata), millis(now),
		)
		if err != nil {
			return inserted, fmt.Errorf("store.PutArtifacts %s: insert %s: %w", taskID, ref.URI, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return inserted, fmt.Errorf("store.PutArtifacts %s: rows affected: %w", taskID, err)
		}
		inserted += int(n)
	}
	return inserted, nil
}

// ListArtifacts returns a task's declared artifact references oldest first.
func (d *DB) ListArtifacts(ctx context.Context, taskID domain.TaskID) ([]ArtifactRecord, error) {
	if taskID == "" {
		return nil, fmt.Errorf("store.ListArtifacts: task id is required")
	}
	rows, err := d.read.QueryContext(ctx, `
SELECT id, task_id, attempt_id, kind, uri, sha256, size, verified, metadata_json, created_at
FROM artifacts WHERE task_id = ? ORDER BY created_at ASC, id ASC`, string(taskID))
	if err != nil {
		return nil, fmt.Errorf("store.ListArtifacts %s: %w", taskID, err)
	}
	defer rows.Close()

	out := make([]ArtifactRecord, 0)
	for rows.Next() {
		var (
			rec       ArtifactRecord
			attemptID sql.NullString
			metadata  string
			verified  int64
			createdMS int64
		)
		if err := rows.Scan(&rec.ID, &rec.TaskID, &attemptID, &rec.Kind, &rec.URI,
			&rec.SHA256, &rec.Size, &verified, &metadata, &createdMS); err != nil {
			return nil, fmt.Errorf("store.ListArtifacts %s: %w", taskID, err)
		}
		if attemptID.Valid && attemptID.String != "" {
			id := domain.AttemptID(attemptID.String)
			rec.AttemptID = &id
		}
		rec.Verified = verified != 0
		if metadata == "" {
			metadata = "{}"
		}
		if err := json.Unmarshal([]byte(metadata), &rec.Metadata); err != nil {
			return nil, fmt.Errorf("store.ListArtifacts %s: metadata %s: %w", taskID, rec.ID, err)
		}
		if rec.Metadata == nil {
			rec.Metadata = map[string]string{}
		}
		rec.CreatedAt = timeFromMillis(createdMS)
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListArtifacts %s: %w", taskID, err)
	}
	return out, nil
}
