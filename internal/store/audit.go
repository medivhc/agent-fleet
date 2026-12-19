package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// AuditEvent is one row of the append-only control-plane audit chain (§13.2).
// Seq/PrevHash/Hash are assigned by AppendAuditEvent.
type AuditEvent struct {
	Seq      int64
	TS       time.Time
	Actor    string
	Action   string
	TaskID   *domain.TaskID
	NodeID   *domain.NodeID
	Detail   json.RawMessage
	PrevHash string
	Hash     string
}

// AuditVerifyResult is the outcome of walking the whole audit chain.
type AuditVerifyResult struct {
	OK        bool
	Events    int64
	HeadHash  string
	BrokenSeq int64
	Reason    string
}

type auditHashInput struct {
	Seq    int64           `json:"seq"`
	TS     int64           `json:"ts"`
	Actor  string          `json:"actor"`
	Action string          `json:"action"`
	TaskID string          `json:"task_id"`
	NodeID string          `json:"node_id"`
	Detail json.RawMessage `json:"detail"`
}

// AppendAuditEvent serializes the next hash-chained row in one transaction.
// The write pool has a single connection and SQLite takes the write lock, so
// two appenders can never claim the same seq/prev_hash.
func (d *DB) AppendAuditEvent(ctx context.Context, ev AuditEvent) (AuditEvent, error) {
	if ev.Actor == "" {
		ev.Actor = "system"
	}
	if ev.Action == "" {
		return AuditEvent{}, fmt.Errorf("store.AppendAuditEvent: action is required")
	}
	if ev.TS.IsZero() {
		ev.TS = time.Now().UTC()
	}
	detail, err := canonicalAuditDetail(ev.Detail)
	if err != nil {
		return AuditEvent{}, fmt.Errorf("store.AppendAuditEvent: detail: %w", err)
	}

	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return AuditEvent{}, fmt.Errorf("store.AppendAuditEvent: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var (
		seq      int64 = 1
		prevHash string
	)
	var lastSeq int64
	var lastHash string
	err = tx.QueryRowContext(ctx,
		`SELECT seq, hash FROM audit_events ORDER BY seq DESC LIMIT 1`,
	).Scan(&lastSeq, &lastHash)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return AuditEvent{}, fmt.Errorf("store.AppendAuditEvent: read head: %w", err)
	default:
		seq = lastSeq + 1
		prevHash = lastHash
	}

	ts := millis(ev.TS)
	input := auditHashInput{
		Seq:    seq,
		TS:     ts,
		Actor:  ev.Actor,
		Action: ev.Action,
		Detail: detail,
	}
	if ev.TaskID != nil {
		input.TaskID = string(*ev.TaskID)
	}
	if ev.NodeID != nil {
		input.NodeID = string(*ev.NodeID)
	}
	hash, err := computeAuditHash(prevHash, input)
	if err != nil {
		return AuditEvent{}, fmt.Errorf("store.AppendAuditEvent: hash: %w", err)
	}

	var (
		taskID any
		nodeID any
	)
	if ev.TaskID != nil {
		taskID = string(*ev.TaskID)
	}
	if ev.NodeID != nil {
		nodeID = string(*ev.NodeID)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO audit_events (seq, ts, actor, action, task_id, node_id, detail_json, prev_hash, hash)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		seq, ts, ev.Actor, ev.Action, taskID, nodeID, string(detail), prevHash, hash,
	); err != nil {
		return AuditEvent{}, fmt.Errorf("store.AppendAuditEvent: insert: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return AuditEvent{}, fmt.Errorf("store.AppendAuditEvent: commit: %w", err)
	}

	ev.Seq = seq
	ev.TS = time.UnixMilli(ts).UTC()
	ev.Detail = detail
	ev.PrevHash = prevHash
	ev.Hash = hash
	return ev, nil
}

// ListAuditEvents returns rows with seq > after, oldest first. The returned
// cursor is the last sequence consumed (or after when the page is empty).
func (d *DB) ListAuditEvents(ctx context.Context, after int64, limit int) ([]AuditEvent, int64, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	rows, err := d.read.QueryContext(ctx, `
SELECT seq, ts, actor, action, task_id, node_id, detail_json, prev_hash, hash
FROM audit_events WHERE seq > ? ORDER BY seq ASC LIMIT ?`, after, limit)
	if err != nil {
		return nil, after, fmt.Errorf("store.ListAuditEvents: %w", err)
	}
	defer rows.Close()

	out := make([]AuditEvent, 0, limit)
	cursor := after
	for rows.Next() {
		ev, err := scanAuditEvent(rows)
		if err != nil {
			return nil, after, fmt.Errorf("store.ListAuditEvents: %w", err)
		}
		out = append(out, ev)
		cursor = ev.Seq
	}
	if err := rows.Err(); err != nil {
		return nil, after, fmt.Errorf("store.ListAuditEvents: %w", err)
	}
	return out, cursor, nil
}

// VerifyAuditChain walks every row in seq order and checks both continuity of
// prev_hash and the recomputed SHA-256 of each event. It returns the first
// broken sequence rather than an error so operators can report the break.
func (d *DB) VerifyAuditChain(ctx context.Context) (AuditVerifyResult, error) {
	rows, err := d.read.QueryContext(ctx, `
SELECT seq, ts, actor, action, task_id, node_id, detail_json, prev_hash, hash
FROM audit_events ORDER BY seq ASC`)
	if err != nil {
		return AuditVerifyResult{}, fmt.Errorf("store.VerifyAuditChain: %w", err)
	}
	defer rows.Close()

	res := AuditVerifyResult{OK: true}
	var (
		expectedSeq  int64 = 1
		expectedPrev string
	)
	for rows.Next() {
		ev, err := scanAuditEvent(rows)
		if err != nil {
			return AuditVerifyResult{}, fmt.Errorf("store.VerifyAuditChain: %w", err)
		}
		detail, err := canonicalAuditDetail(ev.Detail)
		if err != nil {
			res.OK = false
			res.BrokenSeq = ev.Seq
			res.Reason = "invalid detail_json"
			return res, nil
		}
		if ev.Seq != expectedSeq {
			res.OK = false
			res.BrokenSeq = ev.Seq
			res.Reason = fmt.Sprintf("sequence gap: expected %d, got %d", expectedSeq, ev.Seq)
			return res, nil
		}
		if ev.PrevHash != expectedPrev {
			res.OK = false
			res.BrokenSeq = ev.Seq
			res.Reason = "prev_hash does not match previous row"
			return res, nil
		}
		input := auditHashInput{
			Seq:    ev.Seq,
			TS:     millis(ev.TS),
			Actor:  ev.Actor,
			Action: ev.Action,
			Detail: detail,
		}
		if ev.TaskID != nil {
			input.TaskID = string(*ev.TaskID)
		}
		if ev.NodeID != nil {
			input.NodeID = string(*ev.NodeID)
		}
		want, err := computeAuditHash(ev.PrevHash, input)
		if err != nil {
			return AuditVerifyResult{}, fmt.Errorf("store.VerifyAuditChain seq %d: %w", ev.Seq, err)
		}
		if ev.Hash != want {
			res.OK = false
			res.BrokenSeq = ev.Seq
			res.Reason = "hash mismatch"
			return res, nil
		}
		expectedPrev = ev.Hash
		expectedSeq++
		res.Events++
		res.HeadHash = ev.Hash
	}
	if err := rows.Err(); err != nil {
		return AuditVerifyResult{}, fmt.Errorf("store.VerifyAuditChain: %w", err)
	}
	return res, nil
}

func scanAuditEvent(sc interface {
	Scan(dest ...any) error
}) (AuditEvent, error) {
	var (
		ev     AuditEvent
		ts     int64
		taskID sql.NullString
		nodeID sql.NullString
		detail string
	)
	if err := sc.Scan(&ev.Seq, &ts, &ev.Actor, &ev.Action, &taskID, &nodeID,
		&detail, &ev.PrevHash, &ev.Hash); err != nil {
		return AuditEvent{}, err
	}
	ev.TS = time.UnixMilli(ts).UTC()
	ev.Detail = json.RawMessage(detail)
	if taskID.Valid && taskID.String != "" {
		id := domain.TaskID(taskID.String)
		ev.TaskID = &id
	}
	if nodeID.Valid && nodeID.String != "" {
		id := domain.NodeID(nodeID.String)
		ev.NodeID = &id
	}
	return ev, nil
}

func computeAuditHash(prevHash string, input auditHashInput) (string, error) {
	canonical, err := json.Marshal(input)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, _ = h.Write([]byte(prevHash))
	_, _ = h.Write(canonical)
	return hex.EncodeToString(h.Sum(nil)), nil
}

func canonicalAuditDetail(raw json.RawMessage) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage(`{}`), nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		// Decoder returns io.EOF for a single complete JSON value. Any other
		// result means trailing bytes or a second value.
		return nil, fmt.Errorf("trailing JSON data")
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}
