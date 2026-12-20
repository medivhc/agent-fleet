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

// nodeColumns is the canonical SELECT/INSERT column order. Keep it in sync
// with scanNode and the nodes DDL in migrations/0001_init.sql.
const nodeColumns = `id, endpoint, status, version, platform, capabilities_json,
	labels_json, max_concurrent, weight, running, queued, load, latency_ms,
	failure_count, dispatch_failures, cooldown_until, last_heartbeat, registered_at,
	updated_at, token_ref`

// UpsertNode inserts a configured node or refreshes its static fields.
//
// Runtime state (status, heartbeat, counters) is deliberately not overwritten:
// a coordinator restart re-registers the same node list and must not lose the
// health history or flap every node back to pending.
func (d *DB) UpsertNode(ctx context.Context, n domain.Node) error {
	if n.ID == "" {
		return fmt.Errorf("store.UpsertNode: node id is required")
	}
	caps, err := encodeStringMap(n.Capabilities)
	if err != nil {
		return fmt.Errorf("store.UpsertNode %s: capabilities: %w", n.ID, err)
	}
	labels, err := encodeStringMap(n.Labels)
	if err != nil {
		return fmt.Errorf("store.UpsertNode %s: labels: %w", n.ID, err)
	}

	_, err = d.write.ExecContext(ctx, `
INSERT INTO nodes (`+nodeColumns+`)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
    endpoint          = excluded.endpoint,
    capabilities_json = excluded.capabilities_json,
    labels_json       = excluded.labels_json,
    max_concurrent    = excluded.max_concurrent,
    weight            = excluded.weight,
    token_ref         = excluded.token_ref,
    updated_at        = excluded.updated_at`,
		string(n.ID), n.Endpoint, string(n.Status), n.Version, n.Platform, caps, labels,
		n.MaxConcurrent, n.Weight, n.Running, n.Queued, n.Load, n.LatencyMS, n.FailureCount,
		n.DispatchFailures, nullTime(n.CooldownUntil), millis(n.LastHeartbeat), millis(n.RegisteredAt),
		millis(n.UpdatedAt), n.TokenRef,
	)
	if err != nil {
		return fmt.Errorf("store.UpsertNode %s: %w", n.ID, err)
	}
	return nil
}

// GetNode returns one node or domain.ErrNotFound.
func (d *DB) GetNode(ctx context.Context, id domain.NodeID) (domain.Node, error) {
	row := d.read.QueryRowContext(ctx,
		`SELECT `+nodeColumns+` FROM nodes WHERE id = ?`, string(id))
	n, err := scanNode(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Node{}, fmt.Errorf("store.GetNode %s: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return domain.Node{}, fmt.Errorf("store.GetNode %s: %w", id, err)
	}
	return n, nil
}

// ListNodes returns every registered node ordered by id for deterministic
// snapshots and API responses.
func (d *DB) ListNodes(ctx context.Context) ([]domain.Node, error) {
	rows, err := d.read.QueryContext(ctx,
		`SELECT `+nodeColumns+` FROM nodes ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("store.ListNodes: %w", err)
	}
	defer rows.Close()

	out := make([]domain.Node, 0)
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListNodes: %w", err)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListNodes: %w", err)
	}
	return out, nil
}

// ListNodeAttemptCounts aggregates active (dispatching/running) attempts by
// node. It backs the node Running figure, Load calculation and the
// fleet_node_running gauge (§6.4). Nodes without active attempts are omitted.
func (d *DB) ListNodeAttemptCounts(ctx context.Context) (map[domain.NodeID]domain.NodeAttemptCounts, error) {
	rows, err := d.read.QueryContext(ctx, `
SELECT node_id, state, COUNT(*)
FROM task_attempts
WHERE state IN (?, ?)
GROUP BY node_id, state`,
		string(domain.AttemptDispatching), string(domain.AttemptRunning),
	)
	if err != nil {
		return nil, fmt.Errorf("store.ListNodeAttemptCounts: %w", err)
	}
	defer rows.Close()

	out := make(map[domain.NodeID]domain.NodeAttemptCounts)
	for rows.Next() {
		var (
			nodeID string
			state  string
			count  int
		)
		if err := rows.Scan(&nodeID, &state, &count); err != nil {
			return nil, fmt.Errorf("store.ListNodeAttemptCounts: scan: %w", err)
		}
		id := domain.NodeID(nodeID)
		c := out[id]
		switch domain.AttemptState(state) {
		case domain.AttemptDispatching, domain.AttemptRunning:
			c.Running += count
		}
		out[id] = c
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListNodeAttemptCounts: %w", err)
	}
	return out, nil
}

// ListNodeActiveTaskIDs returns the distinct tasks with an active
// (dispatching/running) attempt on a node. It backs the drain
// `cancel_running` option (§12.6), which cancels those tasks through the
// scheduler so runtime sessions are cancelled and events/audit stay consistent.
func (d *DB) ListNodeActiveTaskIDs(ctx context.Context, id domain.NodeID) ([]domain.TaskID, error) {
	rows, err := d.read.QueryContext(ctx, `
SELECT DISTINCT task_id FROM task_attempts
WHERE node_id = ? AND state IN (?, ?)
ORDER BY task_id`,
		string(id), string(domain.AttemptDispatching), string(domain.AttemptRunning),
	)
	if err != nil {
		return nil, fmt.Errorf("store.ListNodeActiveTaskIDs %s: %w", id, err)
	}
	defer rows.Close()

	out := make([]domain.TaskID, 0, 4)
	for rows.Next() {
		var taskID string
		if err := rows.Scan(&taskID); err != nil {
			return nil, fmt.Errorf("store.ListNodeActiveTaskIDs %s: scan: %w", id, err)
		}
		out = append(out, domain.TaskID(taskID))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListNodeActiveTaskIDs %s: %w", id, err)
	}
	return out, nil
}

// UpdateNodeHealth persists the result of one probe. LastHeartbeat only
// advances when the caller supplies a newer value, which the registry does on
// success and leaves unchanged on failure.
func (d *DB) UpdateNodeHealth(ctx context.Context, id domain.NodeID, h domain.NodeHealth) error {
	res, err := d.write.ExecContext(ctx, `
UPDATE nodes SET
    status            = ?,
    version           = ?,
    platform          = ?,
    latency_ms        = ?,
    failure_count     = ?,
    dispatch_failures = ?,
    cooldown_until    = ?,
    last_heartbeat    = ?,
    updated_at        = ?
WHERE id = ?`,
		string(h.Status), h.Version, h.Platform, h.LatencyMS, h.FailureCount, h.DispatchFailures,
		nullTime(h.CooldownUntil), millis(h.LastHeartbeat), millis(h.At), string(id),
	)
	if err != nil {
		return fmt.Errorf("store.UpdateNodeHealth %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store.UpdateNodeHealth %s: %w", id, err)
	}
	if n == 0 {
		return fmt.Errorf("store.UpdateNodeHealth %s: %w", id, domain.ErrNotFound)
	}
	return nil
}

// scanner is satisfied by *sql.Row and *sql.Rows.
type scanner interface {
	Scan(dest ...any) error
}

func scanNode(s scanner) (domain.Node, error) {
	var (
		n          domain.Node
		caps       string
		labels     string
		cooldown   sql.NullInt64
		lastBeat   int64
		registered int64
		updated    int64
	)
	if err := s.Scan(
		&n.ID, &n.Endpoint, &n.Status, &n.Version, &n.Platform, &caps, &labels,
		&n.MaxConcurrent, &n.Weight, &n.Running, &n.Queued, &n.Load, &n.LatencyMS,
		&n.FailureCount, &n.DispatchFailures, &cooldown, &lastBeat, &registered, &updated, &n.TokenRef,
	); err != nil {
		return domain.Node{}, err
	}
	var err error
	if n.Capabilities, err = decodeStringMap(caps); err != nil {
		return domain.Node{}, fmt.Errorf("capabilities: %w", err)
	}
	if n.Labels, err = decodeStringMap(labels); err != nil {
		return domain.Node{}, fmt.Errorf("labels: %w", err)
	}
	if cooldown.Valid {
		t := timeFromMillis(cooldown.Int64)
		n.CooldownUntil = &t
	}
	n.LastHeartbeat = timeFromMillis(lastBeat)
	n.RegisteredAt = timeFromMillis(registered)
	n.UpdatedAt = timeFromMillis(updated)
	return n, nil
}

func encodeStringMap(m map[string]string) (string, error) {
	if len(m) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func decodeStringMap(s string) (map[string]string, error) {
	if s == "" {
		return map[string]string{}, nil
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]string{}
	}
	return m, nil
}

// millis renders a time as Unix milliseconds, the storage format from §11.2.
// The zero time is stored as 0 so a missing timestamp stays distinguishable.
func millis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixMilli()
}

func timeFromMillis(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

func nullTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return millis(*t)
}
