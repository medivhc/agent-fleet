package store

import (
	"context"
	"fmt"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// ListQueuedForClaim returns queued tasks in scheduler claim order (§7.6):
// effective priority DESC, created_at ASC, id ASC. Priority aging temporarily
// adds 1 (capped at 10) to tasks that have waited at least agingAfter; the
// persisted priority is left untouched. agingAfter <= 0 disables aging.
func (d *DB) ListQueuedForClaim(ctx context.Context, now time.Time, agingAfter time.Duration, limit int) ([]domain.Task, error) {
	if limit <= 0 {
		limit = 200
	}
	if limit > 200 {
		limit = 200
	}
	aging := 0
	var cutoff int64
	if agingAfter > 0 {
		aging = 1
		cutoff = millis(now.Add(-agingAfter))
	}
	rows, err := d.read.QueryContext(ctx, `
SELECT `+taskColumns+` FROM tasks
WHERE state = ?
ORDER BY
  CASE WHEN ? = 1 AND created_at <= ? THEN MIN(10, priority + 1) ELSE priority END DESC,
  created_at ASC,
  id ASC
LIMIT ?`, string(domain.TaskQueued), aging, cutoff, limit)
	if err != nil {
		return nil, fmt.Errorf("store.ListQueuedForClaim: %w", err)
	}
	defer rows.Close()

	out := make([]domain.Task, 0, limit)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, fmt.Errorf("store.ListQueuedForClaim: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListQueuedForClaim: %w", err)
	}
	return out, nil
}

// CountActiveTasksByIssuer returns how many tasks per issuer currently occupy
// execution capacity (scheduled/dispatching/running), used to enforce
// issuer_max_running fairness (§7.6).
func (d *DB) CountActiveTasksByIssuer(ctx context.Context) (map[string]int, error) {
	rows, err := d.read.QueryContext(ctx, `
SELECT issuer, COUNT(1) FROM tasks
WHERE state IN (?, ?, ?)
GROUP BY issuer`,
		string(domain.TaskScheduled), string(domain.TaskDispatching), string(domain.TaskRunning))
	if err != nil {
		return nil, fmt.Errorf("store.CountActiveTasksByIssuer: %w", err)
	}
	defer rows.Close()

	out := make(map[string]int)
	for rows.Next() {
		var issuer string
		var count int
		if err := rows.Scan(&issuer, &count); err != nil {
			return nil, fmt.Errorf("store.CountActiveTasksByIssuer: %w", err)
		}
		out[issuer] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.CountActiveTasksByIssuer: %w", err)
	}
	return out, nil
}
