package store

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// buildLegacyDB applies migrations 0001..0005 and records them, mimicking a
// coordinator that ran before W-30 shipped the (attempt_id, uri) unique index.
func buildLegacyDB(t *testing.T, db *DB, versions []string) {
	t.Helper()
	ctx := context.Background()
	if _, err := db.write.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INTEGER PRIMARY KEY,
    applied_at INTEGER NOT NULL
);`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}
	for _, name := range versions {
		raw, err := os.ReadFile("migrations/" + name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		v, err := migrationVersion(name)
		if err != nil {
			t.Fatalf("version %s: %v", name, err)
		}
		tx, err := db.write.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin %s: %v", name, err)
		}
		for _, stmt := range splitStatements(string(raw)) {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				_ = tx.Rollback()
				t.Fatalf("apply %s: %v", name, err)
			}
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)`, v, time.Now().UnixMilli()); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record %s: %v", name, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit %s: %v", name, err)
		}
	}
}

func TestMigrateDedupesLegacyArtifactRowsBeforeUniqueIndex(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	buildLegacyDB(t, db, []string{
		"0001_init.sql", "0002_node_weight.sql", "0003_audit_append_only.sql",
		"0004_task_infra_failures.sql", "0005_node_dispatch_failures.sql",
	})
	now := time.UnixMilli(1_700_000_000_000).UTC()
	// The legacy database predates W-38's min_runtime_version column, so seed
	// the task with the columns that existed in 0001..0005 instead of going
	// through the current CreateTask helper (which writes the new column).
	task := sampleTask("tsk_legacy", now)
	if _, err := db.write.ExecContext(ctx, `
INSERT INTO tasks (id, root_id, issuer, source, goal, state, max_attempts, timeout_ms,
    result_format, aggregation, version, metadata_json, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		string(task.ID), string(task.RootID), task.Issuer, task.Source, task.Goal,
		string(task.State), task.MaxAttempts, task.Timeout.Milliseconds(), task.ResultFormat,
		task.Aggregation, task.Version, `{}`, millis(task.CreatedAt), millis(task.UpdatedAt)); err != nil {
		t.Fatalf("legacy task insert: %v", err)
	}
	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
		LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: "att_legacy", TaskID: task.ID, Number: 1, NodeID: "node-a",
		State: domain.AttemptRunning, IdempotencyKey: "tsk_legacy:1",
	}); err != nil {
		t.Fatal(err)
	}
	// A pre-W-30 build could write the same (attempt, uri) twice because only
	// the deterministic id guarded it and a caller was free to pick its own id.
	// The later row is inserted first and carries the larger created_at, so
	// only a real (created_at, id) ordering keeps the earliest reference; a
	// naive MIN(rowid) would keep the wrong one here.
	for _, row := range []struct {
		id      string
		created time.Time
	}{
		{"art_legacy_b", now.Add(time.Minute)},
		{"art_legacy_a", now},
	} {
		if _, err := db.write.ExecContext(ctx, `
INSERT INTO artifacts (id, task_id, attempt_id, kind, uri, sha256, size, verified, metadata_json, created_at)
VALUES (?, ?, ?, 'file', 'file:///tmp/legacy', '', 0, 0, '{}', ?)`,
			row.id, string(task.ID), "att_legacy", millis(row.created)); err != nil {
			t.Fatalf("legacy insert %s: %v", row.id, err)
		}
	}
	// A third duplicate shares the earliest timestamp and must still collapse,
	// proving the tie-break on id also applies.
	if _, err := db.write.ExecContext(ctx, `
INSERT INTO artifacts (id, task_id, attempt_id, kind, uri, sha256, size, verified, metadata_json, created_at)
VALUES ('art_legacy_0', ?, 'att_legacy', 'file', 'file:///tmp/legacy', '', 0, 0, '{}', ?)`,
		string(task.ID), millis(now)); err != nil {
		t.Fatalf("legacy insert tie: %v", err)
	}

	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate on legacy DB with duplicate artifact rows: %v", err)
	}
	recs, err := db.ListArtifacts(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 {
		t.Fatalf("rows = %d, want 1 after dedupe: %+v", len(recs), recs)
	}
	// art_legacy_0 and art_legacy_a share the earliest created_at; the smaller
	// id wins, which is exactly the listing order clients page through.
	if recs[0].ID != "art_legacy_0" {
		t.Fatalf("kept row = %q, want the earliest (created_at, id) = art_legacy_0", recs[0].ID)
	}
	// The unique index must now reject a fresh duplicate.
	if _, err := db.write.ExecContext(ctx, `
INSERT INTO artifacts (id, task_id, attempt_id, kind, uri, sha256, size, verified, metadata_json, created_at)
VALUES ('art_legacy_c', ?, 'att_legacy', 'file', 'file:///tmp/legacy', '', 0, 0, '{}', ?)`,
		string(task.ID), millis(now)); err == nil {
		t.Fatalf("unique index missing after migrate")
	}
}

func TestArtifactPageIndexServesCursorQuery(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	rows, err := db.read.QueryContext(ctx, `
EXPLAIN QUERY PLAN
SELECT id, task_id, attempt_id, kind, uri, sha256, size, verified, metadata_json, created_at
FROM artifacts WHERE task_id = ? AND (created_at > ? OR (created_at = ? AND id > ?))
ORDER BY created_at ASC, id ASC LIMIT ?`, "tsk_x", 0, 0, "art_x", 3)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var (
			id, parent, notused int
			detail              string
		)
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatalf("scan plan: %v", err)
		}
		plan.WriteString(detail)
		plan.WriteString("\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("plan rows: %v", err)
	}
	got := plan.String()
	if !strings.Contains(got, "idx_artifacts_task_page") {
		t.Fatalf("page query does not use idx_artifacts_task_page:\n%s", got)
	}
	if strings.Contains(got, "TEMP B-TREE") {
		t.Fatalf("page query still needs a sort:\n%s", got)
	}
}
