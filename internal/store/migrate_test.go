package store

import (
	"context"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

func openTemp(t *testing.T) *DB {
	t.Helper()
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return db
}

func TestMigrateCreatesSchemaAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}

	for _, table := range []string{
		"nodes", "tasks", "task_attempts", "task_events", "task_event_state",
		"session_migrations", "idempotency_keys", "artifacts",
		"coordinator_lease", "audit_events",
	} {
		var name string
		err := db.write.QueryRowContext(ctx,
			`SELECT name FROM sqlite_master WHERE type='table' AND name=?`, table,
		).Scan(&name)
		if err != nil {
			t.Errorf("table %s missing: %v", table, err)
		}
	}

	var count int
	if err := db.write.QueryRowContext(ctx, `SELECT COUNT(1) FROM schema_migrations`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 9 {
		t.Fatalf("schema_migrations rows = %d, want 9", count)
	}
	for _, trigger := range []string{"audit_no_update", "audit_no_delete"} {
		var name string
		err := db.write.QueryRowContext(ctx,
			`SELECT name FROM sqlite_master WHERE type='trigger' AND name=?`, trigger,
		).Scan(&name)
		if err != nil {
			t.Errorf("trigger %s missing: %v", trigger, err)
		}
	}
}

func TestSchemaVersionTracksHighestMigration(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)

	// Before Migrate the schema_migrations table does not exist yet; the
	// contract is "0 on an empty database", but the table is created by
	// Migrate, so only assert the post-migration value here.
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	got, err := db.SchemaVersion(ctx)
	if err != nil {
		t.Fatalf("SchemaVersion: %v", err)
	}

	// The expectation comes from the embedded migrations themselves so the
	// test keeps holding when a later work item adds a new .sql file.
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	want := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		v, err := migrationVersion(e.Name())
		if err != nil {
			t.Fatalf("migrationVersion(%s): %v", e.Name(), err)
		}
		if v > want {
			want = v
		}
	}
	if want == 0 {
		t.Fatal("no embedded migrations found")
	}
	if got != want {
		t.Fatalf("SchemaVersion = %d, want %d (highest embedded migration)", got, want)
	}

	var max int
	if err := db.read.QueryRowContext(ctx,
		`SELECT MAX(version) FROM schema_migrations`).Scan(&max); err != nil {
		t.Fatal(err)
	}
	if got != max {
		t.Fatalf("SchemaVersion = %d, MAX(schema_migrations.version) = %d", got, max)
	}
}
