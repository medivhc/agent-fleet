package testutil

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/medivhc/agent-fleet/internal/store"
)

// NewDB opens a temp SQLite database, applies migrations and registers cleanup.
func NewDB(t *testing.T) *store.DB {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatalf("testutil.NewDB: open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("testutil.NewDB: close: %v", err)
		}
	})
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("testutil.NewDB: migrate: %v", err)
	}
	return db
}
