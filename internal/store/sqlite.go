package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"

	_ "modernc.org/sqlite" // pure-Go driver; CGO_ENABLED=0 must keep working
)

// DB is the SQLite-backed Store. The write handle is capped at one connection
// so all writes serialize; reads use a separate pool. WAL lets them coexist.
type DB struct {
	write *sql.DB
	read  *sql.DB
}

var _ Store = (*DB)(nil)

// Open opens (creating if needed) the coordinator database at path, applies the
// PRAGMAs from §11.1 and returns a Store. Call Migrate before serving traffic.
func Open(ctx context.Context, path string) (*DB, error) {
	dsn := "file:" + filepath.ToSlash(path) +
		"?_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=busy_timeout(5000)" +
		"&_pragma=foreign_keys(1)" +
		"&_pragma=temp_store(MEMORY)" +
		"&_txlock=immediate"

	write, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open write connection: %w", err)
	}
	write.SetMaxOpenConns(1)
	write.SetMaxIdleConns(1)
	if err := write.PingContext(ctx); err != nil {
		_ = write.Close()
		return nil, fmt.Errorf("store: ping database: %w", err)
	}

	read, err := sql.Open("sqlite", dsn)
	if err != nil {
		_ = write.Close()
		return nil, fmt.Errorf("store: open read connection: %w", err)
	}
	read.SetMaxOpenConns(4)
	read.SetMaxIdleConns(4)
	if err := read.PingContext(ctx); err != nil {
		_ = write.Close()
		_ = read.Close()
		return nil, fmt.Errorf("store: ping read connection: %w", err)
	}

	// The data directory is 0700, but be explicit about the DB file itself
	// (§3.2). Windows ACLs are validated in W-10/W-15, so skip the mode there.
	if path != ":memory:" && runtime.GOOS != "windows" {
		if err := os.Chmod(path, 0o600); err != nil {
			_ = write.Close()
			_ = read.Close()
			return nil, fmt.Errorf("store: chmod database: %w", err)
		}
	}

	return &DB{write: write, read: read}, nil
}

// Close closes both connection pools, reporting the first error.
func (d *DB) Close() error {
	var first error
	if d.read != nil {
		first = d.read.Close()
	}
	if d.write != nil {
		if err := d.write.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// >>> W-12/W-13 TODO: claim/finish and migration transactions. Node and task
// repositories live in nodes.go and tasks.go.

func (d *DB) ClaimRunnable(context.Context, time.Time, int, string, time.Duration) ([]domain.Claim, error) {
	return nil, fmt.Errorf("store.ClaimRunnable: %w", domain.ErrNotImplemented)
}

func (d *DB) FinishAttempt(context.Context, domain.Attempt, domain.TaskResult) error {
	return fmt.Errorf("store.FinishAttempt: %w", domain.ErrNotImplemented)
}

func (d *DB) CreateMigration(context.Context, domain.Migration) error {
	return fmt.Errorf("store.CreateMigration: %w", domain.ErrNotImplemented)
}

func (d *DB) UpdateMigration(context.Context, domain.Migration) error {
	return fmt.Errorf("store.UpdateMigration: %w", domain.ErrNotImplemented)
}
