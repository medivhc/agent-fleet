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

// >>> W-10/W-11 TODO: replace these stubs with real repository transactions.
// They exist so the coordinator can be wired and interface drift is caught at
// compile time before the storage work item starts.

func (d *DB) UpsertNode(context.Context, domain.Node) error {
	return fmt.Errorf("store.UpsertNode: %w", domain.ErrNotImplemented)
}

func (d *DB) GetNode(context.Context, domain.NodeID) (domain.Node, error) {
	return domain.Node{}, fmt.Errorf("store.GetNode: %w", domain.ErrNotImplemented)
}

func (d *DB) ListNodes(context.Context) ([]domain.Node, error) {
	return nil, fmt.Errorf("store.ListNodes: %w", domain.ErrNotImplemented)
}

func (d *DB) UpdateNodeHealth(context.Context, domain.NodeID, domain.NodeHealth) error {
	return fmt.Errorf("store.UpdateNodeHealth: %w", domain.ErrNotImplemented)
}

func (d *DB) CreateTask(context.Context, domain.Task, domain.IdempotencyRecord) (domain.Task, bool, error) {
	return domain.Task{}, false, fmt.Errorf("store.CreateTask: %w", domain.ErrNotImplemented)
}

func (d *DB) GetTask(context.Context, domain.TaskID) (domain.Task, error) {
	return domain.Task{}, fmt.Errorf("store.GetTask: %w", domain.ErrNotImplemented)
}

func (d *DB) ListTasks(context.Context, domain.TaskFilter) ([]domain.Task, string, error) {
	return nil, "", fmt.Errorf("store.ListTasks: %w", domain.ErrNotImplemented)
}

func (d *DB) ClaimRunnable(context.Context, time.Time, int, string, time.Duration) ([]domain.Claim, error) {
	return nil, fmt.Errorf("store.ClaimRunnable: %w", domain.ErrNotImplemented)
}

func (d *DB) UpdateTask(context.Context, domain.TaskID, int64, func(*domain.Task) error) error {
	return fmt.Errorf("store.UpdateTask: %w", domain.ErrNotImplemented)
}

func (d *DB) CreateAttempt(context.Context, domain.Attempt) error {
	return fmt.Errorf("store.CreateAttempt: %w", domain.ErrNotImplemented)
}

func (d *DB) UpdateAttempt(context.Context, domain.Attempt, domain.AttemptState) error {
	return fmt.Errorf("store.UpdateAttempt: %w", domain.ErrNotImplemented)
}

func (d *DB) FinishAttempt(context.Context, domain.Attempt, domain.TaskResult) error {
	return fmt.Errorf("store.FinishAttempt: %w", domain.ErrNotImplemented)
}

func (d *DB) AppendTaskEvent(context.Context, domain.TaskEvent) (int64, error) {
	return 0, fmt.Errorf("store.AppendTaskEvent: %w", domain.ErrNotImplemented)
}

func (d *DB) ListTaskEvents(context.Context, domain.TaskID, int64, int) ([]domain.TaskEvent, int64, error) {
	return nil, 0, fmt.Errorf("store.ListTaskEvents: %w", domain.ErrNotImplemented)
}

func (d *DB) PutIdempotency(context.Context, domain.IdempotencyRecord) error {
	return fmt.Errorf("store.PutIdempotency: %w", domain.ErrNotImplemented)
}

func (d *DB) GetIdempotency(context.Context, string, string) (domain.IdempotencyRecord, error) {
	return domain.IdempotencyRecord{}, fmt.Errorf("store.GetIdempotency: %w", domain.ErrNotImplemented)
}

func (d *DB) CreateMigration(context.Context, domain.Migration) error {
	return fmt.Errorf("store.CreateMigration: %w", domain.ErrNotImplemented)
}

func (d *DB) UpdateMigration(context.Context, domain.Migration) error {
	return fmt.Errorf("store.UpdateMigration: %w", domain.ErrNotImplemented)
}
