package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// CoordinatorLease is the single-row SQLite lease from §3.3/§11.2. The OS
// process lock is the first line of defense; this row makes ownership visible
// in the database and expires after a crash.
type CoordinatorLease struct {
	Owner     string
	ExpiresAt time.Time
}

// AcquireCoordinatorLease claims the lease when it is absent, expired, or
// already owned by owner. An unexpired lease owned by another process returns
// ok=false without error.
func (d *DB) AcquireCoordinatorLease(ctx context.Context, owner string, ttl time.Duration, now time.Time) (CoordinatorLease, bool, error) {
	if owner == "" {
		return CoordinatorLease{}, false, fmt.Errorf("store.AcquireCoordinatorLease: owner is required")
	}
	if ttl <= 0 {
		return CoordinatorLease{}, false, fmt.Errorf("store.AcquireCoordinatorLease: ttl must be > 0")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	expires := now.Add(ttl)

	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return CoordinatorLease{}, false, fmt.Errorf("store.AcquireCoordinatorLease: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := getCoordinatorLeaseTx(ctx, tx)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return CoordinatorLease{}, false, fmt.Errorf("store.AcquireCoordinatorLease: read: %w", err)
	case cur.Owner != owner && cur.ExpiresAt.After(now):
		return cur, false, nil
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO coordinator_lease (id, owner, expires_at) VALUES (1, ?, ?)
ON CONFLICT(id) DO UPDATE SET owner = excluded.owner, expires_at = excluded.expires_at`,
		owner, millis(expires),
	); err != nil {
		return CoordinatorLease{}, false, fmt.Errorf("store.AcquireCoordinatorLease: write: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return CoordinatorLease{}, false, fmt.Errorf("store.AcquireCoordinatorLease: commit: %w", err)
	}
	return CoordinatorLease{Owner: owner, ExpiresAt: expires.UTC()}, true, nil
}

// RenewCoordinatorLease extends an unexpired lease still owned by owner.
// Losing the row/ownership/expiry returns domain.ErrLeaseLost.
func (d *DB) RenewCoordinatorLease(ctx context.Context, owner string, ttl time.Duration, now time.Time) (CoordinatorLease, error) {
	if owner == "" {
		return CoordinatorLease{}, fmt.Errorf("store.RenewCoordinatorLease: owner is required")
	}
	if ttl <= 0 {
		return CoordinatorLease{}, fmt.Errorf("store.RenewCoordinatorLease: ttl must be > 0")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	expires := now.Add(ttl)
	res, err := d.write.ExecContext(ctx, `
UPDATE coordinator_lease SET expires_at = ?
WHERE id = 1 AND owner = ? AND expires_at > ?`,
		millis(expires), owner, millis(now),
	)
	if err != nil {
		return CoordinatorLease{}, fmt.Errorf("store.RenewCoordinatorLease: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return CoordinatorLease{}, fmt.Errorf("store.RenewCoordinatorLease: %w", err)
	}
	if n == 0 {
		return CoordinatorLease{}, fmt.Errorf("store.RenewCoordinatorLease %s: %w", owner, domain.ErrLeaseLost)
	}
	return CoordinatorLease{Owner: owner, ExpiresAt: expires.UTC()}, nil
}

// ReleaseCoordinatorLease removes the lease when owner still holds it.
func (d *DB) ReleaseCoordinatorLease(ctx context.Context, owner string) error {
	if owner == "" {
		return nil
	}
	if _, err := d.write.ExecContext(ctx,
		`DELETE FROM coordinator_lease WHERE id = 1 AND owner = ?`, owner,
	); err != nil {
		return fmt.Errorf("store.ReleaseCoordinatorLease: %w", err)
	}
	return nil
}

// GetCoordinatorLease returns the current row when present.
func (d *DB) GetCoordinatorLease(ctx context.Context) (CoordinatorLease, bool, error) {
	row := d.read.QueryRowContext(ctx, `SELECT owner, expires_at FROM coordinator_lease WHERE id = 1`)
	lease, err := scanCoordinatorLease(row)
	if errors.Is(err, sql.ErrNoRows) {
		return CoordinatorLease{}, false, nil
	}
	if err != nil {
		return CoordinatorLease{}, false, fmt.Errorf("store.GetCoordinatorLease: %w", err)
	}
	return lease, true, nil
}

func getCoordinatorLeaseTx(ctx context.Context, tx *sql.Tx) (CoordinatorLease, error) {
	return scanCoordinatorLease(tx.QueryRowContext(ctx,
		`SELECT owner, expires_at FROM coordinator_lease WHERE id = 1`))
}

func scanCoordinatorLease(row interface{ Scan(dest ...any) error }) (CoordinatorLease, error) {
	var (
		owner   string
		expires int64
	)
	if err := row.Scan(&owner, &expires); err != nil {
		return CoordinatorLease{}, err
	}
	return CoordinatorLease{Owner: owner, ExpiresAt: time.UnixMilli(expires).UTC()}, nil
}
