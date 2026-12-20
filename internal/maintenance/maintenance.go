// Package maintenance runs the low-frequency SQLite retention, WAL checkpoint
// and archival loop from DESIGN §11.5. Each delete is bounded to at most 1000
// rows per transaction so maintenance never holds a long write transaction.
package maintenance

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/medivhc/agent-fleet/internal/store"
)

const maxBatchSize = 1000

// Store is the subset of persistence operations used by the maintenance loop.
type Store interface {
	PruneTaskEvents(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	DeleteExpiredIdempotencyKeys(ctx context.Context, now time.Time, limit int) (int64, error)
	ArchiveAndDeleteTerminalTasks(ctx context.Context, cutoff time.Time, archiveDir string, limit int) (store.TaskArchiveResult, error)
	CheckpointWAL(ctx context.Context) (store.WALCheckpointResult, error)
}

// Options tunes retention and periodic intervals. Zero values fall back to the
// documented defaults (90d events, 180d terminal tasks, 10m sweeps, 5m WAL
// checkpoint, batch 1000).
type Options struct {
	CleanupInterval          time.Duration
	IdempotencySweepInterval time.Duration
	TaskEventRetention       time.Duration
	TerminalTaskRetention    time.Duration
	BatchSize                int
	WALCheckpointInterval    time.Duration
	ArchiveDir               string
	Logger                   *slog.Logger
	Now                      func() time.Time
}

// CleanupReport summarizes one RunOnce pass.
type CleanupReport struct {
	TaskEventsDeleted   int64
	IdempotencyDeleted  int64
	TasksArchived       int64
	TasksDeleted        int64
	ArchiveFiles        []string
	WALCheckpointResult store.WALCheckpointResult
}

// Runner executes retention cleanup and WAL checkpoints.
type Runner struct {
	store Store
	opts  Options
}

// New constructs a maintenance runner with documented defaults for zero
// options. BatchSize is clamped to [1,1000].
func New(st Store, opts Options) *Runner {
	if opts.CleanupInterval <= 0 {
		opts.CleanupInterval = 10 * time.Minute
	}
	if opts.IdempotencySweepInterval <= 0 {
		opts.IdempotencySweepInterval = 10 * time.Minute
	}
	if opts.TaskEventRetention <= 0 {
		opts.TaskEventRetention = 90 * 24 * time.Hour
	}
	if opts.TerminalTaskRetention <= 0 {
		opts.TerminalTaskRetention = 180 * 24 * time.Hour
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = 1000
	}
	if opts.BatchSize > maxBatchSize {
		opts.BatchSize = maxBatchSize
	}
	if opts.WALCheckpointInterval <= 0 {
		opts.WALCheckpointInterval = 5 * time.Minute
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Runner{store: st, opts: opts}
}

// RunOnce performs one full maintenance pass: prune old task events, expired
// idempotency keys, archive/delete old terminal tasks and checkpoint the WAL.
// Independent steps continue when one fails; the first error is returned.
func (r *Runner) RunOnce(ctx context.Context) (CleanupReport, error) {
	now := r.opts.Now().UTC()
	var (
		rep      CleanupReport
		firstErr error
	)
	note := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	events, err := r.PruneTaskEvents(ctx, now)
	rep.TaskEventsDeleted = events
	note(err)
	idem, err := r.SweepIdempotency(ctx, now)
	rep.IdempotencyDeleted = idem
	note(err)
	archived, deleted, files, err := r.ArchiveTerminalTasks(ctx, now)
	rep.TasksArchived = archived
	rep.TasksDeleted = deleted
	rep.ArchiveFiles = files
	note(err)
	wal, err := r.Checkpoint(ctx)
	rep.WALCheckpointResult = wal
	note(err)
	r.logReport(rep)
	return rep, firstErr
}

// PruneTaskEvents deletes task_events older than TaskEventRetention in batches.
func (r *Runner) PruneTaskEvents(ctx context.Context, now time.Time) (int64, error) {
	cutoff := now.Add(-r.opts.TaskEventRetention)
	var total int64
	for {
		n, err := r.store.PruneTaskEvents(ctx, cutoff, r.opts.BatchSize)
		total += n
		if err != nil {
			return total, err
		}
		if n < int64(r.opts.BatchSize) {
			return total, nil
		}
		if err := ctx.Err(); err != nil {
			return total, err
		}
	}
}

// SweepIdempotency deletes expired idempotency_keys in batches.
func (r *Runner) SweepIdempotency(ctx context.Context, now time.Time) (int64, error) {
	var total int64
	for {
		n, err := r.store.DeleteExpiredIdempotencyKeys(ctx, now, r.opts.BatchSize)
		total += n
		if err != nil {
			return total, err
		}
		if n < int64(r.opts.BatchSize) {
			return total, nil
		}
		if err := ctx.Err(); err != nil {
			return total, err
		}
	}
}

// ArchiveTerminalTasks archives and deletes terminal tasks older than
// TerminalTaskRetention in batches, collecting archive file paths.
func (r *Runner) ArchiveTerminalTasks(ctx context.Context, now time.Time) (int64, int64, []string, error) {
	cutoff := now.Add(-r.opts.TerminalTaskRetention)
	var (
		archived int64
		deleted  int64
		files    []string
	)
	for {
		res, err := r.store.ArchiveAndDeleteTerminalTasks(ctx, cutoff, r.opts.ArchiveDir, r.opts.BatchSize)
		archived += res.Archived
		deleted += res.Deleted
		if res.ArchivePath != "" {
			files = append(files, res.ArchivePath)
		}
		if err != nil {
			return archived, deleted, files, err
		}
		if res.Archived < int64(r.opts.BatchSize) {
			return archived, deleted, files, nil
		}
		if err := ctx.Err(); err != nil {
			return archived, deleted, files, err
		}
	}
}

// Checkpoint runs PRAGMA wal_checkpoint(TRUNCATE).
func (r *Runner) Checkpoint(ctx context.Context) (store.WALCheckpointResult, error) {
	return r.store.CheckpointWAL(ctx)
}

// Run blocks until ctx is cancelled, executing cleanup, idempotency sweeps and
// WAL checkpoints on their configured intervals. Errors are logged and retried
// on the next tick rather than stopping the coordinator.
func (r *Runner) Run(ctx context.Context) {
	cleanupTicker := time.NewTicker(r.opts.CleanupInterval)
	defer cleanupTicker.Stop()
	idemTicker := time.NewTicker(r.opts.IdempotencySweepInterval)
	defer idemTicker.Stop()
	walTicker := time.NewTicker(r.opts.WALCheckpointInterval)
	defer walTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-cleanupTicker.C:
			now := r.opts.Now().UTC()
			events, err := r.PruneTaskEvents(ctx, now)
			if err != nil && !errors.Is(err, context.Canceled) {
				r.opts.Logger.Warn("task event cleanup failed", "err", err)
			}
			archived, deleted, files, aerr := r.ArchiveTerminalTasks(ctx, now)
			if aerr != nil && !errors.Is(aerr, context.Canceled) {
				r.opts.Logger.Warn("terminal task archive failed", "err", aerr)
			}
			if events > 0 || archived > 0 || len(files) > 0 || deleted > 0 {
				r.opts.Logger.Info("storage cleanup completed",
					"task_events_deleted", events,
					"tasks_archived", archived,
					"tasks_deleted", deleted,
					"archive_files", len(files))
			}
		case <-idemTicker.C:
			now := r.opts.Now().UTC()
			n, err := r.SweepIdempotency(ctx, now)
			if err != nil && !errors.Is(err, context.Canceled) {
				r.opts.Logger.Warn("idempotency cleanup failed", "err", err)
			}
			if n > 0 {
				r.opts.Logger.Info("idempotency cleanup completed", "deleted", n)
			}
		case <-walTicker.C:
			res, err := r.Checkpoint(ctx)
			if err != nil && !errors.Is(err, context.Canceled) {
				r.opts.Logger.Warn("wal checkpoint failed", "err", err)
				continue
			}
			if res.Busy != 0 {
				r.opts.Logger.Warn("wal checkpoint busy", "log_frames", res.LogFrames, "checkpointed", res.Checkpointed)
			}
		}
	}
}

func (r *Runner) logReport(rep CleanupReport) {
	if rep.TaskEventsDeleted > 0 || rep.IdempotencyDeleted > 0 ||
		rep.TasksArchived > 0 || rep.TasksDeleted > 0 || len(rep.ArchiveFiles) > 0 {
		r.opts.Logger.Info("storage cleanup completed",
			"task_events_deleted", rep.TaskEventsDeleted,
			"idempotency_deleted", rep.IdempotencyDeleted,
			"tasks_archived", rep.TasksArchived,
			"tasks_deleted", rep.TasksDeleted,
			"archive_files", len(rep.ArchiveFiles))
	}
}
