// Package store is the only persistence entry point. Business modules never
// issue SQL directly; they call the SQLite-backed Store implementation.
package store

import (
	"context"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// Store is the persistence contract from §4.5.
//
// CreateTask must check/write idempotency_keys in the same transaction and
// return the existing task with created=false on a hit.
type Store interface {
	Migrate(ctx context.Context) error
	SchemaVersion(ctx context.Context) (int, error)
	Close() error

	// nodes
	UpsertNode(ctx context.Context, n domain.Node) error
	GetNode(ctx context.Context, id domain.NodeID) (domain.Node, error)
	ListNodes(ctx context.Context) ([]domain.Node, error)
	ListNodeAttemptCounts(ctx context.Context) (map[domain.NodeID]domain.NodeAttemptCounts, error)
	ListNodeActiveTaskIDs(ctx context.Context, id domain.NodeID) ([]domain.TaskID, error)
	UpdateNodeHealth(ctx context.Context, id domain.NodeID, h domain.NodeHealth) error

	// tasks / attempts
	CreateTask(ctx context.Context, t domain.Task, rec domain.IdempotencyRecord) (task domain.Task, created bool, err error)
	CreateTaskWithQueueLimit(ctx context.Context, t domain.Task, rec domain.IdempotencyRecord, maxQueue int) (task domain.Task, created bool, err error)
	GetTask(ctx context.Context, id domain.TaskID) (domain.Task, error)
	ListTasks(ctx context.Context, f domain.TaskFilter) ([]domain.Task, string, error)
	ListQueuedForClaim(ctx context.Context, now time.Time, agingAfter time.Duration, limit int) ([]domain.Task, error)
	ListExpiredTasks(ctx context.Context, now time.Time, limit int) ([]domain.Task, error)
	ExpireTask(ctx context.Context, id domain.TaskID, now time.Time) (domain.Task, []domain.Attempt, error)
	CountActiveTasksByIssuer(ctx context.Context) (map[string]int, error)
	CancelTask(ctx context.Context, id domain.TaskID, actor string) (int, error)
	RetryTask(ctx context.Context, id domain.TaskID, actor string) (domain.Task, error)
	ClaimTask(ctx context.Context, taskID domain.TaskID, nodeID domain.NodeID, attempt domain.Attempt, owner string, ttl time.Duration, routePayload []byte, now time.Time) (domain.Claim, error)
	UpdateTask(ctx context.Context, id domain.TaskID, expectVersion int64, fn func(*domain.Task) error) error
	UpdateTaskWithEvent(ctx context.Context, id domain.TaskID, expectVersion int64, fn func(*domain.Task) error, event domain.TaskEvent) (domain.Task, error)
	CreateAttempt(ctx context.Context, a domain.Attempt) error
	GetAttempt(ctx context.Context, id domain.AttemptID) (domain.Attempt, error)
	UpdateAttempt(ctx context.Context, a domain.Attempt, expectState domain.AttemptState) error
	ListAttempts(ctx context.Context, taskID domain.TaskID) ([]domain.Attempt, error)
	FinishAttempt(ctx context.Context, a domain.Attempt, r domain.TaskResult) error
	FinishAttemptWithArtifacts(ctx context.Context, a domain.Attempt, r domain.TaskResult, refs []domain.ArtifactRef) (int, error)
	PutArtifacts(ctx context.Context, taskID domain.TaskID, attemptID domain.AttemptID, refs []domain.ArtifactRef) (int, error)
	ListArtifacts(ctx context.Context, taskID domain.TaskID) ([]ArtifactRecord, error)
	ListArtifactsPage(ctx context.Context, taskID domain.TaskID, after string, limit int) (ArtifactPage, error)
	AppendTaskEvent(ctx context.Context, e domain.TaskEvent) (int64, error)
	ListTaskEvents(ctx context.Context, id domain.TaskID, after int64, limit int) ([]domain.TaskEvent, int64, error)
	TaskEventPrunedThroughSeq(ctx context.Context, id domain.TaskID) (int64, error)
	PutIdempotency(ctx context.Context, rec domain.IdempotencyRecord) error
	GetIdempotency(ctx context.Context, scope, key string) (domain.IdempotencyRecord, error)
	CreateMigration(ctx context.Context, m domain.Migration) error
	UpdateMigration(ctx context.Context, m domain.Migration) error
	GetMigration(ctx context.Context, id domain.MigrationID) (domain.Migration, error)
	ListMigrations(ctx context.Context, taskID domain.TaskID) ([]domain.Migration, error)
	CommitMigration(ctx context.Context, c MigrationCommit) (domain.Task, error)
	FindCompletedMigration(ctx context.Context, taskID domain.TaskID, oldAttemptID domain.AttemptID) (domain.Migration, bool, error)

	// audit (append-only hash chain)
	AppendAuditEvent(ctx context.Context, ev AuditEvent) (AuditEvent, error)
	ListAuditEvents(ctx context.Context, after int64, limit int) ([]AuditEvent, int64, error)
	VerifyAuditChain(ctx context.Context) (AuditVerifyResult, error)

	// coordinator lease
	AcquireCoordinatorLease(ctx context.Context, owner string, ttl time.Duration, now time.Time) (CoordinatorLease, bool, error)
	RenewCoordinatorLease(ctx context.Context, owner string, ttl time.Duration, now time.Time) (CoordinatorLease, error)
	ReleaseCoordinatorLease(ctx context.Context, owner string) error
	GetCoordinatorLease(ctx context.Context) (CoordinatorLease, bool, error)
}
