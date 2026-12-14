// Package scheduler owns the queue, leases, dispatch workers, cancellation,
// retry and crash recovery. Only the scheduler and reconciler change task
// state; api hands commands here and never dispatches directly.
package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/medivhc/agent-fleet/internal/aggregate"
	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/migration"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/routing"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/store"
)

// Dispatcher pushes one attempt to the execution plane and reconciles/cancels
// it later (§4.5). The concrete implementation uses runtime.RuntimeClient.
type Dispatcher interface {
	Dispatch(ctx context.Context, t domain.Task, n domain.Node, attempt domain.Attempt) (domain.Attempt, error)
	Reconcile(ctx context.Context, t domain.Task, a domain.Attempt) (domain.Attempt, error)
	Cancel(ctx context.Context, a domain.Attempt) error
}

// Options are the scheduler tunables (from config, copied to avoid a dependency
// on the config package).
type Options struct {
	MaxRunningTasks    int
	MaxQueue           int
	DispatchWorkers    int
	DefaultMaxAttempts int
	LeaseTTL           time.Duration
}

// Service is the command surface exposed to api.
type Service interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Enqueue(ctx context.Context, taskID domain.TaskID) error
	Cancel(ctx context.Context, taskID domain.TaskID) (cancelled int, err error)
	Retry(ctx context.Context, taskID domain.TaskID) error
}

// Deps are the collaborators the scheduler wires together.
type Deps struct {
	Store      store.Store
	Registry   registry.Registry
	Router     routing.Router
	Runtime    runtime.RuntimeFactory
	Dispatcher Dispatcher
	Aggregator aggregate.Aggregator
	Migrator   migration.Migrator
	Audit      audit.Recorder
	Clock      domain.Clock
	IDs        domain.IDGenerator
	Rand       domain.Rand
	Metrics    obs.Metrics
	Tracer     obs.Tracer
	Options    Options
}

type scheduler struct {
	deps Deps
}

var _ Service = (*scheduler)(nil)

// New returns a scheduler skeleton.
func New(deps Deps) Service { return &scheduler{deps: deps} }

// >>> W-11/W-12 TODO: claim loop, worker pool, dispatch/reconcile, retry
// backoff, cancellation and startup recovery. Nothing here is implemented yet.

func (s *scheduler) Start(context.Context) error {
	return fmt.Errorf("scheduler.Start: %w", domain.ErrNotImplemented)
}

func (s *scheduler) Stop(context.Context) error {
	return fmt.Errorf("scheduler.Stop: %w", domain.ErrNotImplemented)
}

func (s *scheduler) Enqueue(context.Context, domain.TaskID) error {
	return fmt.Errorf("scheduler.Enqueue: %w", domain.ErrNotImplemented)
}

func (s *scheduler) Cancel(context.Context, domain.TaskID) (int, error) {
	return 0, fmt.Errorf("scheduler.Cancel: %w", domain.ErrNotImplemented)
}

func (s *scheduler) Retry(context.Context, domain.TaskID) error {
	return fmt.Errorf("scheduler.Retry: %w", domain.ErrNotImplemented)
}
