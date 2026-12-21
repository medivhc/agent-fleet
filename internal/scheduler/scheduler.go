// Package scheduler owns the queue, leases, dispatch workers, cancellation,
// retry and crash recovery. Only the scheduler and reconciler change task
// state; api hands commands here and never dispatches directly.
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/medivhc/agent-fleet/internal/aggregate"
	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/id"
	"github.com/medivhc/agent-fleet/internal/migration"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/results"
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
	IssuerMaxRunning   int
	DispatchWorkers    int
	DefaultMaxAttempts int
	LeaseTTL           time.Duration
	// PriorityAgingAfter adds +1 (capped at 10) to a queued task's effective
	// priority once it has waited this long (§7.6). Zero uses the 5m default.
	PriorityAgingAfter time.Duration
	// PollInterval is how often the queue is scanned when no Enqueue wakeup
	// arrives. ReconcileInterval controls active-attempt reconciliation.
	PollInterval      time.Duration
	ReconcileInterval time.Duration
	// AutoMigrateBackoff throttles retries after a failed automatic handoff for
	// the same source attempt. AutoMigrateMaxFailures bounds how many failed
	// attempts the scheduler makes before falling back to normal
	// reconcile/retry behavior. Zero values use production defaults.
	AutoMigrateBackoff     time.Duration
	AutoMigrateMaxFailures int
	// CancelTimeout bounds the asynchronous runtime cancel call made after a
	// task tree is committed cancelled (§5.4). Zero uses the 5s default.
	CancelTimeout time.Duration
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
	Results    *results.Service
	Aggregator aggregate.Aggregator
	Migrator   migration.Migrator
	Audit      audit.Recorder
	Clock      domain.Clock
	IDs        domain.IDGenerator
	Rand       domain.Rand
	Metrics    obs.Metrics
	Tracer     obs.Tracer
	Options    Options
	Logger     *slog.Logger
}

const (
	defaultMaxRunning       = 32
	defaultIssuerMaxRunning = 8
	defaultPriorityAging    = 5 * time.Minute
	defaultWorkers          = 8
	defaultLeaseTTL         = 30 * time.Second
	defaultPollEvery        = 50 * time.Millisecond
	defaultReconcileIn      = time.Second
	defaultMaxAttempts      = 3

	defaultAutoMigrateBackoff     = 5 * time.Second
	defaultAutoMigrateMaxFailures = 3
	autoMigrationStaleAfter       = 30 * time.Second
	defaultCancelTimeout          = 5 * time.Second
)

type scheduler struct {
	deps Deps

	mu      sync.Mutex
	autoMu  sync.Mutex
	running bool
	ctx     context.Context
	cancel  context.CancelFunc
	active  map[domain.AttemptID]domain.NodeID

	loops   sync.WaitGroup
	workers sync.WaitGroup
	bg      sync.WaitGroup
	sem     chan struct{}
	wake    chan struct{}
	owner   string
}

var _ Service = (*scheduler)(nil)

// New returns a scheduler ready to Start.
func New(deps Deps) Service {
	if deps.Clock == nil {
		deps.Clock = clock.System{}
	}
	if deps.IDs == nil {
		deps.IDs = id.New()
	}
	if deps.Router == nil {
		deps.Router = routing.New(routing.Options{})
	}
	if deps.Logger == nil {
		deps.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if deps.Options.MaxRunningTasks <= 0 {
		deps.Options.MaxRunningTasks = defaultMaxRunning
	}
	if deps.Options.IssuerMaxRunning <= 0 {
		deps.Options.IssuerMaxRunning = defaultIssuerMaxRunning
	}
	if deps.Options.PriorityAgingAfter <= 0 {
		deps.Options.PriorityAgingAfter = defaultPriorityAging
	}
	if deps.Options.DispatchWorkers <= 0 {
		deps.Options.DispatchWorkers = defaultWorkers
	}
	if deps.Options.DefaultMaxAttempts <= 0 {
		deps.Options.DefaultMaxAttempts = defaultMaxAttempts
	}
	if deps.Options.LeaseTTL <= 0 {
		deps.Options.LeaseTTL = defaultLeaseTTL
	}
	if deps.Options.PollInterval <= 0 {
		deps.Options.PollInterval = defaultPollEvery
	}
	if deps.Options.ReconcileInterval <= 0 {
		deps.Options.ReconcileInterval = defaultReconcileIn
	}
	if deps.Options.AutoMigrateBackoff <= 0 {
		deps.Options.AutoMigrateBackoff = defaultAutoMigrateBackoff
	}
	if deps.Options.AutoMigrateMaxFailures <= 0 {
		deps.Options.AutoMigrateMaxFailures = defaultAutoMigrateMaxFailures
	}
	if deps.Options.CancelTimeout <= 0 {
		deps.Options.CancelTimeout = defaultCancelTimeout
	}
	if deps.Dispatcher == nil && deps.Store != nil && deps.Results != nil && deps.Runtime != nil {
		deps.Dispatcher = NewHTTPDispatcher(DispatcherDeps{
			Store: deps.Store, Results: deps.Results, Runtime: deps.Runtime,
			Clock: deps.Clock, IDs: deps.IDs, Logger: deps.Logger,
		})
	}
	return &scheduler{
		deps:   deps,
		active: make(map[domain.AttemptID]domain.NodeID),
		wake:   make(chan struct{}, 1),
		owner:  "scheduler",
	}
}

// Start launches the queue and reconciliation loops. It returns immediately;
// workers run in the caller-provided context until Stop or ctx cancels.
func (s *scheduler) Start(ctx context.Context) error {
	if s.deps.Store == nil {
		return fmt.Errorf("scheduler.Start: store is not configured")
	}
	if s.deps.Dispatcher == nil {
		return fmt.Errorf("scheduler.Start: dispatcher is not configured")
	}
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return fmt.Errorf("scheduler.Start: already running")
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.ctx = runCtx
	s.cancel = cancel
	s.running = true
	s.sem = make(chan struct{}, s.deps.Options.DispatchWorkers)
	s.mu.Unlock()

	s.loops.Add(2)
	go s.queueLoop(runCtx)
	go s.reconcileLoop(runCtx)
	s.signalWake()
	return nil
}

// Stop stops claiming new tasks, cancels polling and waits for in-flight
// workers/log loops until ctx expires. In-flight attempts left behind stay
// non-terminal in SQLite for the next coordinator's reconciler.
func (s *scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return nil
	}
	s.running = false
	cancel := s.cancel
	s.cancel = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.loops.Wait()
	done := make(chan struct{})
	go func() {
		s.workers.Wait()
		s.bg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *scheduler) Enqueue(_ context.Context, _ domain.TaskID) error {
	s.signalWake()
	return nil
}

func (s *scheduler) signalWake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *scheduler) queueLoop(ctx context.Context) {
	defer s.loops.Done()
	ticker := time.NewTicker(s.deps.Options.PollInterval)
	defer ticker.Stop()
	s.queueTick(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.queueTick(ctx)
		case <-s.wake:
			s.queueTick(ctx)
		}
	}
}

func (s *scheduler) reconcileLoop(ctx context.Context) {
	defer s.loops.Done()
	ticker := time.NewTicker(s.deps.Options.ReconcileInterval)
	defer ticker.Stop()
	s.reconcileTick(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcileTick(ctx)
		}
	}
}

func (s *scheduler) queueTick(ctx context.Context) {
	if ctx.Err() != nil || s.deps.Store == nil || s.deps.Dispatcher == nil {
		return
	}
	// Enforce absolute task deadlines before promoting retries, migrating or
	// claiming work so an expired task never gets dispatched again.
	s.expireDeadlines(ctx, s.deps.Clock.Now().UTC())
	if s.deps.Results != nil {
		if n, err := s.deps.Results.PromoteDueRetries(ctx, 100); err != nil {
			if ctx.Err() == nil {
				s.deps.Logger.Debug("retry promotion failed", "err", err)
			}
		} else if n > 0 {
			s.deps.Logger.Debug("promoted retry tasks", "count", n)
			if s.deps.Metrics != nil {
				s.deps.Metrics.Inc("fleet_retry_promoted_total", map[string]string{})
			}
		}
	}
	// Evaluate automatic migration and the claim-loop migration gate against
	// the same snapshot. Otherwise claimOne could observe a migration backoff
	// as expired microseconds after autoMigrateTick saw it still active, and
	// cold-dispatch a context-free retry in the gap. Claim timestamps and
	// deadlines still use a fresh clock reading after migration work.
	migrationNow := s.deps.Clock.Now().UTC()
	s.autoMigrateTickAt(ctx, migrationNow)
	if s.deps.Metrics != nil {
		if tasks, _, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{State: domain.TaskQueued, Limit: 200}); err == nil {
			s.deps.Metrics.Gauge("fleet_queue_depth", float64(len(tasks)), nil)
		}
		s.deps.Metrics.Gauge("fleet_tasks_inflight", float64(len(s.activeSnapshot())), nil)
	}

	nodes, err := s.nodeSnapshot(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.Warn("scheduler node snapshot failed", "err", err)
		}
		return
	}
	s.publishNodeMetrics(nodes)

	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case s.sem <- struct{}{}:
		default:
			return
		}
		launched := s.claimOne(ctx, nodes, migrationNow)
		if !launched {
			<-s.sem
			return
		}
		if s.deps.Metrics != nil {
			s.deps.Metrics.Inc("fleet_dispatch_total", map[string]string{})
		}
	}
}

// publishNodeMetrics refreshes the per-node health and running gauges from the
// persisted node snapshot. Running includes dispatching+running attempts, so
// recovered attempts and attempts reconciled after restart are counted too.
func (s *scheduler) publishNodeMetrics(nodes []domain.Node) {
	if s.deps.Metrics == nil {
		return
	}
	for _, n := range nodes {
		healthy := 0.0
		if n.Status == domain.NodeHealthy || n.Status == domain.NodeDegraded {
			healthy = 1.0
		}
		labels := map[string]string{"node": string(n.ID)}
		s.deps.Metrics.Gauge("fleet_node_healthy", healthy, labels)
		s.deps.Metrics.Gauge("fleet_node_running", float64(n.Running), labels)
	}
}

func (s *scheduler) activeSnapshot() []domain.AttemptID {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.AttemptID, 0, len(s.active))
	for id := range s.active {
		out = append(out, id)
	}
	return out
}

func (s *scheduler) nodeSnapshot(ctx context.Context) ([]domain.Node, error) {
	var nodes []domain.Node
	var err error
	if s.deps.Registry != nil {
		nodes, err = s.deps.Registry.Snapshot(ctx)
		if err != nil {
			return nil, err
		}
		return nodes, nil
	}
	nodes, err = s.deps.Store.ListNodes(ctx)
	if err != nil {
		return nil, err
	}
	counts, err := s.deps.Store.ListNodeAttemptCounts(ctx)
	if err != nil {
		return nil, err
	}
	for i := range nodes {
		nodes[i].ApplyAttemptCounts(counts[nodes[i].ID])
	}
	return nodes, nil
}

// claimOne claims at most one queued task. The caller holds one semaphore slot
// and releases it if claimOne returns false.
func (s *scheduler) claimOne(ctx context.Context, nodes []domain.Node, migrationNow time.Time) bool {
	s.mu.Lock()
	if len(s.active) >= s.deps.Options.MaxRunningTasks {
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()

	now := s.deps.Clock.Now().UTC()
	tasks, err := s.deps.Store.ListQueuedForClaim(ctx, now, s.deps.Options.PriorityAgingAfter, 200)
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.Warn("scheduler list queued failed", "err", err)
		}
		return false
	}
	issuerLimit := s.deps.Options.IssuerMaxRunning
	activeByIssuer, err := s.deps.Store.CountActiveTasksByIssuer(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.Warn("scheduler count active issuers failed", "err", err)
		}
		return false
	}
	nodeByID := make(map[domain.NodeID]domain.Node, len(nodes))
	for _, n := range nodes {
		nodeByID[n.ID] = n
	}
	for _, t := range tasks {
		if ctx.Err() != nil {
			return false
		}
		if t.Deadline != nil && !now.Before(*t.Deadline) {
			s.expireQueued(ctx, t, now)
			continue
		}
		// A queued task that is waiting on automatic migration backoff or an
		// in-progress handoff must not be cold-dispatched by this loop.
		if s.skipQueuedForAutoMigration(ctx, t, migrationNow) {
			continue
		}
		if issuerLimit > 0 && activeByIssuer[t.Issuer] >= issuerLimit {
			s.markQueuedReason(ctx, t, "issuer_max_running")
			continue
		}
		attemptNo := t.Attempts + 1
		decision, rerr := s.deps.Router.Route(ctx, t, nodes, attemptNo)
		if errors.Is(rerr, domain.ErrNoCandidate) {
			s.markQueuedReason(ctx, t, "no_capacity")
			continue
		}
		if rerr != nil || decision.NodeID == "" {
			continue
		}
		node, ok := nodeByID[decision.NodeID]
		if !ok {
			continue
		}
		attempt := domain.Attempt{
			ID:             domain.AttemptID(s.deps.IDs.New(domain.PrefixAttempt)),
			TaskID:         t.ID,
			Number:         attemptNo,
			NodeID:         decision.NodeID,
			State:          domain.AttemptDispatching,
			IdempotencyKey: fmt.Sprintf("%s:%d", t.ID, attemptNo),
			DispatchAt:     &now,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		payload, _ := json.Marshal(map[string]any{
			"task_id": string(t.ID), "attempt": attemptNo, "node_id": string(decision.NodeID),
			"score": decision.Score, "reasons": decision.Reasons,
		})
		// Mark the attempt active in the same critical section as the claim so
		// the reconciler can never observe a freshly claimed attempt as orphaned.
		s.mu.Lock()
		if len(s.active) >= s.deps.Options.MaxRunningTasks {
			s.mu.Unlock()
			return false
		}
		cl, cerr := s.deps.Store.ClaimTask(ctx, t.ID, decision.NodeID, attempt, s.owner,
			s.deps.Options.LeaseTTL, payload, now)
		if cerr != nil {
			s.mu.Unlock()
			if !errors.Is(cerr, domain.ErrConflict) && !errors.Is(cerr, domain.ErrNotFound) && ctx.Err() == nil {
				s.deps.Logger.Debug("scheduler claim failed", "task_id", t.ID, "err", cerr)
			}
			continue
		}
		s.active[cl.Attempt.ID] = decision.NodeID
		s.mu.Unlock()

		// Reflect the newly claimed attempt in this tick's routing snapshot so
		// subsequent claims in the same batch respect max_concurrent.
		for i := range nodes {
			if nodes[i].ID != decision.NodeID {
				continue
			}
			nodes[i].ApplyAttemptCounts(domain.NodeAttemptCounts{
				Running: nodes[i].Running + 1,
				Queued:  nodes[i].Queued,
			})
			s.publishNodeMetrics(nodes[i : i+1])
			break
		}

		s.workers.Add(1)
		go s.runWorker(ctx, cl, node)
		return true
	}
	return false
}

func (s *scheduler) runWorker(ctx context.Context, cl domain.Claim, node domain.Node) {
	defer s.workers.Done()
	defer func() {
		<-s.sem
		s.mu.Lock()
		delete(s.active, cl.Attempt.ID)
		s.mu.Unlock()
		s.refreshNodeRunningMetric(cl.Attempt.NodeID)
		s.signalWake()
	}()
	_, err := s.deps.Dispatcher.Dispatch(ctx, cl.Task, node, cl.Attempt)
	if err != nil && ctx.Err() == nil {
		s.deps.Logger.Warn("dispatch ended with error",
			"task_id", cl.Task.ID, "attempt_id", cl.Attempt.ID, "err", err)
	}
	s.recordDispatchOutcome(ctx, cl.Attempt.NodeID, cl.Attempt.ID)
}

// recordDispatchOutcome feeds the terminal attempt outcome back to the node
// circuit breaker (§7.7). Terminal state/error are read from the store because
// dispatchers report through results.Service and may return the original
// in-flight attempt value.
func (s *scheduler) recordDispatchOutcome(ctx context.Context, nodeID domain.NodeID, attemptID domain.AttemptID) {
	rec, ok := s.deps.Registry.(registry.DispatchRecorder)
	if !ok || s.deps.Store == nil || nodeID == "" || attemptID == "" {
		return
	}
	if ctx.Err() != nil {
		return
	}
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	a, err := s.deps.Store.GetAttempt(opCtx, attemptID)
	if err != nil {
		s.deps.Logger.Debug("dispatch outcome attempt lookup failed",
			"attempt_id", attemptID, "err", err)
		return
	}
	switch a.State {
	case domain.AttemptSucceeded:
		if err := rec.RecordDispatchSuccess(opCtx, nodeID); err != nil && opCtx.Err() == nil {
			s.deps.Logger.Debug("record node dispatch success failed", "node_id", nodeID, "err", err)
		}
	case domain.AttemptFailed, domain.AttemptLost:
		if a.Error == nil {
			return
		}
		if err := rec.RecordDispatchFailure(opCtx, nodeID, a.Error.Code, a.Error.Message); err != nil && opCtx.Err() == nil {
			s.deps.Logger.Debug("record node dispatch failure failed", "node_id", nodeID, "err", err)
		}
	}
}

// refreshNodeRunningMetric publishes the persisted active-attempt count for one
// node immediately after a worker ends instead of waiting for the next tick.
func (s *scheduler) refreshNodeRunningMetric(id domain.NodeID) {
	if s.deps.Metrics == nil || s.deps.Store == nil || id == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	counts, err := s.deps.Store.ListNodeAttemptCounts(ctx)
	if err != nil {
		return
	}
	s.deps.Metrics.Gauge("fleet_node_running", float64(counts[id].Running),
		map[string]string{"node": string(id)})
}

// markQueuedReason records why a task is still waiting (§7.6) without changing
// its queued state. It is a no-op when the reason is already set, so repeated
// queue ticks do not update the row or append duplicate task.queued events.
func (s *scheduler) markQueuedReason(ctx context.Context, t domain.Task, reason string) {
	if t.StateReason == reason {
		return
	}
	now := s.deps.Clock.Now().UTC()
	payload, _ := json.Marshal(map[string]any{
		"task_id": string(t.ID), "state": string(domain.TaskQueued), "reason": reason,
	})
	_, err := s.deps.Store.UpdateTaskWithEvent(ctx, t.ID, t.Version, func(task *domain.Task) error {
		if task.State != domain.TaskQueued {
			return domain.ErrConflict
		}
		task.StateReason = reason
		return nil
	}, domain.TaskEvent{Type: domain.EventTaskQueued, Payload: payload, CreatedAt: now})
	if err != nil && !errors.Is(err, domain.ErrConflict) && !errors.Is(err, domain.ErrNotFound) && ctx.Err() == nil {
		s.deps.Logger.Debug("scheduler mark queued reason failed",
			"task_id", t.ID, "reason", reason, "err", err)
	}
}

func (s *scheduler) expireQueued(ctx context.Context, t domain.Task, now time.Time) {
	payload, _ := json.Marshal(map[string]any{
		"task_id": string(t.ID), "state": string(domain.TaskFailed), "code": "deadline_exceeded",
	})
	_, err := s.deps.Store.UpdateTaskWithEvent(ctx, t.ID, t.Version, func(task *domain.Task) error {
		if task.State != domain.TaskQueued {
			return domain.ErrConflict
		}
		task.State = domain.TaskFailed
		task.StateReason = "deadline_exceeded"
		task.LastError = &domain.TaskError{
			Code: "deadline_exceeded", Message: "task deadline passed before dispatch", Retryable: false,
		}
		task.FinishedAt = &now
		task.NextAttemptAt = nil
		return nil
	}, domain.TaskEvent{Type: domain.EventTaskFailed, Payload: payload, CreatedAt: now})
	if err != nil {
		if !errors.Is(err, domain.ErrConflict) && ctx.Err() == nil {
			s.deps.Logger.Debug("expire queued task failed", "task_id", t.ID, "err", err)
		}
		return
	}
	s.recordAudit(ctx, "task.expired", t.ID, map[string]any{
		"state": string(domain.TaskFailed),
		"code":  "deadline_exceeded",
	})
}

// expireDeadlines fails every non-terminal task whose absolute deadline has
// passed. Queued tasks keep the existing pre-dispatch behaviour; active tasks
// close their attempt in the same transaction and schedule a background
// runtime cancel, matching §5.2/§14.3 ("到期 → cancel + failed").
func (s *scheduler) expireDeadlines(ctx context.Context, now time.Time) {
	if ctx.Err() != nil || s.deps.Store == nil {
		return
	}
	tasks, err := s.deps.Store.ListExpiredTasks(ctx, now, 200)
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.Debug("list expired tasks failed", "err", err)
		}
		return
	}
	for _, t := range tasks {
		if ctx.Err() != nil {
			return
		}
		if t.State == domain.TaskQueued {
			s.expireQueued(ctx, t, now)
			continue
		}
		s.expireActiveTask(ctx, t, now)
	}
}

func (s *scheduler) expireActiveTask(ctx context.Context, t domain.Task, now time.Time) {
	updated, active, err := s.deps.Store.ExpireTask(ctx, t.ID, now)
	if err != nil {
		if !errors.Is(err, domain.ErrConflict) && !errors.Is(err, domain.ErrNotFound) && ctx.Err() == nil {
			s.deps.Logger.Debug("expire active task failed", "task_id", t.ID, "err", err)
		}
		return
	}
	s.signalWake()
	s.recordAudit(ctx, "task.expired", t.ID, map[string]any{
		"state":          string(updated.State),
		"previous_state": string(t.State),
		"code":           "deadline_exceeded",
		"deadline":       updated.Deadline,
	})
	s.deps.Logger.Info("task deadline expired",
		"task_id", t.ID, "previous_state", string(t.State), "attempts", len(active))
	if s.deps.Dispatcher != nil && len(active) > 0 {
		s.cancelRuntimeAsync(ctx, active)
	}
}

func (s *scheduler) recordAudit(ctx context.Context, action string, taskID domain.TaskID, detail map[string]any) {
	if s.deps.Audit == nil {
		return
	}
	raw, err := json.Marshal(detail)
	if err != nil || len(raw) == 0 {
		raw = []byte(`{}`)
	}
	if err := s.deps.Audit.Append(ctx, audit.Event{
		TS:     s.deps.Clock.Now().UTC(),
		Actor:  s.owner,
		Action: action,
		TaskID: &taskID,
		Detail: raw,
	}); err != nil && ctx.Err() == nil {
		s.deps.Logger.Warn("audit append failed", "action", action, "task_id", taskID, "err", err)
	}
}

func (s *scheduler) reconcileTick(ctx context.Context) {
	if ctx.Err() != nil || s.deps.Store == nil || s.deps.Dispatcher == nil {
		return
	}
	s.expireDeadlines(ctx, s.deps.Clock.Now().UTC())
	s.autoMigrateTick(ctx)
	for _, state := range []domain.TaskState{domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning} {
		tasks, _, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{State: state, Limit: 200})
		if err != nil {
			if ctx.Err() == nil {
				s.deps.Logger.Debug("reconcile list failed", "state", state, "err", err)
			}
			continue
		}
		for _, t := range tasks {
			if ctx.Err() != nil {
				return
			}
			attempts, err := s.deps.Store.ListAttempts(ctx, t.ID)
			if err != nil {
				continue
			}
			var active *domain.Attempt
			for i := len(attempts) - 1; i >= 0; i-- {
				if !domain.IsTerminalAttemptState(attempts[i].State) {
					active = &attempts[i]
					break
				}
			}
			if active == nil {
				continue
			}
			s.mu.Lock()
			_, live := s.active[active.ID]
			s.mu.Unlock()
			if live {
				continue
			}
			if _, rerr := s.deps.Dispatcher.Reconcile(ctx, t, *active); rerr != nil && ctx.Err() == nil {
				s.deps.Logger.Debug("reconcile attempt failed",
					"task_id", t.ID, "attempt_id", active.ID, "err", rerr)
			}
			s.recordDispatchOutcome(ctx, active.NodeID, active.ID)
		}
	}
	if s.deps.Results != nil {
		parents, _, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{State: domain.TaskAggregating, Limit: 200})
		if err == nil {
			for _, p := range parents {
				if ctx.Err() != nil {
					return
				}
				for i := 0; i < 4; i++ {
					_, eerr := s.deps.Results.EvaluateParent(ctx, p.ID)
					if !errors.Is(eerr, domain.ErrConflict) {
						break
					}
				}
			}
		}
	}
}

// autoMigrateTick implements §10.4 automatic logical handoff. It looks for
// active attempts on unavailable nodes and lost attempts waiting for a retry,
// and hands their task context to a healthy capable node before the normal
// reconciler turns the failure into a context-free retry.
func (s *scheduler) autoMigrateTick(ctx context.Context) {
	s.autoMigrateTickAt(ctx, s.deps.Clock.Now().UTC())
}

func (s *scheduler) autoMigrateTickAt(ctx context.Context, now time.Time) {
	if s.deps.Migrator == nil || s.deps.Store == nil || s.deps.Router == nil || ctx.Err() != nil {
		return
	}
	s.autoMu.Lock()
	defer s.autoMu.Unlock()
	nodes, err := s.nodeSnapshot(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.Debug("auto migration node snapshot failed", "err", err)
		}
		return
	}
	byID := make(map[domain.NodeID]domain.Node, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	for _, state := range []domain.TaskState{
		domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning, domain.TaskRetryWait, domain.TaskQueued,
	} {
		tasks, _, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{State: state, Limit: 200})
		if err != nil {
			if ctx.Err() == nil {
				s.deps.Logger.Debug("auto migration list failed", "state", state, "err", err)
			}
			continue
		}
		for _, t := range tasks {
			if ctx.Err() != nil {
				return
			}
			s.autoMigrateTask(ctx, t, nodes, byID, now)
		}
	}
}

// autoMigrateTask evaluates one task and executes at most one handoff.
func (s *scheduler) autoMigrateTask(ctx context.Context, t domain.Task, nodes []domain.Node, byID map[domain.NodeID]domain.Node, now time.Time) {
	if !autoMigrationEnabled(t) {
		return
	}
	attempts, err := s.deps.Store.ListAttempts(ctx, t.ID)
	if err != nil || len(attempts) == 0 {
		return
	}
	latest := attempts[0]
	for _, a := range attempts[1:] {
		if a.Number > latest.Number {
			latest = a
		}
	}
	// A lost attempt may sit in retry_wait (backoff) or already be promoted
	// to queued; both are candidates for context-preserving handoff. Other
	// terminal attempts are ordinary retry/result paths, not migrations.
	lostRetry := latest.State == domain.AttemptLost &&
		(t.State == domain.TaskRetryWait || t.State == domain.TaskQueued)
	if !lostRetry && domain.IsTerminalAttemptState(latest.State) {
		return
	}
	fromID := latest.NodeID
	if fromID == "" && t.AssignedNode != nil {
		fromID = *t.AssignedNode
	}
	if fromID == "" {
		return
	}
	fromNode, hasFrom := byID[fromID]
	if !hasFrom {
		fromNode = domain.Node{ID: fromID, Status: domain.NodeOffline}
	}
	// The virtual platoon node has no agent-runtime session to extract or hand
	// off; retries re-submit to platoon through normal dispatch instead.
	if hasFrom && domain.IsVirtualNodeEndpoint(fromNode.Endpoint) {
		return
	}
	// Active attempts are only migrated when their node is offline or
	// quarantined. A lost attempt (node loss, session_not_found, incomplete
	// dispatch) cannot continue its old session even if the source node is
	// healthy, so its context is migrated to another healthy target.
	if !lostRetry && nodeAvailableForAutoMigration(fromNode) {
		return
	}

	migs, err := s.deps.Store.ListMigrations(ctx, t.ID)
	if err != nil {
		return
	}
	failures := 0
	var lastFailed *domain.Migration
	for i := range migs {
		m := &migs[i]
		if m.AttemptID == nil || *m.AttemptID != latest.ID {
			continue
		}
		switch m.State {
		case domain.MigrationFailed:
			failures++
			if lastFailed == nil || m.UpdatedAt.After(lastFailed.UpdatedAt) ||
				(m.UpdatedAt.Equal(lastFailed.UpdatedAt) && m.CreatedAt.After(lastFailed.CreatedAt)) {
				lastFailed = m
			}
		case domain.MigrationCompleted:
			// Already handoff-committed; the task snapshot is stale or another
			// loop completed it. Never create a second session for this attempt.
			return
		default:
			// A concurrent manual handoff or a migration crashed mid-flight.
			// Leave fresh in-progress records alone and let Execute retry stale
			// ones on a later tick (they update the same task/attempt).
			if now.Sub(m.UpdatedAt) < autoMigrationStaleAfter {
				return
			}
		}
	}
	// A manual retry after migration exhaustion gets a fresh cold attempt
	// instead of being immediately trapped in awaiting_human by the old
	// source attempt's failure history.
	manuallyRetried := t.State == domain.TaskQueued &&
		t.Metadata["auto_migration_exhausted_attempt"] == string(latest.ID)
	if manuallyRetried {
		return
	}
	if failures >= s.deps.Options.AutoMigrateMaxFailures {
		s.holdTaskForHuman(ctx, t.ID, latest, fromNode.ID, failures, lastFailed)
		return
	}
	if lastFailed != nil && now.Sub(lastFailed.UpdatedAt) < s.deps.Options.AutoMigrateBackoff {
		// Keep the task in retry_wait until the next migration attempt. Without
		// this, PromoteDueRetries would dispatch a context-free cold attempt
		// before the migration backoff elapsed.
		s.deferRetryWait(ctx, t.ID, lastFailed.UpdatedAt.Add(s.deps.Options.AutoMigrateBackoff))
		return
	}

	candidates := make([]domain.Node, 0, len(nodes))
	for _, n := range nodes {
		if n.ID == fromID || n.Status != domain.NodeHealthy || domain.IsVirtualNodeEndpoint(n.Endpoint) {
			continue
		}
		candidates = append(candidates, n)
	}
	if len(candidates) == 0 {
		return
	}
	decision, rerr := s.deps.Router.Route(ctx, t, candidates, latest.Number+1)
	if rerr != nil || decision.NodeID == "" {
		return
	}
	target, ok := byID[decision.NodeID]
	if !ok || target.ID == fromNode.ID {
		return
	}
	plan, perr := s.deps.Migrator.Plan(ctx, t, fromNode, target)
	if perr != nil {
		s.deps.Logger.Debug("auto migration plan skipped",
			"task_id", t.ID, "attempt_id", latest.ID, "from", fromID, "to", target.ID, "err", perr)
		return
	}
	res, eerr := s.deps.Migrator.Execute(ctx, plan)
	if eerr != nil {
		if ctx.Err() != nil {
			return
		}
		if s.deps.Metrics != nil {
			s.deps.Metrics.Inc("fleet_migration_total", map[string]string{
				"mode":   string(plan.Mode),
				"result": "failed",
			})
		}
		s.deps.Logger.Warn("auto migration failed",
			"task_id", t.ID, "attempt_id", latest.ID,
			"from", fromNode.ID, "to", target.ID, "err", eerr)
		s.recordAudit(ctx, "task.auto_migration_failed", t.ID, map[string]any{
			"attempt_id":   string(latest.ID),
			"attempt_no":   latest.Number,
			"from_node":    string(fromNode.ID),
			"to_node":      string(target.ID),
			"migration_id": string(plan.MigrationID),
			"error":        eerr.Error(),
		})
		newFailures := failures + 1
		failedAt := s.deps.Clock.Now().UTC()
		if newFailures >= s.deps.Options.AutoMigrateMaxFailures {
			failed := domain.Migration{
				ID: plan.MigrationID, TaskID: t.ID, FromNode: fromNode.ID,
				ToNode: target.ID, State: domain.MigrationFailed, LastError: eerr.Error(),
				UpdatedAt: failedAt,
			}
			s.holdTaskForHuman(ctx, t.ID, latest, fromNode.ID, newFailures, &failed)
			return
		}
		// If the task is already in retry_wait, push its promotion past the
		// migration backoff so it cannot be dispatched cold in the meantime.
		s.deferRetryWait(ctx, t.ID, failedAt.Add(s.deps.Options.AutoMigrateBackoff))
		return
	}
	if s.deps.Metrics != nil {
		s.deps.Metrics.Inc("fleet_migration_total", map[string]string{
			"mode":   string(res.Mode),
			"result": "ok",
		})
	}
	s.deps.Logger.Info("auto migration committed",
		"task_id", t.ID, "attempt_id", latest.ID, "from", fromNode.ID, "to", target.ID,
		"migration_id", res.MigrationID, "new_attempt", res.NewAttemptNo, "reused", res.Reused)
	s.recordAudit(ctx, "task.auto_migrated", t.ID, map[string]any{
		"attempt_id":      string(latest.ID),
		"attempt_no":      latest.Number,
		"from_node":       string(fromNode.ID),
		"to_node":         string(target.ID),
		"migration_id":    string(res.MigrationID),
		"new_attempt":     res.NewAttemptNo,
		"new_session":     res.NewSessionID,
		"mode":            string(res.Mode),
		"workspace_moved": res.WorkspaceMoved,
		"reused":          res.Reused,
	})
	s.signalWake()
}

func autoMigrationEnabled(t domain.Task) bool {
	switch strings.ToLower(strings.TrimSpace(t.Metadata["migration"])) {
	case "never", "manual":
		return false
	default:
		return true
	}
}

func nodeAvailableForAutoMigration(n domain.Node) bool {
	switch n.Status {
	case domain.NodeOffline, domain.NodeQuarantined:
		return false
	default:
		return true
	}
}

// skipQueuedForAutoMigration reports whether a queued task with a lost latest
// attempt is still inside automatic-migration backoff, has a fresh in-progress
// migration, or has exhausted its migration budget and should be handed to
// awaiting_human instead of being claimed as a cold attempt.
func (s *scheduler) skipQueuedForAutoMigration(ctx context.Context, t domain.Task, now time.Time) bool {
	if s.deps.Migrator == nil || !autoMigrationEnabled(t) {
		return false
	}
	attempts, err := s.deps.Store.ListAttempts(ctx, t.ID)
	if err != nil || len(attempts) == 0 {
		return false
	}
	latest := attempts[0]
	for _, a := range attempts[1:] {
		if a.Number > latest.Number {
			latest = a
		}
	}
	if latest.State != domain.AttemptLost ||
		t.Metadata["auto_migration_exhausted_attempt"] == string(latest.ID) {
		return false
	}
	migs, err := s.deps.Store.ListMigrations(ctx, t.ID)
	if err != nil {
		return false
	}
	failures := 0
	for i := range migs {
		m := &migs[i]
		if m.AttemptID == nil || *m.AttemptID != latest.ID {
			continue
		}
		switch m.State {
		case domain.MigrationFailed:
			failures++
			if now.Sub(m.UpdatedAt) < s.deps.Options.AutoMigrateBackoff {
				return true
			}
		case domain.MigrationCompleted:
			// Stale queued snapshot; leave it to the normal claim path only
			// if no migration can run. Never cold-dispatch over a completed
			// handoff record.
			return true
		default:
			if now.Sub(m.UpdatedAt) < autoMigrationStaleAfter {
				return true
			}
		}
	}
	return failures >= s.deps.Options.AutoMigrateMaxFailures
}

// deferRetryWait pushes a retry_wait task's promotion time forward without
// changing its state, so automatic migration can retry after backoff before a
// cold dispatch consumes another attempt.
func (s *scheduler) deferRetryWait(ctx context.Context, taskID domain.TaskID, until time.Time) {
	for i := 0; i < 5; i++ {
		t, err := s.deps.Store.GetTask(ctx, taskID)
		if err != nil || t.State != domain.TaskRetryWait {
			return
		}
		if t.NextAttemptAt != nil && !t.NextAttemptAt.Before(until) {
			return
		}
		err = s.deps.Store.UpdateTask(ctx, t.ID, t.Version, func(task *domain.Task) error {
			if task.State != domain.TaskRetryWait {
				return domain.ErrConflict
			}
			next := until
			task.NextAttemptAt = &next
			return nil
		})
		if err == nil || !errors.Is(err, domain.ErrConflict) {
			if err != nil && ctx.Err() == nil {
				s.deps.Logger.Debug("defer retry wait failed", "task_id", taskID, "err", err)
			}
			return
		}
	}
}

// holdTaskForHuman terminates the active attempt (if any) and moves the task
// to awaiting_human after repeated automatic migration failures. Manual retry
// can return it to queued; the metadata marker prevents the old failure
// history from immediately trapping that manual retry.
func (s *scheduler) holdTaskForHuman(ctx context.Context, taskID domain.TaskID, latest domain.Attempt, fromNode domain.NodeID, failures int, lastFailed *domain.Migration) {
	if !domain.IsTerminalAttemptState(latest.State) {
		now := s.deps.Clock.Now().UTC()
		if err := s.deps.Store.FinishAttempt(ctx, domain.Attempt{
			ID: latest.ID, TaskID: taskID, NodeID: latest.NodeID,
			State: domain.AttemptLost, FinishedAt: &now,
			Error: &domain.TaskError{
				Code: "migration_failed", NodeID: latest.NodeID, Attempt: latest.Number,
				Message: "automatic migration failed repeatedly", Retryable: false,
			},
		}, domain.TaskResult{}); err != nil && !errors.Is(err, domain.ErrConflict) && ctx.Err() == nil {
			s.deps.Logger.Debug("finish attempt before awaiting human failed",
				"task_id", taskID, "attempt_id", latest.ID, "err", err)
		}
	}
	for i := 0; i < 5; i++ {
		cur, err := s.deps.Store.GetTask(ctx, taskID)
		if err != nil || domain.IsTerminalTaskState(cur.State) {
			return
		}
		now := s.deps.Clock.Now().UTC()
		payload, _ := json.Marshal(map[string]any{
			"task_id": string(taskID), "code": "migration_failed",
			"failures": failures, "from_node": string(fromNode),
		})
		event := domain.TaskEvent{
			TaskID: taskID, AttemptID: &latest.ID,
			Type: domain.EventTaskAwaitingHuman, Payload: payload, CreatedAt: now,
		}
		_, err = s.deps.Store.UpdateTaskWithEvent(ctx, cur.ID, cur.Version, func(task *domain.Task) error {
			if domain.IsTerminalTaskState(task.State) {
				return domain.ErrConflict
			}
			nextErr := &domain.TaskError{
				Code: "migration_failed", Retryable: false,
				NodeID: fromNode, Attempt: latest.Number,
				Message: fmt.Sprintf("automatic migration failed %d times", failures),
			}
			task.State = domain.TaskAwaitingHuman
			task.StateReason = "automatic migration failed repeatedly"
			task.LastError = nextErr
			task.NextAttemptAt = nil
			task.LeaseOwner = ""
			task.LeaseUntil = nil
			if task.FinishedAt == nil {
				task.FinishedAt = &now
			}
			if task.Metadata == nil {
				task.Metadata = map[string]string{}
			}
			task.Metadata["auto_migration_exhausted_attempt"] = string(latest.ID)
			return nil
		}, event)
		if errors.Is(err, domain.ErrConflict) {
			continue
		}
		if err != nil {
			if ctx.Err() == nil {
				s.deps.Logger.Warn("hold task for human failed", "task_id", taskID, "err", err)
			}
			return
		}
		detail := map[string]any{
			"attempt_id": string(latest.ID), "attempt_no": latest.Number,
			"from_node": string(fromNode), "failures": failures,
			"code": "migration_failed",
		}
		if lastFailed != nil {
			detail["to_node"] = string(lastFailed.ToNode)
			detail["migration_id"] = string(lastFailed.ID)
			detail["last_error"] = lastFailed.LastError
		}
		s.recordAudit(ctx, "task.auto_migration_exhausted", taskID, detail)
		s.deps.Logger.Warn("automatic migration exhausted; task awaiting human",
			"task_id", taskID, "attempt_id", latest.ID, "failures", failures)
		return
	}
}

// Cancel recursively cancels the task tree in SQLite, then schedules
// best-effort runtime cancellation in the background (§5.4). The task tree is
// terminal before this method returns; runtime failures become cancel_error
// events and never block the caller or change the terminal state.
func (s *scheduler) Cancel(ctx context.Context, taskID domain.TaskID) (int, error) {
	active := s.collectActiveAttempts(ctx, taskID)
	n, err := s.deps.Store.CancelTask(ctx, taskID, "api")
	if err != nil {
		return n, err
	}
	s.signalWake()
	if s.deps.Dispatcher != nil && len(active) > 0 {
		s.cancelRuntimeAsync(ctx, active)
	}
	return n, nil
}

// cancelRuntimeAsync fans out one bounded background cancel per active attempt.
// The context is detached from the HTTP request because the caller returns
// before runtime cancellation completes. Nodes that are unreachable are
// skipped: Store.CancelTask already marked their attempts lost.
func (s *scheduler) cancelRuntimeAsync(parent context.Context, attempts []domain.Attempt) {
	base := context.WithoutCancel(parent)
	for _, a := range attempts {
		if !s.nodeReachableForCancel(base, a.NodeID) {
			s.deps.Logger.Debug("skipping runtime cancel on unreachable node",
				"task_id", a.TaskID, "attempt_id", a.ID, "node_id", a.NodeID)
			continue
		}
		tracked := s.trackBackground()
		go func(a domain.Attempt) {
			if tracked {
				defer s.bg.Done()
			}
			s.cancelRuntimeAttempt(base, a)
		}(a)
	}
}

// trackBackground registers a background cancel with Stop unless the scheduler
// is not running, in which case there is no Stop wait group to attach to.
func (s *scheduler) trackBackground() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.running {
		return false
	}
	s.bg.Add(1)
	return true
}

func (s *scheduler) nodeReachableForCancel(ctx context.Context, id domain.NodeID) bool {
	if id == "" || s.deps.Store == nil {
		return false
	}
	n, err := s.deps.Store.GetNode(ctx, id)
	if err != nil {
		return false
	}
	// Draining nodes still accept cancellation for their running attempts
	// (W-31 drain cancel_running); offline/quarantined/pending nodes do not.
	switch n.Status {
	case domain.NodeHealthy, domain.NodeDegraded, domain.NodeDraining:
		return true
	default:
		return false
	}
}

func (s *scheduler) cancelRuntimeAttempt(base context.Context, a domain.Attempt) {
	timeout := s.deps.Options.CancelTimeout
	if timeout <= 0 {
		timeout = defaultCancelTimeout
	}
	ctx, cancel := context.WithTimeout(base, timeout)
	defer cancel()
	if err := s.deps.Dispatcher.Cancel(ctx, a); err != nil {
		s.recordCancelError(a, err)
	}
}

func (s *scheduler) recordCancelError(a domain.Attempt, cancelErr error) {
	now := s.deps.Clock.Now().UTC()
	payload, _ := json.Marshal(map[string]any{
		"task_id":    string(a.TaskID),
		"attempt_id": string(a.ID),
		"attempt":    a.Number,
		"node_id":    string(a.NodeID),
		"session_id": a.RuntimeSessionID,
		"error":      cancelErr.Error(),
	})
	opCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := s.deps.Store.AppendTaskEvent(opCtx, domain.TaskEvent{
		TaskID: a.TaskID, AttemptID: &a.ID, Type: domain.EventTaskCancelError,
		Payload: payload, CreatedAt: now,
	}); err != nil {
		s.deps.Logger.Warn("record cancel_error event failed",
			"task_id", a.TaskID, "attempt_id", a.ID, "err", err)
	}
	s.deps.Logger.Warn("runtime cancel failed",
		"task_id", a.TaskID, "attempt_id", a.ID, "node_id", a.NodeID, "err", cancelErr)
}

// Retry is the operator retry command: failed/awaiting_human -> queued. The
// queue loop picks the task up on its next tick.
func (s *scheduler) Retry(ctx context.Context, taskID domain.TaskID) error {
	if _, err := s.deps.Store.RetryTask(ctx, taskID, "api"); err != nil {
		return err
	}
	if s.deps.Metrics != nil {
		s.deps.Metrics.Inc("fleet_retry_total", map[string]string{"reason": "manual"})
	}
	s.signalWake()
	return nil
}

func (s *scheduler) collectActiveAttempts(ctx context.Context, root domain.TaskID) []domain.Attempt {
	out := make([]domain.Attempt, 0)
	queue := []domain.TaskID{root}
	seen := map[domain.TaskID]bool{}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if seen[id] {
			continue
		}
		seen[id] = true
		if attempts, err := s.deps.Store.ListAttempts(ctx, id); err == nil {
			for _, a := range attempts {
				if !domain.IsTerminalAttemptState(a.State) && a.RuntimeSessionID != "" {
					out = append(out, a)
				}
			}
		}
		after := ""
		for page := 0; page < 100; page++ {
			children, next, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{
				ParentID: &id, Limit: 200, After: after,
			})
			if err != nil {
				break
			}
			for _, c := range children {
				if !seen[c.ID] {
					queue = append(queue, c.ID)
				}
			}
			if next == "" {
				break
			}
			after = next
		}
	}
	return out
}
