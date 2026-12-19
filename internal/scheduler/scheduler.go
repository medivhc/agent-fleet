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
	DispatchWorkers    int
	DefaultMaxAttempts int
	LeaseTTL           time.Duration
	// PollInterval is how often the queue is scanned when no Enqueue wakeup
	// arrives. ReconcileInterval controls active-attempt reconciliation.
	PollInterval      time.Duration
	ReconcileInterval time.Duration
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
	defaultMaxRunning  = 32
	defaultWorkers     = 8
	defaultLeaseTTL    = 30 * time.Second
	defaultPollEvery   = 50 * time.Millisecond
	defaultReconcileIn = time.Second
	defaultMaxAttempts = 3
)

type scheduler struct {
	deps Deps

	mu      sync.Mutex
	running bool
	ctx     context.Context
	cancel  context.CancelFunc
	active  map[domain.AttemptID]domain.NodeID

	loops   sync.WaitGroup
	workers sync.WaitGroup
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
	if s.deps.Metrics != nil {
		if tasks, _, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{State: domain.TaskQueued, Limit: 200}); err == nil {
			s.deps.Metrics.Observe("fleet_queue_depth", float64(len(tasks)), nil)
		}
		s.deps.Metrics.Observe("fleet_tasks_inflight", float64(len(s.activeSnapshot())), nil)
	}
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

	nodes, err := s.nodeSnapshot(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.Warn("scheduler node snapshot failed", "err", err)
		}
		return
	}

	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case s.sem <- struct{}{}:
		default:
			return
		}
		launched := s.claimOne(ctx, nodes)
		if !launched {
			<-s.sem
			return
		}
		if s.deps.Metrics != nil {
			s.deps.Metrics.Inc("fleet_dispatch_total", map[string]string{})
		}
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
	} else {
		nodes, err = s.deps.Store.ListNodes(ctx)
	}
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	counts := make(map[domain.NodeID]int)
	for _, nid := range s.active {
		counts[nid]++
	}
	s.mu.Unlock()
	out := make([]domain.Node, len(nodes))
	copy(out, nodes)
	for i := range out {
		if add := counts[out[i].ID]; add > 0 {
			out[i].Running += add
		}
	}
	return out, nil
}

// claimOne claims at most one queued task. The caller holds one semaphore slot
// and releases it if claimOne returns false.
func (s *scheduler) claimOne(ctx context.Context, nodes []domain.Node) bool {
	s.mu.Lock()
	if len(s.active) >= s.deps.Options.MaxRunningTasks {
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()

	tasks, _, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{State: domain.TaskQueued, Limit: 200})
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.Warn("scheduler list queued failed", "err", err)
		}
		return false
	}
	now := s.deps.Clock.Now().UTC()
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
		attemptNo := t.Attempts + 1
		decision, rerr := s.deps.Router.Route(ctx, t, nodes, attemptNo)
		if errors.Is(rerr, domain.ErrNoCandidate) {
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
		s.signalWake()
	}()
	_, err := s.deps.Dispatcher.Dispatch(ctx, cl.Task, node, cl.Attempt)
	if err != nil && ctx.Err() == nil {
		s.deps.Logger.Warn("dispatch ended with error",
			"task_id", cl.Task.ID, "attempt_id", cl.Attempt.ID, "err", err)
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

// Cancel recursively cancels the task tree in SQLite, then best-effort cancels
// the runtime sessions of every active attempt that was part of the tree.
func (s *scheduler) Cancel(ctx context.Context, taskID domain.TaskID) (int, error) {
	active := s.collectActiveAttempts(ctx, taskID)
	n, err := s.deps.Store.CancelTask(ctx, taskID, "api")
	if err != nil {
		return n, err
	}
	if s.deps.Dispatcher != nil {
		for _, a := range active {
			if cerr := s.deps.Dispatcher.Cancel(ctx, a); cerr != nil {
				s.deps.Logger.Warn("runtime cancel failed",
					"task_id", a.TaskID, "attempt_id", a.ID, "err", cerr)
			}
		}
	}
	s.signalWake()
	return n, nil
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
