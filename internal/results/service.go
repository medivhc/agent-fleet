// Package results turns reported attempt outcomes into task-level state:
// result extraction, usage totals, child aggregation and retry scheduling.
// It is the write path that §9 assigns to the scheduler/reconciler.
package results

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/aggregate"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/store"
)

// ErrAlreadyFinished means another reporter already committed this attempt.
// Callers should treat it as an idempotent success and not schedule a retry.
var ErrAlreadyFinished = errors.New("results: attempt already finished")

const (
	defaultMaxAttempts = 3
	hardMaxAttempts    = 10
)

// Deps are the pure collaborators. Zero clock/rand fall back to production
// implementations; tests inject fakes.
type Deps struct {
	Store       store.Store
	Aggregator  aggregate.Aggregator
	Clock       domain.Clock
	Rand        domain.Rand
	Metrics     obs.Metrics
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
	Jitter      float64
}

type Service struct {
	deps Deps
}

// New returns the results service.
func New(deps Deps) *Service {
	if deps.Aggregator == nil {
		deps.Aggregator = aggregate.New()
	}
	if deps.Clock == nil {
		deps.Clock = systemClock{}
	}
	if deps.Rand == nil {
		deps.Rand = systemRand{}
	}
	if deps.BaseBackoff <= 0 {
		deps.BaseBackoff = time.Second
	}
	if deps.MaxBackoff < deps.BaseBackoff {
		deps.MaxBackoff = deps.BaseBackoff
	}
	if deps.Jitter < 0 {
		deps.Jitter = 0
	}
	if deps.Jitter > 1 {
		deps.Jitter = 1
	}
	return &Service{deps: deps}
}

// Report is one attempt outcome reported by a dispatcher/node.
type Report struct {
	AttemptID domain.AttemptID
	State     domain.AttemptState // succeeded|failed|cancelled|lost
	Result    domain.TaskResult
	Error     *domain.TaskError
	Usage     domain.Usage
	SessionID string
	TurnID    string
}

// ReportAttempt commits an attempt outcome exactly once, then aggregates the
// task. Duplicate reports return ErrAlreadyFinished without touching retry
// counters, so a retry is never scheduled twice for the same attempt.
func (s *Service) ReportAttempt(ctx context.Context, taskID domain.TaskID, rep Report) (domain.Task, error) {
	if rep.AttemptID == "" {
		return domain.Task{}, fmt.Errorf("results.ReportAttempt: attempt id is required")
	}
	switch rep.State {
	case domain.AttemptSucceeded, domain.AttemptFailed, domain.AttemptCancelled, domain.AttemptLost:
	default:
		return domain.Task{}, fmt.Errorf("results.ReportAttempt: invalid state %q", rep.State)
	}

	task, err := s.deps.Store.GetTask(ctx, taskID)
	if err != nil {
		return domain.Task{}, err
	}
	a, err := s.deps.Store.GetAttempt(ctx, rep.AttemptID)
	if err != nil {
		return domain.Task{}, err
	}
	if a.TaskID != taskID {
		// An attempt id paired with the wrong task id is an unknown attempt
		// for this task: map it to ErrNotFound so the API returns 404
		// attempt_not_found instead of a retryable 500, and never leak which
		// task actually owns the attempt.
		return domain.Task{}, fmt.Errorf("results.ReportAttempt: attempt %s for task %s: %w", a.ID, taskID, domain.ErrNotFound)
	}

	now := s.deps.Clock.Now().UTC()
	if !domain.IsTerminalTaskState(task.State) && task.DeadlineExceeded(now) {
		// The task deadline is a hard wall clock: a report that lands after it
		// can no longer turn into success or trigger retries/on_exhausted=human.
		rep.State = domain.AttemptFailed
		rep.Error = &domain.TaskError{
			Code: "deadline_exceeded", Message: "task deadline passed", Retryable: false,
		}
		rep.Result = domain.TaskResult{}
	}
	result := rep.Result
	result.Usage = rep.Usage
	result.Artifacts = domain.SanitizeArtifacts(result.Artifacts)
	if result.FinishedAt.IsZero() {
		result.FinishedAt = now
	}
	if rep.State == domain.AttemptSucceeded && task.ResultFormat == "json" && !json.Valid(result.Output) {
		// §9.2: a json task whose final output is not valid JSON is a result
		// error, not a silent success with a half-parsed payload.
		rep.State = domain.AttemptFailed
		rep.Error = &domain.TaskError{
			Code: "result_invalid", Message: "result_format=json but output is not valid JSON", Retryable: false,
		}
		result.Output = nil
	}
	finished := domain.Attempt{
		ID:               a.ID,
		TaskID:           a.TaskID,
		State:            rep.State,
		Usage:            rep.Usage,
		RuntimeSessionID: rep.SessionID,
		RuntimeTurnID:    rep.TurnID,
	}
	if rep.State == domain.AttemptSucceeded {
		result.Status = domain.ResultSucceeded
	} else {
		attemptErr := rep.Error
		if attemptErr == nil {
			attemptErr = &domain.TaskError{Code: "attempt_failed", Message: "attempt failed", Retryable: false}
		}
		attemptErr.NodeID = a.NodeID
		attemptErr.Attempt = a.Number
		if result.Summary == "" {
			result.Summary = attemptErr.Message
		}
		result.Status = domain.ResultFailed
		if rep.State == domain.AttemptCancelled {
			result.Status = domain.ResultCancelled
		}
		finished.Error = attemptErr
	}
	finished.Result = &result

	// The attempt and its declared artifact references commit in one
	// transaction (§9.2/§11.2): a failure can never leave a terminal attempt
	// whose references were silently dropped, and a replayed report loses the
	// attempt CAS before it can add duplicate rows.
	if _, err := s.deps.Store.FinishAttemptWithArtifacts(ctx, finished, result, result.Artifacts); err != nil {
		if errors.Is(err, domain.ErrConflict) {
			cur, getErr := s.deps.Store.GetTask(ctx, taskID)
			if getErr != nil {
				return domain.Task{}, getErr
			}
			return cur, ErrAlreadyFinished
		}
		return domain.Task{}, err
	}

	updated, err := s.aggregateTaskWithRetry(ctx, taskID, rep.AttemptID, now)
	if err != nil {
		return domain.Task{}, err
	}
	if updated.ParentID != nil {
		if _, perr := s.evaluateParentWithRetry(ctx, *updated.ParentID); perr != nil && !errors.Is(perr, domain.ErrNotFound) {
			return updated, perr
		}
	}
	if s.deps.Metrics != nil {
		switch updated.State {
		case domain.TaskSucceeded:
			s.deps.Metrics.Inc("fleet_tasks_total", map[string]string{"state": "succeeded"})
		case domain.TaskFailed:
			s.deps.Metrics.Inc("fleet_tasks_total", map[string]string{"state": "failed"})
		case domain.TaskCancelled:
			s.deps.Metrics.Inc("fleet_tasks_total", map[string]string{"state": "cancelled"})
		}
	}
	return updated, nil
}

// conflictRetries bounds optimistic-concurrency re-reads. The attempt is
// already terminal at this point, so a task-level CAS loser must re-read and
// re-apply the transition instead of dropping the aggregation on the floor.
const conflictRetries = 5

func (s *Service) aggregateTaskWithRetry(ctx context.Context, taskID domain.TaskID, attemptID domain.AttemptID, now time.Time) (domain.Task, error) {
	var err error
	for i := 0; i < conflictRetries; i++ {
		var t domain.Task
		t, err = s.aggregateTask(ctx, taskID, attemptID, now)
		if err == nil {
			return t, nil
		}
		if !errors.Is(err, domain.ErrConflict) {
			return domain.Task{}, err
		}
	}
	return domain.Task{}, err
}

func (s *Service) evaluateParentWithRetry(ctx context.Context, parentID domain.TaskID) (domain.Task, error) {
	var err error
	for i := 0; i < conflictRetries; i++ {
		var t domain.Task
		t, err = s.EvaluateParent(ctx, parentID)
		if err == nil {
			return t, nil
		}
		if !errors.Is(err, domain.ErrConflict) {
			return domain.Task{}, err
		}
	}
	return domain.Task{}, err
}

// PromoteDueRetries moves retry_wait tasks whose backoff elapsed back to
// queued. The state CAS makes concurrent promotion safe: exactly one caller
// wins and the dispatcher can never see the same task queued twice.
func (s *Service) PromoteDueRetries(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	now := s.deps.Clock.Now().UTC()
	tasks, _, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{
		State: domain.TaskRetryWait,
		Limit: limit,
	})
	if err != nil {
		return 0, err
	}

	promoted := 0
	for _, t := range tasks {
		// An expired deadline must not wait out retry backoff: promote the
		// task so the scheduler's expired-queued sweep can fail it promptly.
		if !t.DeadlineExceeded(now) && t.NextAttemptAt != nil && t.NextAttemptAt.After(now) {
			continue
		}
		payload := mustJSON(map[string]any{
			"task_id": string(t.ID), "previous_state": string(domain.TaskRetryWait),
		})
		_, err := s.deps.Store.UpdateTaskWithEvent(ctx, t.ID, t.Version, func(task *domain.Task) error {
			if task.State != domain.TaskRetryWait {
				return fmt.Errorf("results.PromoteDueRetries %s: state %s: %w", task.ID, task.State, domain.ErrConflict)
			}
			task.State = domain.TaskQueued
			task.StateReason = "retry backoff elapsed"
			task.NextAttemptAt = nil
			task.AssignedNode = nil
			task.LeaseOwner = ""
			task.LeaseUntil = nil
			return nil
		}, domain.TaskEvent{
			Type: domain.EventTaskQueued, Payload: payload, CreatedAt: now,
		})
		if errors.Is(err, domain.ErrConflict) {
			continue
		}
		if err != nil {
			return promoted, err
		}
		promoted++
	}
	return promoted, nil
}

// EvaluateParent finalizes an aggregating parent once all of its children are
// terminal. It walks upward so a completed subtree can resolve in one call.
func (s *Service) EvaluateParent(ctx context.Context, parentID domain.TaskID) (domain.Task, error) {
	return s.evaluateParent(ctx, parentID, 0)
}

func (s *Service) evaluateParent(ctx context.Context, parentID domain.TaskID, depth int) (domain.Task, error) {
	if depth > 64 {
		return domain.Task{}, fmt.Errorf("results.EvaluateParent: task tree too deep at %s", parentID)
	}
	parent, err := s.deps.Store.GetTask(ctx, parentID)
	if err != nil {
		return domain.Task{}, err
	}
	if parent.State != domain.TaskAggregating {
		return parent, nil
	}

	children, err := s.children(ctx, parent.ID)
	if err != nil {
		return domain.Task{}, err
	}
	target, taskErr := aggregate.EvaluateChildren(parent.Aggregation, children, quorum(parent))
	if target == "" {
		return parent, nil
	}

	now := s.deps.Clock.Now().UTC()
	if target == domain.TaskSucceeded && parent.DeadlineExceeded(now) {
		target = domain.TaskFailed
		taskErr = &domain.TaskError{Code: "deadline_exceeded", Message: "task deadline passed", Retryable: false}
	}
	attempts, err := s.deps.Store.ListAttempts(ctx, parent.ID)
	if err != nil {
		return domain.Task{}, err
	}
	res, err := s.deps.Aggregator.Aggregate(ctx, parent, attempts, children)
	if err != nil {
		return domain.Task{}, err
	}
	res.FinishedAt = now
	switch target {
	case domain.TaskSucceeded:
		res.Status = domain.ResultSucceeded
		updated, err := s.finalizeSuccess(ctx, parent, attempts, res, now)
		if err != nil {
			return domain.Task{}, err
		}
		return s.walkUp(ctx, updated, depth)
	case domain.TaskAwaitingHuman:
		res.Status = domain.ResultFailed
		updated, err := s.finalizeAwaiting(ctx, parent, attempts, res, taskErr, now, parent.InfraFailures)
		if err != nil {
			return domain.Task{}, err
		}
		return s.walkUp(ctx, updated, depth)
	default:
		res.Status = domain.ResultFailed
		updated, err := s.finalizeFailed(ctx, parent, attempts, res, taskErr, now, parent.InfraFailures)
		if err != nil {
			return domain.Task{}, err
		}
		return s.walkUp(ctx, updated, depth)
	}
}

func (s *Service) walkUp(ctx context.Context, t domain.Task, depth int) (domain.Task, error) {
	if t.ParentID == nil {
		return t, nil
	}
	return s.evaluateParent(ctx, *t.ParentID, depth+1)
}

// aggregateTask chooses the task-level outcome after an attempt finishes.
func (s *Service) aggregateTask(ctx context.Context, taskID domain.TaskID, attemptID domain.AttemptID, now time.Time) (domain.Task, error) {
	t, err := s.deps.Store.GetTask(ctx, taskID)
	if err != nil {
		return domain.Task{}, err
	}
	if t.State == domain.TaskCancelled || t.State == domain.TaskSucceeded || t.State == domain.TaskFailed {
		return t, nil
	}
	attempts, err := s.deps.Store.ListAttempts(ctx, t.ID)
	if err != nil {
		return domain.Task{}, err
	}
	children, err := s.children(ctx, t.ID)
	if err != nil {
		return domain.Task{}, err
	}
	finished := findAttempt(attempts, attemptID)
	if finished == nil {
		return t, nil
	}

	res, err := s.deps.Aggregator.Aggregate(ctx, t, attempts, children)
	if err != nil {
		return domain.Task{}, err
	}
	res.FinishedAt = now

	// A task deadline is an absolute wall-clock boundary. Even if a result
	// report races the scheduler loop, it must not turn an expired task into a
	// retry/awaiting_human task or a late success (§5.2/§14.3).
	if t.State != domain.TaskAwaitingHuman && t.DeadlineExceeded(now) {
		deadlineErr := &domain.TaskError{
			Code: "deadline_exceeded", Message: "task deadline passed", Retryable: false,
			NodeID: finished.NodeID, Attempt: finished.Number,
		}
		res.Status = domain.ResultFailed
		return s.finalizeFailed(ctx, t, attempts, res, deadlineErr, now, t.InfraFailures)
	}

	if finished.State == domain.AttemptSucceeded {
		if t.Aggregation == "all_success" || t.Aggregation == "any_success" || t.Aggregation == "quorum" {
			childState, childErr := aggregate.EvaluateChildren(t.Aggregation, children, quorum(t))
			if childState == "" {
				return s.startAggregating(ctx, t, now)
			}
			if childState != domain.TaskSucceeded {
				res.Status = domain.ResultFailed
				return s.finalizeFailed(ctx, t, attempts, res, childErr, now, t.InfraFailures)
			}
		}
		res.Status = domain.ResultSucceeded
		return s.finalizeSuccess(ctx, t, attempts, res, now)
	}

	attemptErr := finished.Error
	if attemptErr == nil {
		attemptErr = &domain.TaskError{Code: "attempt_failed", Message: "attempt failed", Retryable: false}
	}
	infraFailures := t.InfraFailures
	infraFailure := attemptErr.Retryable && domain.IsInfraFailureCode(attemptErr.Code)
	if infraFailure {
		infraFailures++
	}
	maxInfra := maxInfraFailures(t)
	if infraFailure && infraFailures >= maxInfra {
		exhausted := &domain.TaskError{
			Code: "infra_exhausted",
			Message: fmt.Sprintf("infrastructure failure budget exhausted (%d/%d): %s",
				infraFailures, maxInfra, attemptErr.Message),
			Retryable: false,
			NodeID:    attemptErr.NodeID,
			Attempt:   attemptErr.Attempt,
		}
		res.Status = domain.ResultFailed
		if t.Metadata["on_exhausted"] == "human" {
			return s.finalizeAwaiting(ctx, t, attempts, res, exhausted, now, infraFailures)
		}
		return s.finalizeFailed(ctx, t, attempts, res, exhausted, now, infraFailures)
	}
	if s.shouldRetry(t, attemptErr, now) {
		return s.scheduleRetry(ctx, t, attempts, attemptErr, now, infraFailures)
	}
	if attemptErr.Retryable {
		attemptErr.Code = "attempts_exhausted"
		attemptErr.Message = "retry budget exhausted: " + attemptErr.Message
		attemptErr.Retryable = false
	}
	if t.Metadata["on_exhausted"] == "human" {
		res.Status = domain.ResultFailed
		return s.finalizeAwaiting(ctx, t, attempts, res, attemptErr, now, infraFailures)
	}
	res.Status = domain.ResultFailed
	return s.finalizeFailed(ctx, t, attempts, res, attemptErr, now, infraFailures)
}

func (s *Service) startAggregating(ctx context.Context, t domain.Task, now time.Time) (domain.Task, error) {
	if t.State == domain.TaskAggregating {
		return t, nil
	}
	upd, err := s.ensureRunning(ctx, t, now)
	if err != nil {
		return domain.Task{}, err
	}
	return s.step(ctx, upd, domain.TaskAggregating, domain.EventTaskProgress, mustJSON(map[string]any{
		"task_id": string(t.ID), "state": string(domain.TaskAggregating),
	}), now, nil)
}

// ensureRunning walks the legal scheduled -> dispatching -> running path. A
// report can legitimately arrive before the dispatcher's state write lands.
func (s *Service) ensureRunning(ctx context.Context, t domain.Task, now time.Time) (domain.Task, error) {
	upd := t
	var err error
	if upd.State == domain.TaskScheduled {
		upd, err = s.step(ctx, upd, domain.TaskDispatching, domain.EventTaskDispatched, mustJSON(map[string]any{
			"task_id": string(t.ID), "state": string(domain.TaskDispatching),
		}), now, nil)
		if err != nil {
			return domain.Task{}, err
		}
	}
	if upd.State == domain.TaskDispatching {
		upd, err = s.step(ctx, upd, domain.TaskRunning, domain.EventTaskRunning, mustJSON(map[string]any{
			"task_id": string(t.ID), "state": string(domain.TaskRunning),
		}), now, func(task *domain.Task) {
			if task.StartedAt == nil {
				task.StartedAt = &now
			}
		})
		if err != nil {
			return domain.Task{}, err
		}
	}
	return upd, nil
}

func (s *Service) finalizeSuccess(ctx context.Context, t domain.Task, attempts []domain.Attempt, res domain.TaskResult, now time.Time) (domain.Task, error) {
	upd, err := s.ensureRunning(ctx, t, now)
	if err != nil {
		return domain.Task{}, err
	}
	if upd.State == domain.TaskRunning {
		upd, err = s.step(ctx, upd, domain.TaskAggregating, domain.EventTaskProgress, mustJSON(map[string]any{
			"task_id": string(t.ID), "state": string(domain.TaskAggregating),
		}), now, nil)
		if err != nil {
			return domain.Task{}, err
		}
	}
	total, winning := usageTotals(attempts)
	return s.step(ctx, upd, domain.TaskSucceeded, domain.EventTaskSucceeded, mustJSON(map[string]any{
		"task_id": string(t.ID), "attempt": res.Attempt, "status": string(res.Status),
	}), now, func(task *domain.Task) {
		task.Result = &res
		task.UsageTotal = total
		task.UsageWinning = winning
		task.LastError = nil
		task.FinishedAt = &now
		task.StateReason = ""
		task.NextAttemptAt = nil
	})
}

func (s *Service) finalizeFailed(ctx context.Context, t domain.Task, attempts []domain.Attempt, res domain.TaskResult, taskErr *domain.TaskError, now time.Time, infraFailures int) (domain.Task, error) {
	if t.State == domain.TaskScheduled {
		upd, err := s.step(ctx, t, domain.TaskDispatching, domain.EventTaskDispatched, mustJSON(map[string]any{
			"task_id": string(t.ID), "state": string(domain.TaskDispatching),
		}), now, nil)
		if err != nil {
			return domain.Task{}, err
		}
		t = upd
	}
	total, winning := usageTotals(attempts)
	return s.step(ctx, t, domain.TaskFailed, domain.EventTaskFailed, mustJSON(map[string]any{
		"task_id": string(t.ID), "code": errorCode(taskErr), "attempt": res.Attempt,
	}), now, func(task *domain.Task) {
		task.Result = &res
		task.UsageTotal = total
		task.UsageWinning = winning
		task.LastError = taskErr
		task.FinishedAt = &now
		task.StateReason = errorCode(taskErr)
		task.NextAttemptAt = nil
		task.InfraFailures = infraFailures
	})
}

func (s *Service) finalizeAwaiting(ctx context.Context, t domain.Task, attempts []domain.Attempt, res domain.TaskResult, taskErr *domain.TaskError, now time.Time, infraFailures int) (domain.Task, error) {
	upd, err := s.ensureRunning(ctx, t, now)
	if err != nil {
		return domain.Task{}, err
	}
	if upd.State == domain.TaskRunning {
		upd, err = s.step(ctx, upd, domain.TaskAggregating, domain.EventTaskProgress, mustJSON(map[string]any{
			"task_id": string(t.ID), "state": string(domain.TaskAggregating),
		}), now, nil)
		if err != nil {
			return domain.Task{}, err
		}
	}
	total, winning := usageTotals(attempts)
	return s.step(ctx, upd, domain.TaskAwaitingHuman, domain.EventTaskAwaitingHuman, mustJSON(map[string]any{
		"task_id": string(t.ID), "code": errorCode(taskErr),
	}), now, func(task *domain.Task) {
		task.Result = &res
		task.UsageTotal = total
		task.UsageWinning = winning
		task.LastError = taskErr
		task.StateReason = "awaiting human"
		task.NextAttemptAt = nil
		task.InfraFailures = infraFailures
	})
}

func (s *Service) scheduleRetry(ctx context.Context, t domain.Task, attempts []domain.Attempt, taskErr *domain.TaskError, now time.Time, infraFailures int) (domain.Task, error) {
	total, winning := usageTotals(attempts)
	attemptsUsed := t.Attempts
	if attemptsUsed < 1 {
		attemptsUsed = len(attempts)
	}
	delay := Backoff(attemptsUsed, s.deps.BaseBackoff, s.deps.MaxBackoff, s.deps.Jitter, s.deps.Rand)
	next := now.Add(delay)
	payload := mustJSON(map[string]any{
		"task_id": string(t.ID), "attempt": attemptsUsed, "error_code": errorCode(taskErr),
		"next_attempt_at": next.Format(time.RFC3339Nano), "delay_ms": delay.Milliseconds(),
		"infra_failures": infraFailures, "max_infra_failures": maxInfraFailures(t),
	})
	return s.step(ctx, t, domain.TaskRetryWait, domain.EventTaskRetry, payload, now, func(task *domain.Task) {
		task.UsageTotal = total
		task.UsageWinning = winning
		task.LastError = taskErr
		task.StateReason = "retry scheduled after " + errorCode(taskErr)
		task.NextAttemptAt = &next
		task.LeaseOwner = ""
		task.LeaseUntil = nil
		task.InfraFailures = infraFailures
		if retryInvalidatesSession(taskErr.Code) {
			// The old runtime session cannot be resumed (session_not_found /
			// node loss). Clearing it forces the next attempt to create a new
			// session and disables any stale affinity (§7.5/§9.4).
			task.RuntimeSessionID = ""
			task.RuntimeTurnID = ""
		}
	})
}

func (s *Service) step(ctx context.Context, t domain.Task, target domain.TaskState, eventType string, payload []byte, now time.Time, apply func(*domain.Task)) (domain.Task, error) {
	if t.State == target {
		return t, nil
	}
	updated, err := s.deps.Store.UpdateTaskWithEvent(ctx, t.ID, t.Version, func(task *domain.Task) error {
		task.State = target
		if apply != nil {
			apply(task)
		}
		return nil
	}, domain.TaskEvent{Type: eventType, Payload: payload, CreatedAt: now})
	if err != nil {
		return domain.Task{}, err
	}
	return updated, nil
}

// maxInfraFailures returns the task's independent infrastructure failure
// budget (§9.4), falling back to the documented default 5.
func maxInfraFailures(t domain.Task) int {
	if t.MaxInfraFailures > 0 {
		return t.MaxInfraFailures
	}
	return domain.DefaultMaxInfraFailures
}

// retryInvalidatesSession reports whether the failed session/node cannot be
// reused for the next attempt. session_terminal/crash-before-session are also
// treated as invalid so a retry never carries a dead session reference.
func retryInvalidatesSession(code string) bool {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "session_not_found", "session_terminal", "node_unreachable", "node_not_found",
		"create_session_failed", "runtime_client_error", "attempt_incomplete":
		return true
	default:
		return false
	}
}

func (s *Service) shouldRetry(t domain.Task, taskErr *domain.TaskError, now time.Time) bool {
	if taskErr == nil || !taskErr.Retryable {
		return false
	}
	if t.State == domain.TaskCancelled {
		return false
	}
	if t.DeadlineExceeded(now) {
		return false
	}
	code := strings.ToLower(taskErr.Code)
	if (code == "task_timeout" || code == "timeout") && t.Metadata["retry_on_timeout"] != "true" {
		return false
	}
	max := t.MaxAttempts
	if max <= 0 {
		max = defaultMaxAttempts
	}
	if max > hardMaxAttempts {
		max = hardMaxAttempts
	}
	used := t.Attempts
	if used < 1 {
		used = 1
	}
	return used < max
}

func (s *Service) children(ctx context.Context, parent domain.TaskID) ([]domain.Task, error) {
	out := make([]domain.Task, 0)
	after := ""
	for {
		page, next, err := s.deps.Store.ListTasks(ctx, domain.TaskFilter{
			ParentID: &parent, Limit: 200, After: after,
		})
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		if next == "" {
			return out, nil
		}
		after = next
	}
}

func findAttempt(attempts []domain.Attempt, id domain.AttemptID) *domain.Attempt {
	for i := range attempts {
		if attempts[i].ID == id {
			return &attempts[i]
		}
	}
	return nil
}

// usageTotals implements the §9.3 usage split: UsageTotal sums every attempt's
// usage (billing view), while UsageWinning mirrors aggregate.Aggregate's
// winning attempt (last succeeded attempt, or the last attempt when none
// succeeded). Keeping the selection identical to Aggregate ensures
// task.usage_winning always equals task.result.usage on terminal tasks.
func usageTotals(attempts []domain.Attempt) (total, winning domain.Usage) {
	var last, lastSucceeded *domain.Attempt
	for i := range attempts {
		a := &attempts[i]
		total.PromptTokens += a.Usage.PromptTokens
		total.CompletionTokens += a.Usage.CompletionTokens
		total.TotalTokens += a.Usage.TotalTokens
		total.CostUSD += a.Usage.CostUSD
		if last == nil || a.Number >= last.Number {
			last = a
		}
		if a.State == domain.AttemptSucceeded && (lastSucceeded == nil || a.Number >= lastSucceeded.Number) {
			lastSucceeded = a
		}
	}
	chosen := last
	if lastSucceeded != nil {
		chosen = lastSucceeded
	}
	if chosen != nil {
		winning = chosen.Usage
	}
	return total, winning
}

func quorum(t domain.Task) int {
	if v, err := strconv.Atoi(strings.TrimSpace(t.Metadata["quorum"])); err == nil && v > 0 {
		return v
	}
	return 0
}

func errorCode(e *domain.TaskError) string {
	if e == nil || e.Code == "" {
		return "attempt_failed"
	}
	return e.Code
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte("{}")
	}
	return b
}

// Backoff implements §9.4 full-jitter exponential backoff. With jitter=1 the
// delay is uniform in [0, backoff(n)]; jitter=0 makes tests deterministic.
func Backoff(attempt int, base, max time.Duration, jitter float64, r domain.Rand) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	backoff := base
	for i := 1; i < attempt; i++ {
		if backoff >= max/2 {
			backoff = max
			break
		}
		backoff *= 2
	}
	if max > 0 && backoff > max {
		backoff = max
	}
	if jitter <= 0 {
		return backoff
	}
	if jitter > 1 {
		jitter = 1
	}
	factor := 1 - jitter + jitter*r.Float64()
	return time.Duration(float64(backoff) * factor)
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

type systemRand struct{}

func (systemRand) Float64() float64 { return rand.Float64() }
