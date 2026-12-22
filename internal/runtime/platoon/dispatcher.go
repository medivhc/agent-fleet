package platoon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/store"
)

const (
	defaultPlatoonTurnTimeout = 30 * time.Minute
	platoonCancelTimeout      = 15 * time.Second
)

// DispatcherOptions wires the store/results collaborators needed to make the
// store-free Adapter usable as scheduler.Dispatcher.
type DispatcherOptions struct {
	Store   store.Store
	Results *results.Service
	Clock   domain.Clock
	Logger  *slog.Logger
}

// Dispatcher persists platoon snapshots onto fleet attempts/tasks and reports
// terminal outcomes through results.Service. It implements the scheduler
// Dispatcher contract (Dispatch/Reconcile/Cancel) while platoon remains the
// owner of execution and the acceptance chain.
type Dispatcher struct {
	adapter *Adapter
	store   store.Store
	results *results.Service
	clock   domain.Clock
	logger  *slog.Logger
}

// NewDispatcher returns a scheduler-compatible platoon dispatcher. A nil
// adapter is tolerated at construction; methods report a configuration error.
func NewDispatcher(adapter *Adapter, opts DispatcherOptions) *Dispatcher {
	clk := opts.Clock
	if clk == nil {
		clk = clock.System{}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Dispatcher{
		adapter: adapter,
		store:   opts.Store,
		results: opts.Results,
		clock:   clk,
		logger:  logger,
	}
}

func (d *Dispatcher) configured() error {
	if d.adapter == nil || d.store == nil || d.results == nil {
		return fmt.Errorf("platoon.Dispatcher: dispatcher is not configured")
	}
	return nil
}

// Dispatch submits a new platoon task (or resumes an existing reference),
// persists non-terminal snapshots, and polls with the adapter's backoff until
// a terminal snapshot is reported or the attempt is cancelled/timed out.
func (d *Dispatcher) Dispatch(ctx context.Context, t domain.Task, _ domain.Node, a domain.Attempt) (domain.Attempt, error) {
	if err := d.configured(); err != nil {
		return a, err
	}
	if t.DeadlineExceeded(d.clock.Now().UTC()) {
		return d.failDeadline(ctx, a)
	}
	if strings.TrimSpace(a.RuntimeSessionID) == "" {
		out, err := d.adapter.Submit(ctx, t)
		if err != nil {
			if ctx.Err() != nil {
				return a, ctx.Err()
			}
			code, retryable := classifyPlatoonError(err)
			return d.reportFailure(ctx, a, code, err.Error(), retryable)
		}
		if out.Mapping.Terminal {
			return d.settle(ctx, a, out)
		}
		if err := d.applyAndPersist(ctx, &t, &a, out); err != nil {
			return a, err
		}
	}

	delay := d.adapter.poll.InitialDelay
	for {
		if stop, out, err := d.housekeeping(ctx, t, a); stop {
			return out, err
		}
		if err := sleepContext(ctx, d.adapter.jitterDelay(delay)); err != nil {
			return a, err
		}
		if stop, out, err := d.housekeeping(ctx, t, a); stop {
			return out, err
		}
		out, err := d.adapter.Poll(ctx, a.RuntimeSessionID)
		if err != nil {
			if ctx.Err() != nil {
				return a, ctx.Err()
			}
			if IsRetryable(err) {
				if d.logger != nil {
					d.logger.Debug("platoon poll transient failure",
						"task_id", t.ID, "attempt_id", a.ID, "platoon_task_id", a.RuntimeSessionID, "err", err)
				}
				delay = d.adapter.nextDelay(delay)
				continue
			}
			code, retryable := classifyPlatoonError(err)
			return d.reportFailure(ctx, a, code, err.Error(), retryable)
		}
		if out.Mapping.Terminal {
			return d.settle(ctx, a, out)
		}
		if err := d.applyAndPersist(ctx, &t, &a, out); err != nil {
			return a, err
		}
		delay = d.adapter.nextDelay(delay)
	}
}

// Reconcile performs one non-blocking platoon poll for an attempt that has no
// live Dispatch goroutine (coordinator restart or interrupted worker).
func (d *Dispatcher) Reconcile(ctx context.Context, t domain.Task, a domain.Attempt) (domain.Attempt, error) {
	if err := d.configured(); err != nil {
		return a, err
	}
	if domain.IsTerminalAttemptState(a.State) {
		return a, nil
	}
	if t.DeadlineExceeded(d.clock.Now().UTC()) {
		return d.failDeadline(ctx, a)
	}
	if strings.TrimSpace(a.RuntimeSessionID) == "" {
		return d.reportFailure(ctx, a, "attempt_incomplete",
			"coordinator restarted before a platoon task was submitted", true)
	}
	if stop, out, err := d.housekeeping(ctx, t, a); stop {
		return out, err
	}
	out, err := d.adapter.Poll(ctx, a.RuntimeSessionID)
	if err != nil {
		if ctx.Err() != nil {
			return a, ctx.Err()
		}
		if IsRetryable(err) {
			return a, err
		}
		code, retryable := classifyPlatoonError(err)
		return d.reportFailure(ctx, a, code, err.Error(), retryable)
	}
	if out.Mapping.Terminal {
		return d.settle(ctx, a, out)
	}
	if err := d.applyAndPersist(ctx, &t, &a, out); err != nil {
		return a, err
	}
	return a, nil
}

// Cancel maps fleet cancellation onto platoon. When platoon lacks a cancel
// endpoint the cancel_unsupported marker is recorded as a task progress event
// and ErrCancelUnsupported is returned for the caller's log/diagnostics.
func (d *Dispatcher) Cancel(ctx context.Context, a domain.Attempt) error {
	if d.adapter == nil || strings.TrimSpace(a.RuntimeSessionID) == "" {
		return nil
	}
	co, err := d.adapter.CancelTask(ctx, a.RuntimeSessionID)
	if err != nil {
		return err
	}
	if co.Unsupported {
		d.appendProgress(ctx, a, map[string]any{
			"kind": "cancel_unsupported", "marker": CodeCancelUnsupported,
			"platoon_task_id": a.RuntimeSessionID, "detail": co.Detail,
		})
		return fmt.Errorf("platoon.Cancel %s: %w", a.RuntimeSessionID, ErrCancelUnsupported)
	}
	return nil
}

func (d *Dispatcher) applyAndPersist(ctx context.Context, t *domain.Task, a *domain.Attempt, out Outcome) error {
	priorState := a.State
	priorSession := a.RuntimeSessionID
	priorStartedNil := a.StartedAt == nil
	d.adapter.applyOutcome(a, out)
	if out.TaskID != "" {
		a.RuntimeSessionID = out.TaskID
	}
	changed := a.State != priorState || a.RuntimeSessionID != priorSession ||
		(priorStartedNil && a.StartedAt != nil)
	if changed && !domain.IsTerminalAttemptState(a.State) {
		if err := d.store.UpdateAttempt(ctx, *a, priorState); err != nil {
			return fmt.Errorf("platoon.Dispatcher %s: persist attempt: %w", a.ID, err)
		}
	}
	target := out.Mapping.TaskState
	if target == domain.TaskQueued {
		target = domain.TaskDispatching
	}
	if target == domain.TaskDispatching || target == domain.TaskRunning {
		if err := d.advanceTask(ctx, *a, target); err != nil {
			return err
		}
	}
	return nil
}

// advanceTask mirrors the HTTP dispatcher's scheduled -> dispatching -> running
// transitions with events and optimistic CAS retries.
func (d *Dispatcher) advanceTask(ctx context.Context, a domain.Attempt, target domain.TaskState) error {
	const conflictRetries = 6
	for i := 0; i < conflictRetries; i++ {
		cur, err := d.store.GetTask(ctx, a.TaskID)
		if err != nil {
			return err
		}
		if domain.IsTerminalTaskState(cur.State) || cur.State == domain.TaskRetryWait {
			return nil
		}
		if target == domain.TaskDispatching {
			if cur.State != domain.TaskScheduled {
				return nil
			}
			payload, _ := json.Marshal(map[string]any{
				"task_id": string(cur.ID), "attempt": a.Number, "node_id": string(a.NodeID),
				"platoon_task_id": a.RuntimeSessionID,
			})
			_, err := d.store.UpdateTaskWithEvent(ctx, cur.ID, cur.Version, func(task *domain.Task) error {
				if task.State != domain.TaskScheduled {
					return domain.ErrConflict
				}
				task.State = domain.TaskDispatching
				task.RuntimeSessionID = a.RuntimeSessionID
				task.RuntimeTurnID = ""
				return nil
			}, domain.TaskEvent{
				Type: domain.EventTaskDispatched, Payload: payload,
				AttemptID: &a.ID, CreatedAt: d.clock.Now().UTC(),
			})
			if errors.Is(err, domain.ErrConflict) {
				continue
			}
			return err
		}
		// target == TaskRunning
		switch cur.State {
		case domain.TaskScheduled:
			payload, _ := json.Marshal(map[string]any{
				"task_id": string(cur.ID), "attempt": a.Number, "node_id": string(a.NodeID),
				"platoon_task_id": a.RuntimeSessionID,
			})
			_, err := d.store.UpdateTaskWithEvent(ctx, cur.ID, cur.Version, func(task *domain.Task) error {
				if task.State != domain.TaskScheduled {
					return domain.ErrConflict
				}
				task.State = domain.TaskDispatching
				task.RuntimeSessionID = a.RuntimeSessionID
				task.RuntimeTurnID = ""
				return nil
			}, domain.TaskEvent{
				Type: domain.EventTaskDispatched, Payload: payload,
				AttemptID: &a.ID, CreatedAt: d.clock.Now().UTC(),
			})
			if errors.Is(err, domain.ErrConflict) {
				continue
			}
			if err != nil {
				return err
			}
		case domain.TaskDispatching:
			now := d.clock.Now().UTC()
			payload, _ := json.Marshal(map[string]any{
				"task_id": string(cur.ID), "attempt": a.Number, "node_id": string(a.NodeID),
				"platoon_task_id": a.RuntimeSessionID,
			})
			_, err := d.store.UpdateTaskWithEvent(ctx, cur.ID, cur.Version, func(task *domain.Task) error {
				if task.State != domain.TaskDispatching {
					return domain.ErrConflict
				}
				task.State = domain.TaskRunning
				task.RuntimeSessionID = a.RuntimeSessionID
				task.RuntimeTurnID = ""
				if task.StartedAt == nil {
					task.StartedAt = &now
				}
				return nil
			}, domain.TaskEvent{
				Type: domain.EventTaskRunning, Payload: payload,
				AttemptID: &a.ID, CreatedAt: now,
			})
			if errors.Is(err, domain.ErrConflict) {
				continue
			}
			return err
		case domain.TaskRunning:
			return nil
		default:
			return nil
		}
	}
	return fmt.Errorf("platoon.Dispatcher %s: advance task: %w", a.TaskID, domain.ErrConflict)
}

// housekeeping checks for external cancellation and attempt timeout between
// polls. It never treats a normal in-progress task as an error.
func (d *Dispatcher) housekeeping(ctx context.Context, t domain.Task, a domain.Attempt) (bool, domain.Attempt, error) {
	if err := ctx.Err(); err != nil {
		return true, a, err
	}
	if cur, err := d.store.GetTask(ctx, a.TaskID); err == nil {
		switch cur.State {
		case domain.TaskCancelled, domain.TaskFailed, domain.TaskSucceeded, domain.TaskAwaitingHuman:
			d.cancelRemote(a)
			return true, a, nil
		}
	}
	now := d.clock.Now().UTC()
	if t.DeadlineExceeded(now) {
		out, err := d.failDeadline(ctx, a)
		return true, out, err
	}
	if d.timedOut(t, a, now) {
		d.cancelRemote(a)
		out, err := d.reportFailure(ctx, a, "task_timeout", "attempt exceeded task timeout", retryOnTimeout(t))
		return true, out, err
	}
	return false, a, nil
}

// failDeadline cancels any live platoon task and reports a non-retryable
// task-level deadline failure through results.Service.
func (d *Dispatcher) failDeadline(ctx context.Context, a domain.Attempt) (domain.Attempt, error) {
	d.cancelRemote(a)
	return d.reportFailure(ctx, a, "deadline_exceeded", "task deadline passed", false)
}

func (d *Dispatcher) timedOut(t domain.Task, a domain.Attempt, now time.Time) bool {
	limit := t.Timeout
	if limit <= 0 {
		limit = defaultPlatoonTurnTimeout
	}
	start := a.StartedAt
	if start == nil {
		start = a.DispatchAt
	}
	if start == nil {
		start = &a.CreatedAt
	}
	if start == nil || start.IsZero() {
		return false
	}
	return !now.Before(start.Add(limit))
}

func (d *Dispatcher) cancelRemote(a domain.Attempt) {
	if a.RuntimeSessionID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), platoonCancelTimeout)
	defer cancel()
	if _, err := d.adapter.CancelTask(ctx, a.RuntimeSessionID); err != nil && d.logger != nil {
		d.logger.Debug("platoon cancel failed",
			"task_id", a.TaskID, "attempt_id", a.ID,
			"platoon_task_id", a.RuntimeSessionID, "err", err)
	}
}

func (d *Dispatcher) settle(ctx context.Context, a domain.Attempt, out Outcome) (domain.Attempt, error) {
	state := out.Mapping.AttemptState
	if state == "" {
		state = domain.AttemptFailed
	}
	var (
		result domain.TaskResult
		usage  domain.Usage
		terr   *domain.TaskError
	)
	if out.Result != nil {
		result = *out.Result
		usage = result.Usage
	}
	if out.Error != nil {
		terr = out.Error
	}
	if state == domain.AttemptSucceeded {
		terr = nil
	} else if terr == nil {
		terr = &domain.TaskError{
			Code: CodePlatoonFailed, Message: "platoon task did not succeed", Retryable: false,
		}
	}
	if out.TaskID != "" {
		a.RuntimeSessionID = out.TaskID
	}
	_, err := d.results.ReportAttempt(ctx, a.TaskID, results.Report{
		AttemptID: a.ID,
		State:     state,
		Result:    result,
		Error:     terr,
		Usage:     usage,
		SessionID: a.RuntimeSessionID,
		TurnID:    a.RuntimeTurnID,
	})
	if errors.Is(err, results.ErrAlreadyFinished) {
		err = nil
	}
	if err == nil {
		d.adapter.applyOutcome(&a, out)
	}
	return a, err
}

func (d *Dispatcher) reportFailure(ctx context.Context, a domain.Attempt, code, message string, retryable bool) (domain.Attempt, error) {
	if code == "" {
		code = CodePlatoonFailed
	}
	if message == "" {
		message = code
	}
	terr := &domain.TaskError{Code: code, Message: message, Retryable: retryable}
	_, err := d.results.ReportAttempt(ctx, a.TaskID, results.Report{
		AttemptID: a.ID,
		State:     domain.AttemptFailed,
		Error:     terr,
		SessionID: a.RuntimeSessionID,
	})
	if errors.Is(err, results.ErrAlreadyFinished) {
		err = nil
	}
	return a, err
}

func (d *Dispatcher) appendProgress(ctx context.Context, a domain.Attempt, payload map[string]any) {
	if d.store == nil {
		return
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	attemptID := a.ID
	if _, err := d.store.AppendTaskEvent(ctx, domain.TaskEvent{
		TaskID: a.TaskID, AttemptID: &attemptID, Type: domain.EventTaskProgress,
		Payload: raw, CreatedAt: d.clock.Now().UTC(),
	}); err != nil && d.logger != nil && ctx.Err() == nil {
		d.logger.Debug("append platoon progress event failed",
			"task_id", a.TaskID, "attempt_id", a.ID, "err", err)
	}
}

func classifyPlatoonError(err error) (code string, retryable bool) {
	retryable = IsRetryable(err)
	var he *HTTPError
	if errors.As(err, &he) {
		code = strings.TrimSpace(he.Code)
		if code == "" {
			code = fmt.Sprintf("platoon_http_%d", he.Status)
		}
		return code, retryable
	}
	if retryable {
		return "platoon_unreachable", true
	}
	return "platoon_error", false
}

func retryOnTimeout(t domain.Task) bool {
	return strings.EqualFold(t.Metadata["retry_on_timeout"], "true") || t.Metadata["retry_on_timeout"] == "1"
}
