// Package platoon bridges agent-fleet and platoon (§12.8). The HTTP client
// lives in client.go; this file maps platoon task snapshots onto fleet
// attempt/task states and provides the polling/cancel behavior fleet needs
// because platoon has no callback channel.
package platoon

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// Stable fleet-side markers for platoon outcomes (§12.8).
const (
	// CodeCancelUnsupported is recorded when platoon has no cancel endpoint;
	// callers keep polling for a terminal state instead of failing immediately.
	CodeCancelUnsupported = "cancel_unsupported"
	// CodePlatoonFailed is the fallback error code for a failed snapshot that
	// carried no error object.
	CodePlatoonFailed = "platoon_failed"
	// CodePlatoonCancelled is the error code attached to a cancelled snapshot.
	CodePlatoonCancelled = "platoon_cancelled"
)

const (
	defaultPollInitial    = 250 * time.Millisecond
	defaultPollMax        = 5 * time.Second
	defaultPollMultiplier = 2.0
	defaultPollJitter     = 0.2
)

// PollOptions controls GET /tasks/{id} polling. Platoon has no callback, so
// fleet polls with exponential backoff (§12.8, §9.4-style full jitter).
// Sleep/Rand are injectable for deterministic tests; zero values fall back to
// a context-aware timer and math/rand/v2.
type PollOptions struct {
	InitialDelay time.Duration
	MaxDelay     time.Duration
	Multiplier   float64
	Jitter       float64 // 0..1; 0 disables jitter
	MaxPolls     int     // 0 means poll until terminal or context done
	Rand         domain.Rand
	Sleep        func(ctx context.Context, d time.Duration) error
}

// AdapterOptions configures an Adapter. DefaultTo is the platoon "to" target
// used when a task does not carry metadata.platoon_to / metadata.to.
type AdapterOptions struct {
	DefaultTo string
	Clock     domain.Clock
	Poll      PollOptions
}

// Adapter maps fleet tasks/attempts to and from the platoon HTTP API. It is
// intentionally store-free: the scheduler/dispatcher persists the returned
// attempt fields and result reports.
type Adapter struct {
	client    *Client
	defaultTo string
	clock     domain.Clock
	poll      PollOptions
}

// NewAdapter wraps client. A nil client is tolerated at construction so
// health/dry-run wiring can defer configuration; methods return an error.
func NewAdapter(client *Client, opts AdapterOptions) *Adapter {
	poll := opts.Poll
	if poll.InitialDelay <= 0 {
		poll.InitialDelay = defaultPollInitial
	}
	if poll.MaxDelay <= 0 {
		poll.MaxDelay = poll.InitialDelay
	}
	if poll.MaxDelay < poll.InitialDelay {
		poll.MaxDelay = poll.InitialDelay
	}
	if poll.Multiplier < 1 {
		poll.Multiplier = defaultPollMultiplier
	}
	if poll.Jitter < 0 {
		poll.Jitter = 0
	}
	if poll.Jitter > 1 {
		poll.Jitter = 1
	}
	if poll.Jitter == 0 && opts.Poll.Jitter == 0 && opts.Poll.InitialDelay == 0 {
		poll.Jitter = defaultPollJitter
	}
	if poll.Sleep == nil {
		poll.Sleep = sleepContext
	}
	if poll.Rand == nil {
		poll.Rand = systemRand{}
	}
	clk := opts.Clock
	if clk == nil {
		clk = systemClock{}
	}
	return &Adapter{
		client:    client,
		defaultTo: strings.TrimSpace(opts.DefaultTo),
		clock:     clk,
		poll:      poll,
	}
}

// Client exposes the underlying HTTP client.
func (a *Adapter) Client() *Client { return a.client }

// Outcome is one mapped platoon snapshot.
type Outcome struct {
	TaskID   string
	Snapshot TaskSnapshot
	Mapping  domain.PlatoonMapping
	// Result and Error are populated only for terminal snapshots.
	Result *domain.TaskResult
	Error  *domain.TaskError
	Polls  int
}

// Submit maps a fleet task to POST /tasks {goal, acceptance, to} and returns
// the initial snapshot. Platoon owns the acceptance chain from this point on;
// fleet never re-runs pm/qa acceptance itself.
func (a *Adapter) Submit(ctx context.Context, t domain.Task) (Outcome, error) {
	if a.client == nil {
		return Outcome{}, fmt.Errorf("platoon.Adapter.Submit: client is not configured")
	}
	req := a.submitRequest(t)
	if strings.TrimSpace(req.Goal) == "" {
		return Outcome{}, fmt.Errorf("platoon.Adapter.Submit: task %s has empty goal", t.ID)
	}
	snap, err := a.client.SubmitTask(ctx, req)
	if err != nil {
		return Outcome{}, fmt.Errorf("platoon.Adapter.Submit: %w", err)
	}
	if strings.TrimSpace(snap.Status) == "" {
		snap.Status = string(domain.PlatoonAccepted)
	}
	out, err := a.outcomeFromSnapshot(snap)
	if err != nil {
		return Outcome{}, fmt.Errorf("platoon.Adapter.Submit: %w", err)
	}
	return out, nil
}

func (a *Adapter) submitRequest(t domain.Task) SubmitRequest {
	to := a.defaultTo
	if t.Metadata != nil {
		if v := strings.TrimSpace(t.Metadata["platoon_to"]); v != "" {
			to = v
		} else if v := strings.TrimSpace(t.Metadata["to"]); v != "" {
			to = v
		}
	}
	return SubmitRequest{
		Goal:       t.Goal,
		Acceptance: t.Acceptance,
		To:         to,
	}
}

// Poll performs one GET /tasks/{id} and maps it. It does not retry; callers
// that want backoff should use Wait.
func (a *Adapter) Poll(ctx context.Context, platoonTaskID string) (Outcome, error) {
	if a.client == nil {
		return Outcome{}, fmt.Errorf("platoon.Poll: client is not configured")
	}
	id := strings.TrimSpace(platoonTaskID)
	if id == "" {
		return Outcome{}, fmt.Errorf("platoon.Poll: task id is required")
	}
	snap, err := a.client.GetTask(ctx, id)
	if err != nil {
		return Outcome{TaskID: id}, fmt.Errorf("platoon.Poll %s: %w", id, err)
	}
	out, err := a.outcomeFromSnapshot(snap)
	if err != nil {
		return Outcome{TaskID: id}, fmt.Errorf("platoon.Poll %s: %w", id, err)
	}
	return out, nil
}

// Wait polls with exponential backoff until platoon reports a terminal state.
// Transient GET failures (connection errors, 5xx, 408/429) are retried with
// the same backoff; non-retryable HTTP errors (for example 400/401/403/404)
// stop immediately. delivered is deliberately non-terminal: fleet keeps
// waiting for platoon's internal acceptance chain to reach succeeded/failed.
func (a *Adapter) Wait(ctx context.Context, platoonTaskID string) (Outcome, error) {
	if a.client == nil {
		return Outcome{}, fmt.Errorf("platoon.Wait: client is not configured")
	}
	id := strings.TrimSpace(platoonTaskID)
	if id == "" {
		return Outcome{}, fmt.Errorf("platoon.Wait: task id is required")
	}
	delay := a.poll.InitialDelay
	polls := 0
	for {
		if err := ctx.Err(); err != nil {
			return Outcome{TaskID: id, Polls: polls}, fmt.Errorf("platoon.Wait %s: %w", id, err)
		}
		polls++
		if a.poll.MaxPolls > 0 && polls > a.poll.MaxPolls {
			return Outcome{TaskID: id, Polls: polls - 1},
				fmt.Errorf("platoon.Wait %s: poll budget %d exhausted", id, a.poll.MaxPolls)
		}
		out, err := a.Poll(ctx, id)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return Outcome{TaskID: id, Polls: polls}, fmt.Errorf("platoon.Wait %s: %w", id, ctxErr)
			}
			if !IsRetryable(err) {
				out.Polls = polls
				return out, fmt.Errorf("platoon.Wait %s: %w", id, err)
			}
			if sleepErr := a.poll.Sleep(ctx, a.jitterDelay(delay)); sleepErr != nil {
				return Outcome{TaskID: id, Polls: polls}, fmt.Errorf("platoon.Wait %s: %w", id, sleepErr)
			}
			delay = a.nextDelay(delay)
			continue
		}
		out.Polls = polls
		if out.Mapping.Terminal {
			return out, nil
		}
		if sleepErr := a.poll.Sleep(ctx, a.jitterDelay(delay)); sleepErr != nil {
			out.Polls = polls
			return out, fmt.Errorf("platoon.Wait %s: %w", id, sleepErr)
		}
		delay = a.nextDelay(delay)
	}
}

// CancelOutcome is the result of mapping a fleet cancel/timeout onto platoon.
type CancelOutcome struct {
	TaskID      string
	Unsupported bool   // true when platoon has no cancel endpoint
	Marker      string // CodeCancelUnsupported when Unsupported is true
	Detail      string
	Outcome     Outcome // valid when Unsupported is false
}

// CancelTask calls platoon's POST /tasks/{id}/cancel. If the deployment does
// not expose cancellation, Unsupported is returned with Marker
// "cancel_unsupported" and a nil error so the caller can record the marker
// and keep polling instead of failing the attempt.
func (a *Adapter) CancelTask(ctx context.Context, platoonTaskID string) (CancelOutcome, error) {
	if a.client == nil {
		return CancelOutcome{}, fmt.Errorf("platoon.CancelTask: client is not configured")
	}
	id := strings.TrimSpace(platoonTaskID)
	if id == "" {
		return CancelOutcome{}, fmt.Errorf("platoon.CancelTask: task id is required")
	}
	snap, err := a.client.CancelTask(ctx, id)
	if err != nil {
		if CancelUnsupported(err) {
			return CancelOutcome{
				TaskID:      id,
				Unsupported: true,
				Marker:      CodeCancelUnsupported,
				Detail:      err.Error(),
			}, nil
		}
		return CancelOutcome{}, fmt.Errorf("platoon.CancelTask %s: %w", id, err)
	}
	if strings.TrimSpace(snap.Status) == "" {
		snap.Status = string(domain.PlatoonCancelled)
	}
	out, err := a.outcomeFromSnapshot(snap)
	if err != nil {
		return CancelOutcome{}, fmt.Errorf("platoon.CancelTask %s: %w", id, err)
	}
	return CancelOutcome{TaskID: id, Outcome: out}, nil
}

// CancelAndWait implements the §12.8 cancel/timeout rule: request cancel; when
// platoon lacks cancel support, report the cancel_unsupported marker and wait
// for the terminal state anyway. The bool return is true when cancellation was
// unsupported (so callers can record cancel_unsupported on the attempt/event).
func (a *Adapter) CancelAndWait(ctx context.Context, platoonTaskID string) (Outcome, bool, error) {
	co, err := a.CancelTask(ctx, platoonTaskID)
	if err != nil {
		return Outcome{TaskID: platoonTaskID}, false, err
	}
	if co.Unsupported {
		out, werr := a.Wait(ctx, platoonTaskID)
		return out, true, werr
	}
	if co.Outcome.Mapping.Terminal {
		return co.Outcome, false, nil
	}
	out, werr := a.Wait(ctx, platoonTaskID)
	return out, false, werr
}

// Dispatch submits a task to platoon and returns the attempt annotated with
// the mapped state and the platoon task id in RuntimeSessionID. An attempt
// that already carries a platoon reference is reconciled instead of submitted
// again, so retrying Dispatch cannot create a second platoon task. The method
// satisfies the same signature as scheduler.Dispatcher.
func (a *Adapter) Dispatch(ctx context.Context, t domain.Task, _ domain.Node, attempt domain.Attempt) (domain.Attempt, error) {
	if strings.TrimSpace(attempt.RuntimeSessionID) != "" {
		return a.Reconcile(ctx, t, attempt)
	}
	out, err := a.Submit(ctx, t)
	if err != nil {
		return attempt, err
	}
	attempt.RuntimeSessionID = out.TaskID
	a.applyOutcome(&attempt, out)
	return attempt, nil
}

// Reconcile polls platoon once and maps the snapshot onto the attempt. The
// platoon task id is stored in Attempt.RuntimeSessionID. Terminal snapshots
// populate Result/Error/Usage/FinishedAt for the results service to report.
func (a *Adapter) Reconcile(ctx context.Context, _ domain.Task, attempt domain.Attempt) (domain.Attempt, error) {
	id := strings.TrimSpace(attempt.RuntimeSessionID)
	if id == "" {
		return attempt, fmt.Errorf("platoon.Reconcile: attempt %s has no platoon task id", attempt.ID)
	}
	out, err := a.Poll(ctx, id)
	if err != nil {
		return attempt, err
	}
	a.applyOutcome(&attempt, out)
	return attempt, nil
}

// Cancel maps a fleet cancel/timeout onto platoon cancel. It implements the
// scheduler.Dispatcher signature; when platoon cannot cancel, the returned
// error wraps ErrCancelUnsupported so the caller can record cancel_unsupported
// and keep polling with Reconcile/Wait.
func (a *Adapter) Cancel(ctx context.Context, attempt domain.Attempt) error {
	id := strings.TrimSpace(attempt.RuntimeSessionID)
	if id == "" {
		return nil
	}
	co, err := a.CancelTask(ctx, id)
	if err != nil {
		return err
	}
	if co.Unsupported {
		return fmt.Errorf("platoon.Cancel %s: %w", id, ErrCancelUnsupported)
	}
	return nil
}

func (a *Adapter) applyOutcome(attempt *domain.Attempt, out Outcome) {
	if attempt == nil || out.Mapping.AttemptState == "" {
		return
	}
	if domain.IsTerminalAttemptState(attempt.State) {
		return
	}
	target := out.Mapping.AttemptState
	// Never regress a running attempt back to dispatching on a stale snapshot.
	if target == domain.AttemptDispatching && attempt.State == domain.AttemptRunning {
		return
	}
	now := a.clock.Now().UTC()
	attempt.State = target
	switch target {
	case domain.AttemptRunning:
		if attempt.StartedAt == nil {
			attempt.StartedAt = &now
		}
	case domain.AttemptSucceeded, domain.AttemptFailed, domain.AttemptCancelled:
		if attempt.StartedAt == nil {
			attempt.StartedAt = &now
		}
		finished := now
		if out.Result != nil && !out.Result.FinishedAt.IsZero() {
			finished = out.Result.FinishedAt
		}
		attempt.FinishedAt = &finished
	}
	if out.Result != nil {
		attempt.Result = out.Result
		attempt.Usage = out.Result.Usage
	}
	if out.Error != nil {
		attempt.Error = out.Error
	}
}

func (a *Adapter) outcomeFromSnapshot(snap TaskSnapshot) (Outcome, error) {
	mapping, err := domain.MapPlatoonStatus(snap.Status)
	if err != nil {
		return Outcome{}, err
	}
	out := Outcome{
		TaskID:   snap.ID,
		Snapshot: snap,
		Mapping:  mapping,
	}
	if !mapping.Terminal {
		return out, nil
	}
	result, taskErr := a.translateTerminal(snap, mapping)
	out.Result = &result
	out.Error = taskErr
	return out, nil
}

func (a *Adapter) translateTerminal(snap TaskSnapshot, mapping domain.PlatoonMapping) (domain.TaskResult, *domain.TaskError) {
	finished := a.clock.Now().UTC()
	if snap.UpdatedAt != nil && !snap.UpdatedAt.IsZero() {
		finished = snap.UpdatedAt.UTC()
	}
	res := domain.TaskResult{FinishedAt: finished}
	if snap.Result != nil {
		res.Summary = snap.Result.Summary
		res.Output = append(json.RawMessage(nil), snap.Result.Output...)
		res.Artifacts = sanitizeArtifacts(snap.Result.Artifacts)
		res.Usage = snap.Result.Usage
		if snap.Result.FinishedAt != nil && !snap.Result.FinishedAt.IsZero() {
			res.FinishedAt = snap.Result.FinishedAt.UTC()
		}
	}

	switch mapping.Status {
	case domain.PlatoonSucceeded:
		res.Status = domain.ResultSucceeded
		return res, nil
	case domain.PlatoonFailed:
		res.Status = domain.ResultFailed
		taskErr := &domain.TaskError{
			Code:      CodePlatoonFailed,
			Message:   "platoon task failed",
			Retryable: false,
		}
		if snap.Error != nil {
			if code := strings.TrimSpace(snap.Error.Code); code != "" {
				taskErr.Code = code
			}
			if msg := strings.TrimSpace(snap.Error.Message); msg != "" {
				taskErr.Message = msg
			}
			taskErr.Retryable = snap.Error.Retryable
		}
		if res.Summary == "" {
			res.Summary = taskErr.Message
		}
		return res, taskErr
	case domain.PlatoonCancelled:
		res.Status = domain.ResultCancelled
		taskErr := &domain.TaskError{
			Code:      CodePlatoonCancelled,
			Message:   "platoon task cancelled",
			Retryable: false,
		}
		if snap.Error != nil {
			if code := strings.TrimSpace(snap.Error.Code); code != "" {
				taskErr.Code = code
			}
			if msg := strings.TrimSpace(snap.Error.Message); msg != "" {
				taskErr.Message = msg
			}
		}
		if res.Summary == "" {
			res.Summary = taskErr.Message
		}
		return res, taskErr
	default:
		res.Status = domain.ResultFailed
		return res, nil
	}
}

// sanitizeArtifacts mirrors §9.2: only http(s)/file URIs are recorded and they
// are always marked unverified because fleet never downloads or executes them.
func sanitizeArtifacts(in []domain.ArtifactRef) []domain.ArtifactRef {
	if len(in) == 0 {
		return nil
	}
	out := make([]domain.ArtifactRef, 0, len(in))
	for _, a := range in {
		if !strings.HasPrefix(a.URI, "http://") &&
			!strings.HasPrefix(a.URI, "https://") &&
			!strings.HasPrefix(a.URI, "file://") {
			continue
		}
		if a.Metadata == nil {
			a.Metadata = map[string]string{}
		}
		a.Metadata["unverified"] = "true"
		out = append(out, a)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (a *Adapter) nextDelay(delay time.Duration) time.Duration {
	next := time.Duration(float64(delay) * a.poll.Multiplier)
	if next <= delay {
		next = delay * 2
	}
	if next > a.poll.MaxDelay || next <= 0 {
		next = a.poll.MaxDelay
	}
	return next
}

func (a *Adapter) jitterDelay(delay time.Duration) time.Duration {
	jitter := a.poll.Jitter
	if jitter <= 0 {
		return delay
	}
	factor := 1 - jitter + jitter*a.poll.Rand.Float64()
	return time.Duration(float64(delay) * factor)
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

type systemRand struct{}

func (systemRand) Float64() float64 { return rand.Float64() }
