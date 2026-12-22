package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/store"
)

const (
	resultSummaryLimit          = 64 << 10
	messagePageSize             = 200
	defaultTurnTimeout          = 30 * time.Minute
	defaultSSESilenceTimeout    = 90 * time.Second
	defaultFallbackPollInterval = 15 * time.Second
	defaultProgressThrottle     = time.Second
	progressTextLimit           = 512
)

// DispatcherDeps are the collaborators of the concrete agent-runtime
// dispatcher. Results is the only write path for attempt/task terminal state.
type DispatcherDeps struct {
	Store        store.Store
	Results      *results.Service
	Runtime      runtime.RuntimeFactory
	Clock        domain.Clock
	IDs          domain.IDGenerator
	PollInterval time.Duration
	// SSESilenceTimeout reconnects an idle SSE stream without failing the
	// attempt; FallbackPollInterval is the periodic GetTurn safety check while
	// SSE is healthy; ProgressThrottle bounds message.delta task.progress writes.
	SSESilenceTimeout    time.Duration
	FallbackPollInterval time.Duration
	ProgressThrottle     time.Duration
	Logger               *slog.Logger
	Metrics              obs.Metrics
}

// HTTPDispatcher drives one attempt through the agent-runtime HTTP/SSE
// contract (§8): create session, submit turn with a deterministic
// Idempotency-Key, reconcile the turn, extract the final assistant message and
// report the outcome through the results service.
type HTTPDispatcher struct {
	store                store.Store
	results              *results.Service
	runtime              runtime.RuntimeFactory
	clock                domain.Clock
	ids                  domain.IDGenerator
	pollInterval         time.Duration
	sseSilenceTimeout    time.Duration
	fallbackPollInterval time.Duration
	progressThrottle     time.Duration
	logger               *slog.Logger
	metrics              obs.Metrics
}

var _ Dispatcher = (*HTTPDispatcher)(nil)

// NewHTTPDispatcher builds the dispatcher. Missing clock/poll values fall back
// to production defaults so callers can pass only store/results/runtime.
func NewHTTPDispatcher(deps DispatcherDeps) *HTTPDispatcher {
	if deps.Clock == nil {
		deps.Clock = clock.System{}
	}
	if deps.PollInterval <= 0 {
		deps.PollInterval = 50 * time.Millisecond
	}
	if deps.SSESilenceTimeout <= 0 {
		deps.SSESilenceTimeout = defaultSSESilenceTimeout
	}
	if deps.FallbackPollInterval <= 0 {
		deps.FallbackPollInterval = defaultFallbackPollInterval
	}
	if deps.ProgressThrottle <= 0 {
		deps.ProgressThrottle = defaultProgressThrottle
	}
	if deps.Logger == nil {
		deps.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &HTTPDispatcher{
		store:                deps.Store,
		results:              deps.Results,
		runtime:              deps.Runtime,
		clock:                deps.Clock,
		ids:                  deps.IDs,
		pollInterval:         deps.PollInterval,
		sseSilenceTimeout:    deps.SSESilenceTimeout,
		fallbackPollInterval: deps.FallbackPollInterval,
		progressThrottle:     deps.ProgressThrottle,
		logger:               deps.Logger,
		metrics:              deps.Metrics,
	}
}

// Dispatch runs a claimed attempt until the turn reaches a terminal status or
// the context is cancelled. Every outcome except context cancellation is
// reported through results.Service, which owns retry scheduling.
func (d *HTTPDispatcher) Dispatch(ctx context.Context, t domain.Task, n domain.Node, a domain.Attempt) (domain.Attempt, error) {
	start := time.Now()
	if d.metrics != nil {
		defer d.metrics.Since("fleet_dispatch_latency_seconds", start, map[string]string{"node": string(n.ID)})
	}
	if d.store == nil || d.results == nil || d.runtime == nil {
		return a, fmt.Errorf("scheduler.Dispatch: dispatcher is not configured")
	}
	if t.DeadlineExceeded(d.clock.Now().UTC()) {
		return d.failDeadline(ctx, a, nil)
	}
	client, err := d.runtime.ForNode(ctx, n)
	if err != nil {
		return d.fail(ctx, a, domain.AttemptFailed, "runtime_client_error", err.Error(), true)
	}

	session, err := client.CreateSession(ctx, buildSessionRequest(t, n, a))
	if err != nil {
		return d.failRuntime(ctx, t, a, err, "create_session")
	}

	a.RuntimeSessionID = session.ID
	if err := d.store.UpdateAttempt(ctx, a, domain.AttemptDispatching); err != nil {
		d.cancelSession(client, session.ID)
		return a, fmt.Errorf("scheduler.Dispatch %s: persist session: %w", a.ID, err)
	}
	if t.DeadlineExceeded(d.clock.Now().UTC()) {
		return d.failDeadline(ctx, a, client)
	}

	turn, err := client.SubmitTurn(ctx, session.ID, buildTurnInput(t, a), turnIdempotencyKey(t, a))
	if err != nil {
		if ctx.Err() != nil {
			return a, ctx.Err()
		}
		// A submit timeout/5xx may still have created the turn. Look it up
		// before failing the attempt so a retry never duplicates work (§8.5).
		if got, lerr := latestTurn(ctx, client, session.ID); lerr == nil && got.ID != "" {
			turn = got
		} else {
			return d.failRuntime(ctx, t, a, err, "submit_turn")
		}
	}

	if t.DeadlineExceeded(d.clock.Now().UTC()) {
		return d.failDeadline(ctx, a, client)
	}
	now := d.clock.Now().UTC()
	a.RuntimeTurnID = turn.ID
	a.State = domain.AttemptRunning
	a.StartedAt = &now
	if err := d.store.UpdateAttempt(ctx, a, domain.AttemptDispatching); err != nil {
		d.cancelSession(client, session.ID)
		return a, fmt.Errorf("scheduler.Dispatch %s: persist turn: %w", a.ID, err)
	}
	if _, err := d.markRunning(ctx, t.ID, a); err != nil {
		if errors.Is(err, errTaskInactive) {
			d.cancelSession(client, session.ID)
			return a, nil
		}
		return a, err
	}
	return d.await(ctx, t, a, client)
}

// Reconciler is used by the scheduler loop for attempts that have no live
// Dispatch goroutine (coordinator restart or a worker that exited). It performs
// one non-blocking reconciliation step; still-running turns are checked again
// on the next tick.
func (d *HTTPDispatcher) Reconcile(ctx context.Context, t domain.Task, a domain.Attempt) (domain.Attempt, error) {
	if d.store == nil || d.results == nil || d.runtime == nil {
		return a, fmt.Errorf("scheduler.Reconcile: dispatcher is not configured")
	}
	if domain.IsTerminalAttemptState(a.State) {
		return a, nil
	}
	if t.DeadlineExceeded(d.clock.Now().UTC()) {
		d.cancelStoredSession(ctx, a)
		return d.failDeadline(ctx, a, nil)
	}
	if a.RuntimeSessionID == "" {
		return d.fail(ctx, a, domain.AttemptLost, "attempt_incomplete",
			"coordinator restarted before a runtime session was created", true)
	}
	node, err := d.store.GetNode(ctx, a.NodeID)
	if err != nil {
		return d.fail(ctx, a, domain.AttemptLost, "node_not_found",
			"node for active attempt no longer exists: "+err.Error(), true)
	}
	client, err := d.runtime.ForNode(ctx, node)
	if err != nil {
		return d.fail(ctx, a, domain.AttemptLost, "runtime_client_error", err.Error(), true)
	}
	if d.timedOut(t, a, d.clock.Now().UTC()) {
		d.cancelSession(client, a.RuntimeSessionID)
		return d.fail(ctx, a, domain.AttemptFailed, "task_timeout", "attempt exceeded task timeout", retryOnTimeout(t))
	}
	if a.RuntimeTurnID == "" {
		return d.resumeAttempt(ctx, t, a, client)
	}
	turn, err := client.GetTurn(ctx, a.RuntimeSessionID, a.RuntimeTurnID)
	if err != nil {
		return d.failLookup(ctx, t, a, err)
	}
	if isTerminalTurn(turn.Status) {
		return d.settle(ctx, a, client, turn)
	}
	if _, err := d.markRunning(ctx, t.ID, a); err != nil {
		if errors.Is(err, errTaskInactive) {
			d.cancelSession(client, a.RuntimeSessionID)
			return a, nil
		}
		return a, err
	}
	return a, nil
}

// resumeAttempt reconciles a crash that left an attempt with a persisted
// runtime session but no persisted turn id. It first looks for a turn the
// runtime already accepted, then submits the deterministic idempotency key on
// the same session if none exists, and resumes normal reconciliation.
func (d *HTTPDispatcher) resumeAttempt(ctx context.Context, t domain.Task, a domain.Attempt, client runtime.RuntimeClient) (domain.Attempt, error) {
	turn, err := latestTurn(ctx, client, a.RuntimeSessionID)
	if err != nil {
		if ctx.Err() != nil {
			return a, ctx.Err()
		}
		return d.failLookup(ctx, t, a, err)
	}
	if turn.ID == "" {
		turn, err = client.SubmitTurn(ctx, a.RuntimeSessionID, buildTurnInput(t, a), turnIdempotencyKey(t, a))
		if err != nil {
			if ctx.Err() != nil {
				return a, ctx.Err()
			}
			if got, lerr := latestTurn(ctx, client, a.RuntimeSessionID); lerr == nil && got.ID != "" {
				turn = got
			} else {
				return d.failRuntime(ctx, t, a, err, "submit_turn")
			}
		}
	}
	return d.adoptTurn(ctx, t, a, client, turn)
}

// adoptTurn persists a turn discovered from the runtime onto an existing
// attempt and resumes the task's running state without creating a new session.
func (d *HTTPDispatcher) adoptTurn(ctx context.Context, t domain.Task, a domain.Attempt, client runtime.RuntimeClient, turn runtime.Turn) (domain.Attempt, error) {
	expect := a.State
	if expect == "" {
		expect = domain.AttemptDispatching
	}
	now := d.clock.Now().UTC()
	a.RuntimeTurnID = turn.ID
	a.State = domain.AttemptRunning
	if a.StartedAt == nil {
		a.StartedAt = &now
	}
	if err := d.store.UpdateAttempt(ctx, a, expect); err != nil {
		return a, fmt.Errorf("scheduler.adoptTurn %s: persist turn: %w", a.ID, err)
	}
	if _, err := d.markRunning(ctx, t.ID, a); err != nil {
		if errors.Is(err, errTaskInactive) {
			d.cancelSession(client, a.RuntimeSessionID)
			return a, nil
		}
		return a, err
	}
	if isTerminalTurn(turn.Status) {
		return d.settle(ctx, a, client, turn)
	}
	return a, nil
}

// latestTurn returns the highest-seq turn in a session, or a zero Turn when
// the session has no turns yet.
func latestTurn(ctx context.Context, client runtime.RuntimeClient, sessionID string) (runtime.Turn, error) {
	turns, _, err := client.ListTurns(ctx, sessionID, 0, 200)
	if err != nil {
		return runtime.Turn{}, err
	}
	if len(turns) == 0 {
		return runtime.Turn{}, nil
	}
	best := turns[0]
	for _, t := range turns[1:] {
		if t.Seq >= best.Seq {
			best = t
		}
	}
	return best, nil
}

// Cancel asks the node to cancel the session's running and queued turns. A
// missing session (404) is already terminal and counts as success.
func (d *HTTPDispatcher) Cancel(ctx context.Context, a domain.Attempt) error {
	if d.store == nil || d.runtime == nil || a.RuntimeSessionID == "" {
		return nil
	}
	node, err := d.store.GetNode(ctx, a.NodeID)
	if errors.Is(err, domain.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	client, err := d.runtime.ForNode(ctx, node)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := client.Cancel(cctx, a.RuntimeSessionID); err != nil {
		var he *runtime.HTTPError
		if errors.As(err, &he) && (he.Status == http.StatusNotFound || he.Status == http.StatusConflict) {
			return nil
		}
		return err
	}
	return nil
}

var errTaskInactive = errors.New("scheduler: task is no longer active")

// markRunning advances the task scheduled -> dispatching -> running with
// events, retrying optimistic conflicts. It stops when the task was cancelled
// or otherwise finished by a concurrent caller.
func (d *HTTPDispatcher) markRunning(ctx context.Context, taskID domain.TaskID, a domain.Attempt) (domain.Task, error) {
	const conflictRetries = 6
	for i := 0; i < conflictRetries; i++ {
		t, err := d.store.GetTask(ctx, taskID)
		if err != nil {
			return domain.Task{}, err
		}
		switch t.State {
		case domain.TaskCancelled, domain.TaskFailed, domain.TaskSucceeded:
			return t, errTaskInactive
		case domain.TaskScheduled:
			payload, _ := json.Marshal(map[string]any{
				"task_id": string(t.ID), "attempt": a.Number, "node_id": string(a.NodeID),
				"session_id": a.RuntimeSessionID, "turn_id": a.RuntimeTurnID,
			})
			updated, err := d.store.UpdateTaskWithEvent(ctx, t.ID, t.Version, func(task *domain.Task) error {
				task.State = domain.TaskDispatching
				task.RuntimeSessionID = a.RuntimeSessionID
				task.RuntimeTurnID = a.RuntimeTurnID
				return nil
			}, domain.TaskEvent{
				Type: domain.EventTaskDispatched, Payload: payload,
				AttemptID: &a.ID, CreatedAt: d.clock.Now().UTC(),
			})
			if errors.Is(err, domain.ErrConflict) {
				continue
			}
			if err != nil {
				return domain.Task{}, err
			}
			_ = updated
		case domain.TaskDispatching:
			now := d.clock.Now().UTC()
			payload, _ := json.Marshal(map[string]any{
				"task_id": string(t.ID), "attempt": a.Number, "node_id": string(a.NodeID),
				"session_id": a.RuntimeSessionID, "turn_id": a.RuntimeTurnID,
			})
			updated, err := d.store.UpdateTaskWithEvent(ctx, t.ID, t.Version, func(task *domain.Task) error {
				task.State = domain.TaskRunning
				task.RuntimeSessionID = a.RuntimeSessionID
				task.RuntimeTurnID = a.RuntimeTurnID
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
			if err != nil {
				return domain.Task{}, err
			}
			return updated, nil
		case domain.TaskRunning:
			return t, nil
		default:
			return t, errTaskInactive
		}
	}
	return domain.Task{}, fmt.Errorf("scheduler.markRunning %s: %w", taskID, domain.ErrConflict)
}

// streamOutcome tells the outer await loop whether an SSE subscription ended
// for a reason that needs reconnect/reconcile or because the attempt reached a
// final outcome.
type streamOutcome int

const (
	streamReconnect streamOutcome = iota
	streamFinished
)

// await drives a running turn through SSE with reconnect, silence, truncation
// catch-up and periodic polling fallback (§8.4). If the runtime has no SSE
// endpoint it degrades to the previous GetTurn polling loop.
func (d *HTTPDispatcher) await(ctx context.Context, t domain.Task, a domain.Attempt, client runtime.RuntimeClient) (domain.Attempt, error) {
	var (
		lastEventID int64
		lastDelta   time.Time
		sseEnabled  = true
	)
	for {
		if done, out, err := d.awaitPrecheck(ctx, t, a, client); done {
			return out, err
		}
		if !sseEnabled {
			done, out, err := d.pollTurn(ctx, t, a, client)
			if done {
				return out, err
			}
			if err := sleepContext(ctx, d.pollInterval); err != nil {
				return a, err
			}
			continue
		}

		streamCtx, cancel := context.WithCancel(ctx)
		stream, err := d.openEventStream(streamCtx, client, a.RuntimeSessionID, lastEventID)
		if err != nil {
			cancel()
			if ctx.Err() != nil {
				return a, ctx.Err()
			}
			if sseUnsupportedError(err) {
				sseEnabled = false
				continue
			}
			// A transient stream-open failure must not fail the attempt: reconcile
			// once with GetTurn, then retry SSE after the poll interval.
			done, out, perr := d.pollTurn(ctx, t, a, client)
			if done {
				return out, perr
			}
			if serr := sleepContext(ctx, d.pollInterval); serr != nil {
				return a, serr
			}
			continue
		}
		if stream.ReplayTruncated {
			d.catchUpAfterTruncation(ctx, a, client)
		}

		result, out, err := d.consumeEventStream(streamCtx, t, a, client, stream, &lastEventID, &lastDelta)
		cancel()
		if result == streamFinished {
			return out, err
		}
		if ctx.Err() != nil {
			return a, ctx.Err()
		}
		// Stream closed or went silent: reconcile through GetTurn before
		// re-subscribing with Last-Event-ID so a missed terminal event cannot
		// be lost.
		done, out, perr := d.pollTurn(ctx, t, a, client)
		if done {
			return out, perr
		}
		if serr := sleepContext(ctx, d.pollInterval); serr != nil {
			return a, serr
		}
	}
}

func (d *HTTPDispatcher) awaitPrecheck(ctx context.Context, t domain.Task, a domain.Attempt, client runtime.RuntimeClient) (bool, domain.Attempt, error) {
	if err := ctx.Err(); err != nil {
		return true, a, err
	}
	// A user cancel marks the task/attempt terminal in the store. Stop waiting
	// immediately and make sure the runtime also cancels.
	if cur, err := d.store.GetTask(ctx, a.TaskID); err == nil {
		if cur.State == domain.TaskCancelled || cur.State == domain.TaskFailed ||
			cur.State == domain.TaskSucceeded || cur.State == domain.TaskAwaitingHuman {
			d.cancelSession(client, a.RuntimeSessionID)
			return true, a, nil
		}
	}
	now := d.clock.Now().UTC()
	if t.DeadlineExceeded(now) {
		out, err := d.failDeadline(ctx, a, client)
		return true, out, err
	}
	if d.timedOut(t, a, now) {
		d.cancelSession(client, a.RuntimeSessionID)
		out, err := d.fail(ctx, a, domain.AttemptFailed, "task_timeout", "attempt exceeded task timeout", retryOnTimeout(t))
		return true, out, err
	}
	return false, a, nil
}

func (d *HTTPDispatcher) pollTurn(ctx context.Context, t domain.Task, a domain.Attempt, client runtime.RuntimeClient) (bool, domain.Attempt, error) {
	if t.DeadlineExceeded(d.clock.Now().UTC()) {
		out, err := d.failDeadline(ctx, a, client)
		return true, out, err
	}
	turn, err := client.GetTurn(ctx, a.RuntimeSessionID, a.RuntimeTurnID)
	if err != nil {
		if ctx.Err() != nil {
			return true, a, ctx.Err()
		}
		out, ferr := d.failLookup(ctx, t, a, err)
		return true, out, ferr
	}
	if isTerminalTurn(turn.Status) {
		out, ferr := d.settle(ctx, a, client, turn)
		return true, out, ferr
	}
	if _, err := d.markRunning(ctx, t.ID, a); err != nil {
		if errors.Is(err, errTaskInactive) {
			d.cancelSession(client, a.RuntimeSessionID)
			return true, a, nil
		}
		return true, a, err
	}
	return false, a, nil
}

func (d *HTTPDispatcher) openEventStream(ctx context.Context, client runtime.RuntimeClient, sessionID string, afterEventID int64) (runtime.EventStream, error) {
	if streamer, ok := client.(runtime.EventStreamer); ok {
		return streamer.StreamEvents(ctx, sessionID, afterEventID)
	}
	ch, err := client.Events(ctx, sessionID, afterEventID)
	if err != nil {
		return runtime.EventStream{}, err
	}
	return runtime.EventStream{Events: ch}, nil
}

func (d *HTTPDispatcher) consumeEventStream(ctx context.Context, t domain.Task, a domain.Attempt, client runtime.RuntimeClient, stream runtime.EventStream, lastEventID *int64, lastDelta *time.Time) (streamOutcome, domain.Attempt, error) {
	silence := time.NewTimer(d.sseSilenceTimeout)
	defer silence.Stop()
	poll := time.NewTimer(d.fallbackPollInterval)
	defer poll.Stop()
	stateTicker := time.NewTicker(d.pollInterval)
	defer stateTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return streamFinished, a, ctx.Err()
		case <-stateTicker.C:
			if done, out, err := d.awaitPrecheck(ctx, t, a, client); done {
				return streamFinished, out, err
			}
		case <-silence.C:
			// §8.4: idle SSE reconnects and reconciles; it never fails the turn.
			return streamReconnect, a, nil
		case <-poll.C:
			if done, out, err := d.awaitPrecheck(ctx, t, a, client); done {
				return streamFinished, out, err
			}
			done, out, err := d.pollTurn(ctx, t, a, client)
			if done {
				return streamFinished, out, err
			}
			poll.Reset(d.fallbackPollInterval)
		case ev, ok := <-stream.Events:
			if !ok {
				return streamReconnect, a, nil
			}
			resetTimer(silence, d.sseSilenceTimeout)
			if ev.ID > *lastEventID {
				*lastEventID = ev.ID
			}
			done, out, err := d.handleRuntimeEvent(ctx, t, a, client, ev, lastDelta)
			if done {
				return streamFinished, out, err
			}
		}
	}
}

func (d *HTTPDispatcher) handleRuntimeEvent(ctx context.Context, t domain.Task, a domain.Attempt, client runtime.RuntimeClient, ev runtime.Event, lastDelta *time.Time) (bool, domain.Attempt, error) {
	if ctx.Err() != nil {
		return true, a, ctx.Err()
	}
	if t.DeadlineExceeded(d.clock.Now().UTC()) {
		out, err := d.failDeadline(ctx, a, client)
		return true, out, err
	}
	typ := strings.TrimSpace(ev.Type)
	data := eventPayloadMap(ev.Data)
	turnID := dataString(data, "turn_id", "turnId")
	if turnID != "" && a.RuntimeTurnID != "" && turnID != a.RuntimeTurnID {
		return false, a, nil
	}
	switch {
	case typ == "turn.finished" || typ == "turn.completed" || typ == "turn.failed" ||
		typ == "turn.cancelled" || typ == "turn.interrupted":
		status := dataString(data, "status")
		if status == "" {
			switch typ {
			case "turn.completed":
				status = "completed"
			case "turn.failed":
				status = "failed"
			case "turn.cancelled":
				status = "cancelled"
			case "turn.interrupted":
				status = "interrupted"
			}
		}
		if status == "" || !isTerminalTurn(status) {
			// Malformed or non-terminal finish event: reconcile authoritatively.
			done, out, err := d.pollTurn(ctx, t, a, client)
			return done, out, err
		}
		turn := runtime.Turn{
			ID:           a.RuntimeTurnID,
			Status:       status,
			FinishReason: dataString(data, "finish_reason", "finishReason"),
			ErrorCode:    firstNonEmpty(dataString(data, "error_code", "errorCode", "code"), nestedDataString(data, "error", "code")),
			ErrorMessage: firstNonEmpty(dataString(data, "error_message", "errorMessage", "message"), nestedDataString(data, "error", "message")),
		}
		out, err := d.settle(ctx, a, client, turn)
		return true, out, err
	case typ == "message.delta":
		text := dataString(data, "text", "delta", "content")
		if text == "" {
			return false, a, nil
		}
		now := d.clock.Now().UTC()
		if !lastDelta.IsZero() && now.Sub(*lastDelta) < d.progressThrottle {
			return false, a, nil
		}
		*lastDelta = now
		preview, _ := truncateUTF8(text, progressTextLimit)
		d.appendProgress(ctx, a, map[string]any{
			"kind": "message.delta", "turn_id": a.RuntimeTurnID, "text": preview,
		})
	case typ == "tool.started" || typ == "tool.finished":
		payload := map[string]any{"kind": typ, "turn_id": a.RuntimeTurnID}
		if tool := dataString(data, "tool", "name", "tool_name"); tool != "" {
			payload["tool"] = tool
		}
		if status := dataString(data, "status"); status != "" {
			payload["status"] = status
		}
		d.appendProgress(ctx, a, payload)
	case typ == "turn.started":
		// SubmitTurn already persisted the running transition; no duplicate.
	}
	return false, a, nil
}

func (d *HTTPDispatcher) appendProgress(ctx context.Context, a domain.Attempt, payload map[string]any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	attemptID := a.ID
	if _, err := d.store.AppendTaskEvent(ctx, domain.TaskEvent{
		TaskID: a.TaskID, AttemptID: &attemptID, Type: domain.EventTaskProgress,
		Payload: raw, CreatedAt: d.clock.Now().UTC(),
	}); err != nil && d.logger != nil && ctx.Err() == nil {
		d.logger.Debug("append task progress failed",
			"task_id", a.TaskID, "attempt_id", a.ID, "err", err)
	}
}

// catchUpAfterTruncation refreshes progress from the authoritative messages
// endpoint when the SSE replay window was truncated (§8.4 step 5).
func (d *HTTPDispatcher) catchUpAfterTruncation(ctx context.Context, a domain.Attempt, client runtime.RuntimeClient) {
	msgs, err := listAllMessages(ctx, client, a.RuntimeSessionID)
	if err != nil {
		if d.logger != nil && ctx.Err() == nil {
			d.logger.Debug("SSE truncation message catch-up failed",
				"session_id", a.RuntimeSessionID, "err", err)
		}
		return
	}
	d.appendProgress(ctx, a, map[string]any{
		"kind": "messages_catchup", "turn_id": a.RuntimeTurnID,
		"messages": len(msgs), "reason": "sse_replay_truncated",
	})
}

func eventDataMap(raw json.RawMessage) map[string]any {
	if len(raw) == 0 {
		return map[string]any{}
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil || out == nil {
		return map[string]any{}
	}
	return out
}

// eventPayloadMap normalizes the data shapes the agent-runtime SSE protocol
// permits: a flat event payload, an envelope {"type":...,"data":{...}}, and/or
// a nested {"turn":{...}} object. Envelope/turn fields fill in payload keys.
func eventPayloadMap(raw json.RawMessage) map[string]any {
	data := eventDataMap(raw)
	if nested, ok := data["data"].(map[string]any); ok {
		merged := make(map[string]any, len(data)+len(nested))
		for k, v := range data {
			if k != "data" {
				merged[k] = v
			}
		}
		for k, v := range nested {
			merged[k] = v
		}
		data = merged
	}
	if nested, ok := data["turn"].(map[string]any); ok {
		for k, v := range nested {
			if _, exists := data[k]; !exists {
				data[k] = v
			}
		}
	}
	return data
}

func dataString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return s
			}
		}
	}
	return ""
}

func nestedDataString(m map[string]any, parent string, key string) string {
	nested, ok := m[parent].(map[string]any)
	if !ok {
		return ""
	}
	return dataString(nested, key)
}

func sseUnsupportedError(err error) bool {
	var he *runtime.HTTPError
	if errors.As(err, &he) {
		switch he.Status {
		case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return true
		}
	}
	return false
}

func resetTimer(timer *time.Timer, d time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(d)
}

// settledTimeout is wired by await before calling timedOut with the real
// task; this thin wrapper keeps Reconcile and await sharing the same helper.
func (d *HTTPDispatcher) timedOut(task domain.Task, a domain.Attempt, now time.Time) bool {
	limit := task.Timeout
	if limit <= 0 {
		limit = defaultTurnTimeout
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

func (d *HTTPDispatcher) settle(ctx context.Context, a domain.Attempt, client runtime.RuntimeClient, turn runtime.Turn) (domain.Attempt, error) {
	switch turn.Status {
	case "completed":
		result, terr := d.extractResult(ctx, client, a, turn)
		if terr != nil {
			return d.fail(ctx, a, domain.AttemptFailed, terr.Code, terr.Message, terr.Retryable)
		}
		usage := d.usage(ctx, client, a.RuntimeSessionID)
		// Session completion is best effort: the turn already succeeded.
		if err := client.Complete(ctx, a.RuntimeSessionID); err != nil && d.logger != nil {
			d.logger.Debug("session complete failed", "session_id", a.RuntimeSessionID, "err", err)
		}
		if err := d.report(ctx, a, domain.AttemptSucceeded, *result, nil, usage); err != nil {
			return a, err
		}
		return a, nil
	case "failed":
		terr := classifyTurnFailure(a, turn)
		return d.fail(ctx, a, domain.AttemptFailed, terr.Code, terr.Message, terr.Retryable)
	case "interrupted":
		return d.fail(ctx, a, domain.AttemptLost, "interrupted", "turn.finished interrupted", true)
	case "cancelled":
		return d.fail(ctx, a, domain.AttemptCancelled, "turn_cancelled", "turn was cancelled", false)
	default:
		return d.fail(ctx, a, domain.AttemptFailed, "unknown_error",
			"turn finished with unknown status "+turn.Status, a.Number <= 1)
	}
}

func (d *HTTPDispatcher) extractResult(ctx context.Context, client runtime.RuntimeClient, a domain.Attempt, turn runtime.Turn) (*domain.TaskResult, *domain.TaskError) {
	messages, err := listAllMessages(ctx, client, a.RuntimeSessionID)
	if err != nil {
		return nil, &domain.TaskError{Code: "messages_unavailable", Message: err.Error(), Retryable: true}
	}
	var final string
	found := false
	for i := len(messages) - 1; i >= 0; i-- {
		m := messages[i]
		if m.Role != "assistant" {
			continue
		}
		if m.TurnID != "" && turn.ID != "" && m.TurnID != turn.ID {
			continue
		}
		if strings.TrimSpace(m.Content) == "" {
			continue
		}
		final = m.Content
		found = true
		break
	}
	if !found {
		return nil, &domain.TaskError{Code: "result_invalid", Message: "no non-empty assistant message for turn", Retryable: false}
	}
	summary, truncated := truncateUTF8(final, resultSummaryLimit)
	res := domain.TaskResult{Summary: summary, Truncated: truncated, Usage: d.usage(ctx, client, a.RuntimeSessionID)}
	task, _ := d.store.GetTask(ctx, a.TaskID)
	format := "text"
	if task.ResultFormat != "" {
		format = task.ResultFormat
	}
	if format == "json" {
		block := extractJSONBlock(final)
		if !json.Valid([]byte(block)) {
			return nil, &domain.TaskError{Code: "result_invalid", Message: "result_format=json but final assistant message is not valid JSON", Retryable: false}
		}
		res.Output = json.RawMessage(block)
		var parsed struct {
			Artifacts []domain.ArtifactRef `json:"artifacts"`
		}
		if json.Unmarshal([]byte(block), &parsed) == nil {
			res.Artifacts = parsed.Artifacts
		}
	} else {
		res.Output, _ = json.Marshal(map[string]string{"text": summary})
	}
	return &res, nil
}

func listAllMessages(ctx context.Context, client runtime.RuntimeClient, sessionID string) ([]runtime.Message, error) {
	out := make([]runtime.Message, 0, messagePageSize)
	var after int64
	for page := 0; page < 1000; page++ {
		msgs, next, err := client.ListMessages(ctx, sessionID, after, messagePageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, msgs...)
		if len(msgs) == 0 || next <= after {
			break
		}
		after = next
	}
	return out, nil
}

func extractJSONBlock(content string) string {
	trimmed := strings.TrimSpace(content)
	// Prefer the last ```json ... ``` (or bare ``` ... ```) fence.
	search := trimmed
	offset := 0
	last := ""
	for {
		i := strings.Index(search, "```")
		if i < 0 {
			break
		}
		rest := search[i+3:]
		restStart := offset + i + 3
		// Skip an optional language tag on the fence line.
		if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
			firstLine := strings.TrimSpace(rest[:nl])
			if firstLine == "json" || firstLine == "JSON" || firstLine == "" {
				bodyStart := restStart + nl + 1
				if end := strings.Index(trimmed[bodyStart:], "```"); end >= 0 {
					last = strings.TrimSpace(trimmed[bodyStart : bodyStart+end])
					offset = bodyStart + end + 3
					search = trimmed[offset:]
					continue
				}
			}
		}
		offset += i + 3
		search = trimmed[offset:]
	}
	if last != "" {
		return last
	}
	if json.Valid([]byte(trimmed)) {
		return trimmed
	}
	return trimmed
}

func (d *HTTPDispatcher) usage(ctx context.Context, client runtime.RuntimeClient, sessionID string) domain.Usage {
	if u, err := client.Usage(ctx, sessionID); err == nil {
		return u
	}
	if sess, err := client.GetSession(ctx, sessionID); err == nil {
		return sess.Usage
	}
	return domain.Usage{}
}

func (d *HTTPDispatcher) failLookup(ctx context.Context, t domain.Task, a domain.Attempt, err error) (domain.Attempt, error) {
	var he *runtime.HTTPError
	if errors.As(err, &he) {
		switch he.Status {
		case http.StatusNotFound:
			return d.fail(ctx, a, domain.AttemptLost, "session_not_found", he.Error(), true)
		case http.StatusUnauthorized, http.StatusForbidden:
			return d.fail(ctx, a, domain.AttemptFailed, "node_auth", he.Error(), false)
		}
	}
	return d.fail(ctx, a, domain.AttemptLost, "node_unreachable", err.Error(), true)
}

func (d *HTTPDispatcher) failRuntime(ctx context.Context, t domain.Task, a domain.Attempt, err error, phase string) (domain.Attempt, error) {
	code, retryable := classifyRuntimeError(err)
	if phase == "create_session" && code == "session_not_found" {
		code = "create_session_failed"
	}
	state := domain.AttemptFailed
	if code == "node_unreachable" {
		state = domain.AttemptLost
	}
	return d.fail(ctx, a, state, code, err.Error(), retryable)
}

func classifyRuntimeError(err error) (code string, retryable bool) {
	var he *runtime.HTTPError
	if !errors.As(err, &he) {
		return "node_unreachable", true
	}
	if he.Code != "" {
		code = he.Code
	}
	switch {
	case he.Status == http.StatusUnauthorized || he.Status == http.StatusForbidden:
		return "node_auth", false
	case he.Status == http.StatusBadRequest || he.Status == http.StatusRequestEntityTooLarge:
		return "invalid_request", false
	case he.Status == http.StatusNotFound:
		if code == "" {
			code = "session_not_found"
		}
		return code, true
	case he.Status == http.StatusTooManyRequests:
		if code == "" {
			code = "rate_limited"
		}
		return code, true
	case he.Status >= 500:
		if code == "" {
			code = "unavailable"
		}
		return code, true
	default:
		if code == "" {
			code = fmt.Sprintf("http_%d", he.Status)
		}
		return code, he.Status == http.StatusRequestTimeout
	}
}

func classifyTurnFailure(a domain.Attempt, turn runtime.Turn) *domain.TaskError {
	code := strings.TrimSpace(turn.ErrorCode)
	msg := strings.TrimSpace(turn.ErrorMessage)
	if code == "" {
		code = "unknown_error"
	}
	if msg == "" {
		msg = "turn failed: " + code
	}
	lower := strings.ToLower(code)
	retryable := true
	switch {
	case strings.HasPrefix(lower, "provider_"), strings.HasPrefix(lower, "model_"),
		lower == "rate_limited", lower == "timeout", lower == "unknown_error":
		retryable = true
	case strings.HasPrefix(lower, "tool_"), strings.HasPrefix(lower, "sandbox_"), strings.HasPrefix(lower, "workspace_"):
		retryable = false // caller widens this when retry_on_tool_error=true
	case strings.HasPrefix(lower, "auth_"), strings.HasPrefix(lower, "config_"):
		retryable = false
	case lower == "result_invalid":
		retryable = false
	}
	if lower == "unknown_error" && a.Number > 1 {
		retryable = false // unknown errors get one retry, then fail (§8.6)
	}
	return &domain.TaskError{Code: code, Message: msg, Retryable: retryable}
}

func (d *HTTPDispatcher) fail(ctx context.Context, a domain.Attempt, state domain.AttemptState, code, message string, retryable bool) (domain.Attempt, error) {
	// Task-level policy can widen one narrow retry class. Read the task best
	// effort; the error itself still classifies cleanly if the read fails.
	if code != "" && (strings.HasPrefix(strings.ToLower(code), "tool_") ||
		strings.HasPrefix(strings.ToLower(code), "sandbox_") ||
		strings.HasPrefix(strings.ToLower(code), "workspace_")) {
		if t, err := d.store.GetTask(ctx, a.TaskID); err == nil && retryOnToolError(t) {
			retryable = true
		}
	}
	if code == "task_timeout" && message == "" {
		message = "attempt exceeded task timeout"
	}
	if message == "" {
		message = code
	}
	terr := &domain.TaskError{Code: code, Message: message, Retryable: retryable}
	if err := d.report(ctx, a, state, domain.TaskResult{}, terr, domain.Usage{}); err != nil {
		return a, err
	}
	return a, nil
}

func (d *HTTPDispatcher) report(ctx context.Context, a domain.Attempt, state domain.AttemptState, result domain.TaskResult, terr *domain.TaskError, usage domain.Usage) error {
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
		return nil
	}
	return err
}

// failDeadline cancels any live runtime session and reports a non-retryable
// task-level deadline failure through results.Service.
func (d *HTTPDispatcher) failDeadline(ctx context.Context, a domain.Attempt, client runtime.RuntimeClient) (domain.Attempt, error) {
	if client != nil {
		d.cancelSession(client, a.RuntimeSessionID)
	}
	return d.fail(ctx, a, domain.AttemptFailed, "deadline_exceeded", "task deadline passed", false)
}

// cancelStoredSession cancels a persisted runtime session when reconcile can
// still resolve its node/runtime client, ignoring lookup failures.
func (d *HTTPDispatcher) cancelStoredSession(ctx context.Context, a domain.Attempt) {
	if a.RuntimeSessionID == "" {
		return
	}
	node, err := d.store.GetNode(ctx, a.NodeID)
	if err != nil {
		return
	}
	client, err := d.runtime.ForNode(ctx, node)
	if err != nil {
		return
	}
	d.cancelSession(client, a.RuntimeSessionID)
}

func (d *HTTPDispatcher) cancelSession(client runtime.RuntimeClient, sessionID string) {
	if sessionID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.Cancel(ctx, sessionID); err != nil && d.logger != nil {
		d.logger.Debug("runtime cancel failed", "session_id", sessionID, "err", err)
	}
}

func buildSessionRequest(t domain.Task, n domain.Node, a domain.Attempt) runtime.CreateSessionRequest {
	workspace := strings.TrimSpace(t.Metadata["workspace"])
	if workspace == "" {
		workspace = strings.TrimSpace(n.Capabilities["workspace"])
	}
	if workspace == "" {
		workspace = "/home/agent/workspaces/" + string(t.ID)
	}
	provider := firstNonEmpty(t.Metadata["provider"], firstCSV(n.Capabilities["providers"]), firstCSV(n.Capabilities["provider"]), "openai")
	model := firstNonEmpty(t.Metadata["model"], firstCSV(n.Capabilities["models"]), firstCSV(n.Capabilities["model"]), "default")
	systemPrompt := firstNonEmpty(t.Metadata["system_prompt"], "你是 agent-fleet 派发的执行节点。完成任务后给出最终结果。")
	return runtime.CreateSessionRequest{
		Title:        fmt.Sprintf("fleet %s attempt %d", t.ID, a.Number),
		Provider:     provider,
		Model:        model,
		SystemPrompt: systemPrompt,
		Workspace:    workspace,
		Metadata: map[string]string{
			"source": "agent-fleet", "fleet_task_id": string(t.ID),
			"fleet_attempt": fmt.Sprintf("%d", a.Number), "fleet_issuer": t.Issuer,
		},
	}
}

func buildTurnInput(t domain.Task, a domain.Attempt) string {
	var b strings.Builder
	b.WriteString("任务目标：")
	b.WriteString(t.Goal)
	if t.Acceptance != "" {
		b.WriteString("\n验收标准：")
		b.WriteString(t.Acceptance)
	}
	if len(t.Inputs) > 0 {
		b.WriteString("\n输入：")
		for _, in := range t.Inputs {
			fmt.Fprintf(&b, "\n- %s", in.URI)
		}
	}
	format := t.ResultFormat
	if format == "" {
		format = "text"
	}
	fmt.Fprintf(&b, "\n结果格式：%s", format)
	if t.LastError != nil && a.Number > 1 {
		fmt.Fprintf(&b, "\n上一次尝试失败：%s: %s（第 %d 次）。请避免重复副作用；如果已经完成，请直接给出结果。",
			t.LastError.Code, t.LastError.Message, a.Number-1)
	}
	if summary := strings.TrimSpace(t.Metadata["migration_summary"]); summary != "" {
		b.WriteString("\n迁移摘要：")
		b.WriteString(summary)
	}
	b.WriteString("\n请执行并在最后给出结果摘要。")
	return b.String()
}

func turnIdempotencyKey(t domain.Task, a domain.Attempt) string {
	return fmt.Sprintf("fleet-%s-attempt-%d-turn", t.ID, a.Number)
}

func retryOnTimeout(t domain.Task) bool {
	return strings.EqualFold(t.Metadata["retry_on_timeout"], "true") || t.Metadata["retry_on_timeout"] == "1"
}

func retryOnToolError(t domain.Task) bool {
	return strings.EqualFold(t.Metadata["retry_on_tool_error"], "true") || t.Metadata["retry_on_tool_error"] == "1"
}

func isTerminalTurn(status string) bool {
	switch status {
	case "completed", "failed", "cancelled", "interrupted":
		return true
	default:
		return false
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func firstCSV(v string) string {
	for _, part := range strings.Split(v, ",") {
		if s := strings.TrimSpace(part); s != "" {
			return s
		}
	}
	return ""
}

func truncateUTF8(s string, limit int) (string, bool) {
	if len(s) <= limit {
		return s, false
	}
	cut := s[:limit]
	for len(cut) > 0 && !utf8.ValidString(cut) {
		cut = cut[:len(cut)-1]
	}
	return cut, true
}
