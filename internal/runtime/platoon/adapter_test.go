package platoon

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

type fixedClock struct{ at time.Time }

func (c fixedClock) Now() time.Time { return c.at }

func fixedSleep(record *[]time.Duration) func(context.Context, time.Duration) error {
	return func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if record != nil {
			*record = append(*record, d)
		}
		return nil
	}
}

func TestAdapterSubmitAndMetadata(t *testing.T) {
	sp := newScriptedPlatoon(t, "",
		[]scriptedResponse{resp(http.StatusAccepted, TaskSnapshot{ID: "pt_1", Status: "accepted"})},
		nil, nil,
	)
	client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	adapter := NewAdapter(client, AdapterOptions{
		DefaultTo: "default-agent",
		Poll:      PollOptions{InitialDelay: time.Millisecond, Jitter: 0, Sleep: fixedSleep(nil)},
	})
	ctx := context.Background()

	out, err := adapter.Submit(ctx, domain.Task{
		ID:         "tsk_1",
		Goal:       "fix login",
		Acceptance: "tests pass",
		Metadata:   map[string]string{"platoon_to": "qa-agent"},
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if out.TaskID != "pt_1" || out.Mapping.Status != domain.PlatoonAccepted ||
		out.Mapping.AttemptState != domain.AttemptDispatching ||
		out.Mapping.TaskState != domain.TaskQueued || out.Mapping.Terminal {
		t.Fatalf("outcome = %+v", out)
	}
	if out.Result != nil || out.Error != nil {
		t.Fatalf("non-terminal outcome carried result/error: %+v", out)
	}

	if _, err := adapter.Submit(ctx, domain.Task{ID: "tsk_2", Goal: "cleanup"}); err != nil {
		t.Fatalf("second Submit: %v", err)
	}

	sp.mu.Lock()
	defer sp.mu.Unlock()
	if len(sp.submitReqs) != 2 {
		t.Fatalf("submit requests = %+v", sp.submitReqs)
	}
	if got := sp.submitReqs[0]; got.Goal != "fix login" || got.Acceptance != "tests pass" || got.To != "qa-agent" {
		t.Fatalf("first submit = %+v", got)
	}
	if got := sp.submitReqs[1]; got.Goal != "cleanup" || got.To != "default-agent" {
		t.Fatalf("second submit = %+v", got)
	}
}

func TestAdapterWaitPollsWithBackoffUntilAccepted(t *testing.T) {
	finished := time.Date(2026, 12, 19, 11, 0, 0, 0, time.UTC)
	sp := newScriptedPlatoon(t, "", nil,
		[]scriptedResponse{
			resp(http.StatusOK, TaskSnapshot{ID: "pt_1", Status: "accepted"}),
			resp(http.StatusOK, TaskSnapshot{ID: "pt_1", Status: "running"}),
			resp(http.StatusOK, TaskSnapshot{ID: "pt_1", Status: "delivered"}),
			resp(http.StatusOK, TaskSnapshot{
				ID: "pt_1", Status: "succeeded", UpdatedAt: &finished,
				Result: &Result{
					Summary:    "done",
					Output:     []byte(`{"ok":true}`),
					Usage:      domain.Usage{PromptTokens: 4, CompletionTokens: 5, TotalTokens: 9},
					FinishedAt: &finished,
					Artifacts: []domain.ArtifactRef{
						{Kind: "url", URI: "javascript:alert(1)"},
						{Kind: "diff", URI: "https://example.test/diff.patch"},
					},
				},
			}),
		},
		nil,
	)
	client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	var slept []time.Duration
	adapter := NewAdapter(client, AdapterOptions{
		Clock: fixedClock{at: finished.Add(time.Minute)},
		Poll: PollOptions{
			InitialDelay: 10 * time.Millisecond,
			MaxDelay:     80 * time.Millisecond,
			Multiplier:   2,
			Jitter:       0,
			Sleep:        fixedSleep(&slept),
		},
	})

	out, err := adapter.Wait(context.Background(), "pt_1")
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if out.Polls != 4 || out.TaskID != "pt_1" {
		t.Fatalf("outcome polls=%d id=%s", out.Polls, out.TaskID)
	}
	// delivered must not terminate polling: the fourth GET is the succeeded one.
	submits, gets, cancels := sp.counts()
	if submits != 0 || gets != 4 || cancels != 0 {
		t.Fatalf("calls submit=%d get=%d cancel=%d", submits, gets, cancels)
	}
	if !out.Mapping.Terminal || !out.Mapping.Accepted || !out.Mapping.Delivered {
		t.Fatalf("mapping = %+v", out.Mapping)
	}
	if out.Error != nil {
		t.Fatalf("unexpected error: %+v", out.Error)
	}
	if out.Result == nil {
		t.Fatal("missing result")
	}
	if out.Result.Status != domain.ResultSucceeded || out.Result.Summary != "done" ||
		string(out.Result.Output) != `{"ok":true}` || out.Result.Usage.TotalTokens != 9 {
		t.Fatalf("result = %+v", out.Result)
	}
	if len(out.Result.Artifacts) != 1 || out.Result.Artifacts[0].URI != "https://example.test/diff.patch" ||
		out.Result.Artifacts[0].Metadata["unverified"] != "true" {
		t.Fatalf("artifacts = %+v", out.Result.Artifacts)
	}
	if !out.Result.FinishedAt.Equal(finished) {
		t.Fatalf("finished_at = %v, want %v", out.Result.FinishedAt, finished)
	}
	wantDelays := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond}
	if len(slept) != len(wantDelays) {
		t.Fatalf("sleeps = %v, want %v", slept, wantDelays)
	}
	for i := range wantDelays {
		if slept[i] != wantDelays[i] {
			t.Fatalf("sleep[%d] = %v, want %v", i, slept[i], wantDelays[i])
		}
	}
}

func TestAdapterWaitRetriesTransientErrorsAndStopsOnClientError(t *testing.T) {
	sp := newScriptedPlatoon(t, "", nil,
		[]scriptedResponse{
			resp(http.StatusInternalServerError, map[string]any{
				"error": map[string]any{"code": "unavailable", "message": "down", "retryable": true},
			}),
			resp(http.StatusTooManyRequests, map[string]any{
				"error": map[string]any{"code": "rate_limited", "message": "slow down", "retryable": true},
			}),
			resp(http.StatusOK, TaskSnapshot{
				ID: "pt_2", Status: "succeeded",
				Result: &Result{Summary: "recovered"},
			}),
		},
		nil,
	)
	client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	var slept []time.Duration
	adapter := NewAdapter(client, AdapterOptions{
		Poll: PollOptions{
			InitialDelay: 5 * time.Millisecond, MaxDelay: time.Second,
			Multiplier: 2, Jitter: 0, Sleep: fixedSleep(&slept),
		},
	})
	out, err := adapter.Wait(context.Background(), "pt_2")
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if out.Polls != 3 || out.Result == nil || out.Result.Summary != "recovered" {
		t.Fatalf("outcome = %+v", out)
	}
	if len(slept) != 2 {
		t.Fatalf("sleeps = %v, want 2", slept)
	}
	if _, gets, _ := sp.counts(); gets != 3 {
		t.Fatalf("get calls = %d", gets)
	}

	// A 400 is deterministic: Wait must stop after one GET and retry nothing.
	bad := newScriptedPlatoon(t, "", nil,
		[]scriptedResponse{
			resp(http.StatusBadRequest, map[string]any{
				"error": map[string]any{"code": "invalid_request", "message": "bad", "retryable": false},
			}),
			resp(http.StatusOK, TaskSnapshot{ID: "pt_bad", Status: "succeeded"}),
		},
		nil,
	)
	badClient, err := New(Options{BaseURL: bad.server.URL, HTTPClient: bad.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	var badSleeps []time.Duration
	badAdapter := NewAdapter(badClient, AdapterOptions{
		Poll: PollOptions{InitialDelay: time.Millisecond, Jitter: 0, Sleep: fixedSleep(&badSleeps)},
	})
	if _, err := badAdapter.Wait(context.Background(), "pt_bad"); err == nil {
		t.Fatal("Wait expected non-retryable error")
	} else if IsRetryable(err) {
		t.Fatalf("400 error classified retryable: %v", err)
	}
	if _, gets, _ := bad.counts(); gets != 1 || len(badSleeps) != 0 {
		t.Fatalf("non-retryable calls get=%d sleeps=%v", gets, badSleeps)
	}

	// Unknown platoon statuses are never guessed into a terminal state.
	weird := newScriptedPlatoon(t, "", nil,
		[]scriptedResponse{resp(http.StatusOK, TaskSnapshot{ID: "pt_w", Status: "mystery"})}, nil,
	)
	weirdClient, err := New(Options{BaseURL: weird.server.URL, HTTPClient: weird.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	weirdAdapter := NewAdapter(weirdClient, AdapterOptions{
		Poll: PollOptions{InitialDelay: time.Millisecond, Jitter: 0, Sleep: fixedSleep(nil)},
	})
	if _, err := weirdAdapter.Wait(context.Background(), "pt_w"); err == nil || !strings.Contains(err.Error(), "unknown platoon status") {
		t.Fatalf("unknown status err = %v", err)
	}
	if _, gets, _ := weird.counts(); gets != 1 {
		t.Fatalf("unknown status should not retry, gets=%d", gets)
	}

	// MaxPolls bounds a stubborn non-terminal task.
	stubborn := newScriptedPlatoon(t, "", nil,
		[]scriptedResponse{resp(http.StatusOK, TaskSnapshot{ID: "pt_s", Status: "running"})}, nil,
	)
	stubbornClient, err := New(Options{BaseURL: stubborn.server.URL, HTTPClient: stubborn.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	stubbornAdapter := NewAdapter(stubbornClient, AdapterOptions{
		Poll: PollOptions{InitialDelay: time.Millisecond, Jitter: 0, MaxPolls: 2, Sleep: fixedSleep(nil)},
	})
	if _, err := stubbornAdapter.Wait(context.Background(), "pt_s"); err == nil || !strings.Contains(err.Error(), "poll budget") {
		t.Fatalf("max polls err = %v", err)
	}
	if _, gets, _ := stubborn.counts(); gets != 2 {
		t.Fatalf("max polls gets = %d, want 2", gets)
	}
}

func TestAdapterCancelUnsupportedAndCancelAndWait(t *testing.T) {
	sp := newScriptedPlatoon(t, "", nil,
		[]scriptedResponse{
			resp(http.StatusOK, TaskSnapshot{ID: "pt_1", Status: "running"}),
			resp(http.StatusOK, TaskSnapshot{ID: "pt_1", Status: "cancelled"}),
		},
		[]scriptedResponse{resp(http.StatusMethodNotAllowed, map[string]any{
			"error": map[string]any{"code": "cancel_unsupported", "message": "no cancel endpoint", "retryable": false},
		})},
	)
	client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	adapter := NewAdapter(client, AdapterOptions{
		Poll: PollOptions{InitialDelay: time.Millisecond, Jitter: 0, Sleep: fixedSleep(nil)},
	})
	ctx := context.Background()

	co, err := adapter.CancelTask(ctx, "pt_1")
	if err != nil {
		t.Fatalf("CancelTask: %v", err)
	}
	if !co.Unsupported || co.Marker != CodeCancelUnsupported || co.Detail == "" {
		t.Fatalf("cancel outcome = %+v", co)
	}
	if err := adapter.Cancel(ctx, domain.Attempt{ID: "att_1", RuntimeSessionID: "pt_1"}); err == nil || !errors.Is(err, ErrCancelUnsupported) {
		t.Fatalf("Cancel error = %v", err)
	}
	if err := adapter.Cancel(ctx, domain.Attempt{ID: "att_2"}); err != nil {
		t.Fatalf("Cancel without platoon id = %v", err)
	}

	out, unsupported, err := adapter.CancelAndWait(ctx, "pt_1")
	if err != nil {
		t.Fatalf("CancelAndWait: %v", err)
	}
	if !unsupported {
		t.Fatal("CancelAndWait should report cancel_unsupported")
	}
	if !out.Mapping.Terminal || out.Mapping.TaskState != domain.TaskCancelled || out.Mapping.AttemptState != domain.AttemptCancelled {
		t.Fatalf("outcome mapping = %+v", out.Mapping)
	}
	if out.Error == nil || out.Error.Code != CodePlatoonCancelled || out.Error.Retryable {
		t.Fatalf("cancel error = %+v", out.Error)
	}
	if out.Result == nil || out.Result.Status != domain.ResultCancelled {
		t.Fatalf("cancel result = %+v", out.Result)
	}
	if _, gets, cancels := sp.counts(); gets != 2 || cancels != 3 {
		t.Fatalf("calls get=%d cancel=%d", gets, cancels)
	}

	// Supported cancel path: terminal snapshot is returned without polling.
	okPlatoon := newScriptedPlatoon(t, "", nil, nil,
		[]scriptedResponse{resp(http.StatusOK, TaskSnapshot{ID: "pt_ok", Status: "cancelled"})},
	)
	okClient, err := New(Options{BaseURL: okPlatoon.server.URL, HTTPClient: okPlatoon.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	okAdapter := NewAdapter(okClient, AdapterOptions{
		Poll: PollOptions{InitialDelay: time.Millisecond, Jitter: 0, Sleep: fixedSleep(nil)},
	})
	out, unsupported, err = okAdapter.CancelAndWait(ctx, "pt_ok")
	if err != nil {
		t.Fatalf("CancelAndWait supported: %v", err)
	}
	if unsupported || !out.Mapping.Terminal || out.TaskID != "pt_ok" {
		t.Fatalf("supported cancel outcome = %+v unsupported=%v", out, unsupported)
	}
	if _, gets, _ := okPlatoon.counts(); gets != 0 {
		t.Fatalf("terminal cancel should not poll, gets=%d", gets)
	}
}

func TestAdapterDispatchReconcileAndIdempotentSubmit(t *testing.T) {
	finished := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	sp := newScriptedPlatoon(t, "",
		[]scriptedResponse{resp(http.StatusAccepted, TaskSnapshot{ID: "pt_1", Status: "accepted"})},
		[]scriptedResponse{
			resp(http.StatusOK, TaskSnapshot{ID: "pt_1", Status: "running"}),
			resp(http.StatusOK, TaskSnapshot{ID: "pt_1", Status: "delivered"}),
			resp(http.StatusOK, TaskSnapshot{
				ID: "pt_1", Status: "succeeded", UpdatedAt: &finished,
				Result: &Result{
					Summary: "fixed",
					Usage:   domain.Usage{PromptTokens: 3, CompletionTokens: 2, TotalTokens: 5},
				},
			}),
		},
		nil,
	)
	client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	clock := fixedClock{at: time.Date(2026, 12, 19, 11, 59, 0, 0, time.UTC)}
	adapter := NewAdapter(client, AdapterOptions{
		Clock: clock,
		Poll:  PollOptions{InitialDelay: time.Millisecond, Jitter: 0, Sleep: fixedSleep(nil)},
	})
	ctx := context.Background()
	task := domain.Task{ID: "tsk_1", Goal: "fix", Acceptance: "tests pass"}
	attempt := domain.Attempt{
		ID: "att_1", TaskID: "tsk_1", Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching,
	}

	attempt, err = adapter.Dispatch(ctx, task, domain.Node{ID: "node-a"}, attempt)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if attempt.RuntimeSessionID != "pt_1" || attempt.State != domain.AttemptDispatching {
		t.Fatalf("dispatched attempt = %+v", attempt)
	}

	attempt, err = adapter.Reconcile(ctx, task, attempt)
	if err != nil {
		t.Fatalf("Reconcile running: %v", err)
	}
	if attempt.State != domain.AttemptRunning || attempt.StartedAt == nil || !attempt.StartedAt.Equal(clock.at) {
		t.Fatalf("running attempt = %+v", attempt)
	}
	if attempt.Result != nil || attempt.Error != nil {
		t.Fatalf("running attempt should have no result/error: %+v", attempt)
	}

	attempt, err = adapter.Reconcile(ctx, task, attempt)
	if err != nil {
		t.Fatalf("Reconcile delivered: %v", err)
	}
	if attempt.State != domain.AttemptRunning || attempt.Result != nil || attempt.Error != nil {
		t.Fatalf("delivered attempt must stay non-terminal: %+v", attempt)
	}

	attempt, err = adapter.Reconcile(ctx, task, attempt)
	if err != nil {
		t.Fatalf("Reconcile succeeded: %v", err)
	}
	if attempt.State != domain.AttemptSucceeded || attempt.Error != nil || attempt.Result == nil {
		t.Fatalf("succeeded attempt = %+v", attempt)
	}
	if attempt.Result.Summary != "fixed" || attempt.Usage.TotalTokens != 5 ||
		attempt.FinishedAt == nil || !attempt.FinishedAt.Equal(finished) {
		t.Fatalf("succeeded attempt fields = %+v result=%+v", attempt, attempt.Result)
	}

	// A second Dispatch with the persisted platoon reference must reconcile,
	// never POST /tasks again.
	attempt, err = adapter.Dispatch(ctx, task, domain.Node{ID: "node-a"}, attempt)
	if err != nil {
		t.Fatalf("second Dispatch: %v", err)
	}
	submits, gets, _ := sp.counts()
	if submits != 1 || gets != 4 {
		t.Fatalf("calls submit=%d get=%d, want 1/4", submits, gets)
	}
}

func TestAdapterReconcileFailureAndCancelled(t *testing.T) {
	ctx := context.Background()

	t.Run("failed maps error and result", func(t *testing.T) {
		finished := time.Date(2026, 12, 19, 13, 0, 0, 0, time.UTC)
		sp := newScriptedPlatoon(t, "", nil,
			[]scriptedResponse{resp(http.StatusOK, TaskSnapshot{
				ID: "pt_f", Status: "failed", UpdatedAt: &finished,
				Result: &Result{Usage: domain.Usage{TotalTokens: 7}},
				Error:  &SnapshotError{Code: "qa_rejected", Message: "acceptance rejected", Retryable: true},
			})},
			nil,
		)
		client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
		if err != nil {
			t.Fatal(err)
		}
		adapter := NewAdapter(client, AdapterOptions{Clock: fixedClock{at: finished}})
		attempt, err := adapter.Reconcile(ctx, domain.Task{}, domain.Attempt{
			ID: "att_f", RuntimeSessionID: "pt_f", State: domain.AttemptRunning,
		})
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if attempt.State != domain.AttemptFailed {
			t.Fatalf("state = %s", attempt.State)
		}
		if attempt.Error == nil || attempt.Error.Code != "qa_rejected" || attempt.Error.Message != "acceptance rejected" || !attempt.Error.Retryable {
			t.Fatalf("error = %+v", attempt.Error)
		}
		if attempt.Result == nil || attempt.Result.Status != domain.ResultFailed ||
			attempt.Result.Summary != "acceptance rejected" || attempt.Result.Usage.TotalTokens != 7 {
			t.Fatalf("result = %+v", attempt.Result)
		}
		if attempt.FinishedAt == nil || !attempt.FinishedAt.Equal(finished) {
			t.Fatalf("finished_at = %v", attempt.FinishedAt)
		}
	})

	t.Run("cancelled maps error and result", func(t *testing.T) {
		sp := newScriptedPlatoon(t, "", nil,
			[]scriptedResponse{resp(http.StatusOK, TaskSnapshot{
				ID: "pt_c", Status: "cancelled",
				Error: &SnapshotError{Code: "operator_cancelled", Message: "stopped by operator"},
			})},
			nil,
		)
		client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
		if err != nil {
			t.Fatal(err)
		}
		adapter := NewAdapter(client, AdapterOptions{})
		attempt, err := adapter.Reconcile(ctx, domain.Task{}, domain.Attempt{
			ID: "att_c", RuntimeSessionID: "pt_c", State: domain.AttemptDispatching,
		})
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if attempt.State != domain.AttemptCancelled || attempt.Error == nil ||
			attempt.Error.Code != "operator_cancelled" || attempt.Error.Retryable {
			t.Fatalf("attempt = %+v error=%+v", attempt, attempt.Error)
		}
		if attempt.Result == nil || attempt.Result.Status != domain.ResultCancelled || attempt.Result.Summary != "stopped by operator" {
			t.Fatalf("result = %+v", attempt.Result)
		}
	})
}

func TestAdapterValidationErrors(t *testing.T) {
	ctx := context.Background()
	if _, err := NewAdapter(nil, AdapterOptions{}).Submit(ctx, domain.Task{ID: "tsk", Goal: "g"}); err == nil {
		t.Fatal("nil client Submit expected error")
	}
	if _, err := NewAdapter(nil, AdapterOptions{}).Wait(ctx, "pt_1"); err == nil {
		t.Fatal("nil client Wait expected error")
	}
	if _, err := NewAdapter(nil, AdapterOptions{}).CancelTask(ctx, "pt_1"); err == nil {
		t.Fatal("nil client CancelTask expected error")
	}

	sp := newScriptedPlatoon(t, "", []scriptedResponse{resp(http.StatusAccepted, TaskSnapshot{ID: "pt_1", Status: "accepted"})}, nil, nil)
	client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	adapter := NewAdapter(client, AdapterOptions{})
	if _, err := adapter.Submit(ctx, domain.Task{ID: "tsk", Goal: "  "}); err == nil || !strings.Contains(err.Error(), "empty goal") {
		t.Fatalf("empty goal err = %v", err)
	}
	if _, err := adapter.Poll(ctx, " "); err == nil {
		t.Fatal("empty poll id expected error")
	}
	if _, err := adapter.Wait(ctx, ""); err == nil {
		t.Fatal("empty wait id expected error")
	}
	if _, err := adapter.Reconcile(ctx, domain.Task{}, domain.Attempt{ID: "att_1"}); err == nil {
		t.Fatal("reconcile without platoon id expected error")
	}
	if _, _, err := adapter.CancelAndWait(ctx, " "); err == nil {
		t.Fatal("empty cancel id expected error")
	}
	if submits, gets, cancels := sp.counts(); submits != 0 || gets != 0 || cancels != 0 {
		t.Fatalf("validation calls reached server: %d/%d/%d", submits, gets, cancels)
	}
}
