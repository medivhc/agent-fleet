package platoon

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

type dispatcherFixture struct {
	db   *store.DB
	res  *results.Service
	node domain.Node
	cl   domain.Claim
}

func newDispatcherFixture(t *testing.T, taskID domain.TaskID) dispatcherFixture {
	t.Helper()
	ctx := context.Background()
	db := testutil.NewDB(t)
	res := results.New(results.Deps{
		Store: db, BaseBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond, Jitter: 0,
	})
	node := testutil.Node("node-a")
	if err := db.UpsertNode(ctx, node); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	task := domain.Task{
		ID: taskID, RootID: taskID, Issuer: "ci", Source: "api",
		Goal: "fix login", Acceptance: "tests pass", MaxAttempts: 2,
		ResultFormat: "text", Aggregation: "none",
		Metadata: map[string]string{}, CreatedAt: now, UpdatedAt: now,
	}
	if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	attempt := domain.Attempt{
		ID: domain.AttemptID("att_" + string(taskID)), TaskID: taskID, Number: 1,
		NodeID: node.ID, State: domain.AttemptDispatching,
		IdempotencyKey: string(taskID) + ":1", CreatedAt: now, UpdatedAt: now,
	}
	cl, err := db.ClaimTask(ctx, taskID, node.ID, attempt, "test", time.Minute, nil, now)
	if err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	return dispatcherFixture{db: db, res: res, node: node, cl: cl}
}

func newDispatcherUnderTest(t *testing.T, sp *scriptedPlatoon, token string, fx dispatcherFixture) *Dispatcher {
	t.Helper()
	client, err := New(Options{BaseURL: sp.server.URL, Token: token, HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	adapter := NewAdapter(client, AdapterOptions{
		DefaultTo: "agent-qa",
		Poll: PollOptions{
			InitialDelay: time.Millisecond,
			MaxDelay:     2 * time.Millisecond,
			Multiplier:   2,
			Jitter:       0,
		},
	})
	return NewDispatcher(adapter, DispatcherOptions{Store: fx.db, Results: fx.res})
}

func TestDispatcherDispatchPersistsAndSettles(t *testing.T) {
	finished := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	sp := newScriptedPlatoon(t, "platoon-secret",
		[]scriptedResponse{resp(http.StatusAccepted, TaskSnapshot{ID: "pt_1", Status: "accepted"})},
		[]scriptedResponse{
			resp(http.StatusOK, TaskSnapshot{ID: "pt_1", Status: "running"}),
			resp(http.StatusOK, TaskSnapshot{ID: "pt_1", Status: "delivered"}),
			resp(http.StatusOK, TaskSnapshot{
				ID: "pt_1", Status: "succeeded", UpdatedAt: &finished,
				Result: &Result{
					Summary: "done by platoon",
					Usage:   domain.Usage{PromptTokens: 3, CompletionTokens: 4, TotalTokens: 7},
				},
			}),
		},
		nil,
	)
	fx := newDispatcherFixture(t, "tsk_dispatch_ok")
	d := newDispatcherUnderTest(t, sp, "platoon-secret", fx)

	out, err := d.Dispatch(context.Background(), fx.cl.Task, fx.node, fx.cl.Attempt)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if out.State != domain.AttemptSucceeded || out.RuntimeSessionID != "pt_1" {
		t.Fatalf("attempt outcome = %+v", out)
	}
	task, err := fx.db.GetTask(context.Background(), fx.cl.Task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if task.State != domain.TaskSucceeded || task.RuntimeSessionID != "pt_1" ||
		task.Result == nil || task.Result.Summary != "done by platoon" ||
		task.Result.Usage.TotalTokens != 7 {
		t.Fatalf("task = %+v result=%+v", task, task.Result)
	}
	attempts, err := fx.db.ListAttempts(context.Background(), fx.cl.Task.ID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("attempts = %+v err=%v", attempts, err)
	}
	if attempts[0].State != domain.AttemptSucceeded || attempts[0].RuntimeSessionID != "pt_1" {
		t.Fatalf("attempt = %+v", attempts[0])
	}
	events, _, err := fx.db.ListTaskEvents(context.Background(), fx.cl.Task.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var types []string
	for _, ev := range events {
		types = append(types, ev.Type)
	}
	want := []string{domain.EventTaskCreated, domain.EventTaskRouted, domain.EventTaskDispatched,
		domain.EventTaskRunning, domain.EventTaskSucceeded}
	j := 0
	for _, typ := range types {
		if j < len(want) && typ == want[j] {
			j++
		}
	}
	if j != len(want) {
		t.Fatalf("events = %v, want ordered subsequence %v", types, want)
	}
	submits, gets, cancels := sp.counts()
	if submits != 1 || gets != 3 || cancels != 0 {
		t.Fatalf("calls submit=%d get=%d cancel=%d", submits, gets, cancels)
	}
	sp.mu.Lock()
	defer sp.mu.Unlock()
	if len(sp.submitReqs) != 1 || sp.submitReqs[0].Goal != "fix login" ||
		sp.submitReqs[0].Acceptance != "tests pass" || sp.submitReqs[0].To != "agent-qa" {
		t.Fatalf("submit requests = %+v", sp.submitReqs)
	}
	for _, h := range sp.authHeaders {
		if h != "Bearer platoon-secret" {
			t.Fatalf("auth header = %q", h)
		}
	}
}

func TestDispatcherCancelUnsupportedRecordsMarker(t *testing.T) {
	sp := newScriptedPlatoon(t, "",
		[]scriptedResponse{resp(http.StatusAccepted, TaskSnapshot{ID: "pt_2", Status: "accepted"})},
		[]scriptedResponse{resp(http.StatusOK, TaskSnapshot{ID: "pt_2", Status: "accepted"})},
		[]scriptedResponse{resp(http.StatusMethodNotAllowed, map[string]any{
			"error": map[string]any{"code": "cancel_unsupported", "message": "no cancel", "retryable": false},
		})},
	)
	fx := newDispatcherFixture(t, "tsk_cancel_unsupported")
	d := newDispatcherUnderTest(t, sp, "", fx)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := d.Dispatch(ctx, fx.cl.Task, fx.node, fx.cl.Attempt)
		done <- err
	}()
	var active domain.Attempt
	testutil.Eventually(t, 2*time.Second, func() bool {
		attempts, err := fx.db.ListAttempts(context.Background(), fx.cl.Task.ID)
		if err != nil || len(attempts) == 0 {
			return false
		}
		active = attempts[0]
		return active.RuntimeSessionID == "pt_2"
	})
	if err := d.Cancel(context.Background(), active); !errors.Is(err, ErrCancelUnsupported) {
		t.Fatalf("Cancel err = %v, want ErrCancelUnsupported", err)
	}
	testutil.Eventually(t, 2*time.Second, func() bool {
		events, _, err := fx.db.ListTaskEvents(context.Background(), fx.cl.Task.ID, 0, 100)
		if err != nil {
			return false
		}
		for _, ev := range events {
			if ev.Type != domain.EventTaskProgress {
				continue
			}
			var payload map[string]any
			if json.Unmarshal(ev.Payload, &payload) == nil && payload["kind"] == "cancel_unsupported" &&
				payload["marker"] == CodeCancelUnsupported {
				return true
			}
		}
		return false
	})
	if _, err := fx.db.CancelTask(context.Background(), fx.cl.Task.ID, "api"); err != nil {
		t.Fatalf("CancelTask: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Dispatch after cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Dispatch did not stop after task cancellation")
	}
}

func TestDispatcherReconcileAfterRestart(t *testing.T) {
	sp := newScriptedPlatoon(t, "", nil,
		[]scriptedResponse{resp(http.StatusOK, TaskSnapshot{
			ID: "pt_9", Status: "succeeded",
			Result: &Result{Summary: "reconciled"},
		})},
		nil,
	)
	fx := newDispatcherFixture(t, "tsk_reconcile")
	ctx := context.Background()
	attempt := fx.cl.Attempt
	attempt.RuntimeSessionID = "pt_9"
	if err := fx.db.UpdateAttempt(ctx, attempt, domain.AttemptDispatching); err != nil {
		t.Fatalf("persist session ref: %v", err)
	}
	d := newDispatcherUnderTest(t, sp, "", fx)
	if _, err := d.Reconcile(ctx, fx.cl.Task, attempt); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	task, err := fx.db.GetTask(ctx, fx.cl.Task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if task.State != domain.TaskSucceeded || task.Result == nil || task.Result.Summary != "reconciled" {
		t.Fatalf("task after reconcile = %+v result=%+v", task, task.Result)
	}
	submits, gets, cancels := sp.counts()
	if submits != 0 || gets != 1 || cancels != 0 {
		t.Fatalf("calls submit=%d get=%d cancel=%d", submits, gets, cancels)
	}
}

func TestDispatcherSubmitRejectionIsTerminal(t *testing.T) {
	sp := newScriptedPlatoon(t, "",
		[]scriptedResponse{resp(http.StatusBadRequest, map[string]any{
			"error": map[string]any{"code": "invalid_request", "message": "goal too large", "retryable": false},
		})},
		nil, nil,
	)
	fx := newDispatcherFixture(t, "tsk_submit_reject")
	d := newDispatcherUnderTest(t, sp, "", fx)
	if _, err := d.Dispatch(context.Background(), fx.cl.Task, fx.node, fx.cl.Attempt); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	task, err := fx.db.GetTask(context.Background(), fx.cl.Task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if task.State != domain.TaskFailed || task.LastError == nil ||
		task.LastError.Code != "invalid_request" || task.LastError.Retryable {
		t.Fatalf("task after rejected submit = %+v last_error=%+v", task, task.LastError)
	}
}

// TestDispatcherPersistsPlatoonArtifacts covers W-30 for the platoon executor:
// declared references in a platoon snapshot are sanitized by the adapter and
// then persisted by the shared results service, exactly like agent-runtime.
func TestDispatcherPersistsPlatoonArtifacts(t *testing.T) {
	finished := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	sp := newScriptedPlatoon(t, "",
		[]scriptedResponse{resp(http.StatusAccepted, TaskSnapshot{ID: "pt_art", Status: "accepted"})},
		[]scriptedResponse{
			resp(http.StatusOK, TaskSnapshot{
				ID: "pt_art", Status: "succeeded", UpdatedAt: &finished,
				Result: &Result{
					Summary: "platoon done",
					Artifacts: []domain.ArtifactRef{
						{Kind: "file", URI: "file:///tmp/platoon/out.json", SHA256: "feed", Size: 5},
						{Kind: "evil", URI: "ftp://example.com/skip"},
					},
				},
			}),
		},
		nil,
	)
	fx := newDispatcherFixture(t, "tsk_platoon_art")
	d := newDispatcherUnderTest(t, sp, "", fx)

	out, err := d.Dispatch(context.Background(), fx.cl.Task, fx.node, fx.cl.Attempt)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if out.State != domain.AttemptSucceeded {
		t.Fatalf("attempt = %+v", out)
	}

	recs, err := fx.db.ListArtifacts(context.Background(), fx.cl.Task.ID)
	if err != nil {
		t.Fatalf("ListArtifacts: %v", err)
	}
	if len(recs) != 1 {
		t.Fatalf("persisted artifacts = %d, want 1 (ftp dropped): %+v", len(recs), recs)
	}
	rec := recs[0]
	if rec.URI != "file:///tmp/platoon/out.json" || rec.SHA256 != "feed" || rec.Size != 5 {
		t.Fatalf("artifact = %+v", rec)
	}
	if rec.AttemptID == nil || *rec.AttemptID != fx.cl.Attempt.ID {
		t.Fatalf("attempt id = %v, want %s", rec.AttemptID, fx.cl.Attempt.ID)
	}
	if rec.Verified || rec.Metadata["unverified"] != "true" {
		t.Fatalf("artifact must be unverified: %+v", rec)
	}
}
