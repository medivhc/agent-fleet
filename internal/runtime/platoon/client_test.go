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

func TestClientSubmitGetAndCancel(t *testing.T) {
	finished := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	sp := newScriptedPlatoon(t, "platoon-token",
		[]scriptedResponse{resp(http.StatusAccepted, TaskSnapshot{ID: "pt_1", Status: "accepted"})},
		[]scriptedResponse{resp(http.StatusOK, map[string]any{
			"task": TaskSnapshot{
				ID:        "pt_1",
				Status:    "succeeded",
				UpdatedAt: &finished,
				Result: &Result{
					Status:     domain.ResultSucceeded,
					Summary:    "fixed the login bug",
					Output:     []byte(`{"ok":true}`),
					Artifacts:  []domain.ArtifactRef{{Kind: "diff", URI: "https://example.test/diff.patch"}},
					Usage:      domain.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15, CostUSD: 0.02},
					FinishedAt: &finished,
				},
			},
		})},
		[]scriptedResponse{resp(http.StatusAccepted, TaskSnapshot{ID: "pt_1", Status: "cancelled"})},
	)
	client, err := New(Options{BaseURL: sp.server.URL, Token: "platoon-token", HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	submitted, err := client.SubmitTask(ctx, SubmitRequest{
		Goal: "fix the login bug", Acceptance: "unit tests pass", To: "agent-qa",
	})
	if err != nil {
		t.Fatalf("SubmitTask: %v", err)
	}
	if submitted.ID != "pt_1" || submitted.Status != "accepted" {
		t.Fatalf("submitted = %+v", submitted)
	}
	sp.mu.Lock()
	if len(sp.submitReqs) != 1 {
		t.Fatalf("submit requests = %+v", sp.submitReqs)
	}
	if got := sp.submitReqs[0]; got.Goal != "fix the login bug" || got.Acceptance != "unit tests pass" || got.To != "agent-qa" {
		t.Fatalf("submit body = %+v", got)
	}
	if sp.authHeaders[0] != "Bearer platoon-token" {
		t.Fatalf("auth header = %q", sp.authHeaders[0])
	}
	sp.mu.Unlock()

	snap, err := client.GetTask(ctx, "pt_1")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if snap.ID != "pt_1" || snap.Status != "succeeded" || snap.Result == nil {
		t.Fatalf("snapshot = %+v", snap)
	}
	if snap.Result.Summary != "fixed the login bug" || string(snap.Result.Output) != `{"ok":true}` {
		t.Fatalf("result = %+v", snap.Result)
	}
	if snap.Result.Usage.TotalTokens != 15 || snap.Result.Usage.CostUSD != 0.02 {
		t.Fatalf("usage = %+v", snap.Result.Usage)
	}
	if snap.Result.FinishedAt == nil || !snap.Result.FinishedAt.Equal(finished) {
		t.Fatalf("finished_at = %v", snap.Result.FinishedAt)
	}
	if len(snap.Result.Artifacts) != 1 || snap.Result.Artifacts[0].URI != "https://example.test/diff.patch" {
		t.Fatalf("artifacts = %+v", snap.Result.Artifacts)
	}

	cancelled, err := client.CancelTask(ctx, "pt_1")
	if err != nil {
		t.Fatalf("CancelTask: %v", err)
	}
	if cancelled.ID != "pt_1" || cancelled.Status != "cancelled" {
		t.Fatalf("cancelled = %+v", cancelled)
	}
	sp.mu.Lock()
	if len(sp.getIDs) != 1 || sp.getIDs[0] != "pt_1" || len(sp.cancelIDs) != 1 || sp.cancelIDs[0] != "pt_1" {
		t.Fatalf("paths get=%v cancel=%v", sp.getIDs, sp.cancelIDs)
	}
	sp.mu.Unlock()
}

func TestClientCancelEmptyBodyIsCancelled(t *testing.T) {
	sp := newScriptedPlatoon(t, "", nil, nil,
		[]scriptedResponse{resp(http.StatusAccepted, "")},
	)
	client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := client.CancelTask(context.Background(), "pt_42")
	if err != nil {
		t.Fatalf("CancelTask: %v", err)
	}
	if snap.ID != "pt_42" || snap.Status != string(domain.PlatoonCancelled) {
		t.Fatalf("snapshot = %+v", snap)
	}
}

func TestClientErrorMappingAndCancelUnsupported(t *testing.T) {
	sp := newScriptedPlatoon(t, "",
		[]scriptedResponse{resp(http.StatusBadRequest, map[string]any{
			"error": map[string]any{"code": "invalid_request", "message": "goal required", "retryable": false},
		})},
		[]scriptedResponse{
			resp(http.StatusInternalServerError, map[string]any{
				"error": map[string]any{"code": "unavailable", "message": "temporarily down", "retryable": true},
			}),
			resp(http.StatusBadRequest, map[string]any{
				"error": map[string]any{"code": "invalid_request", "message": "bad id", "retryable": false},
			}),
		},
		[]scriptedResponse{
			resp(http.StatusMethodNotAllowed, map[string]any{
				"error": map[string]any{"code": "method_not_allowed", "message": "cancel not supported", "retryable": false},
			}),
			resp(http.StatusNotImplemented, map[string]any{
				"error": map[string]any{"code": "not_implemented", "message": "cancel not implemented", "retryable": false},
			}),
		},
	)
	client, err := New(Options{BaseURL: sp.server.URL, HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if _, err := client.SubmitTask(ctx, SubmitRequest{Goal: "g"}); err == nil {
		t.Fatal("SubmitTask expected error")
	} else {
		var he *HTTPError
		if !errors.As(err, &he) || he.Status != http.StatusBadRequest || he.Code != "invalid_request" || he.Retryable {
			t.Fatalf("submit error = %#v", err)
		}
		if IsRetryable(err) {
			t.Fatalf("400 must not be retryable")
		}
	}

	_, err = client.GetTask(ctx, "pt_1")
	var he *HTTPError
	if !errors.As(err, &he) || he.Status != 500 || he.Code != "unavailable" || !he.Retryable {
		t.Fatalf("500 error = %#v", err)
	}
	if !IsRetryable(err) {
		t.Fatalf("500 must be retryable")
	}

	_, err = client.GetTask(ctx, "pt_2")
	he = nil
	if !errors.As(err, &he) || he.Status != 400 || he.Retryable {
		t.Fatalf("400 get error = %#v", err)
	}
	if IsRetryable(err) {
		t.Fatalf("400 get must not be retryable")
	}

	for i := 0; i < 2; i++ {
		_, err = client.CancelTask(ctx, "pt_1")
		if err == nil {
			t.Fatal("CancelTask expected error")
		}
		if !CancelUnsupported(err) || !errors.Is(err, ErrCancelUnsupported) {
			t.Fatalf("cancel %d error = %#v (unsupported=%v)", i, err, CancelUnsupported(err))
		}
	}
	if IsRetryable(context.Canceled) {
		t.Fatal("context cancellation must not be retryable")
	}
}

func TestClientValidation(t *testing.T) {
	for _, raw := range []string{"", "not-a-url", "ftp://example.test", "http://"} {
		if _, err := New(Options{BaseURL: raw}); err == nil {
			t.Fatalf("New(%q) expected error", raw)
		}
	}
	sp := newScriptedPlatoon(t, "", nil, nil, nil)
	client, err := New(Options{BaseURL: sp.server.URL + "/", HTTPClient: sp.server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.SubmitTask(context.Background(), SubmitRequest{}); err == nil || !strings.Contains(err.Error(), "goal") {
		t.Fatalf("empty goal err = %v", err)
	}
	if _, err := client.GetTask(context.Background(), " "); err == nil {
		t.Fatal("empty get id expected error")
	}
	if _, err := client.CancelTask(context.Background(), ""); err == nil {
		t.Fatal("empty cancel id expected error")
	}
	if submits, gets, cancels := sp.counts(); submits != 0 || gets != 0 || cancels != 0 {
		t.Fatalf("validation errors reached server: %d/%d/%d", submits, gets, cancels)
	}
}
