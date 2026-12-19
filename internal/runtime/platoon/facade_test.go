package platoon

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestFleetSnapshotMapsOnlyTaskStatusResultError(t *testing.T) {
	now := time.Date(2026, 12, 19, 14, 0, 0, 0, time.UTC)
	finished := now.Add(-time.Minute)
	node := domain.NodeID("node-a")
	task := domain.Task{
		ID:               "tsk_1",
		RootID:           "tsk_1",
		Issuer:           "platoon",
		Source:           "platoon",
		Goal:             "secret goal",
		Acceptance:       "secret acceptance",
		State:            domain.TaskSucceeded,
		AssignedNode:     &node,
		RuntimeSessionID: "ses_secret",
		RuntimeTurnID:    "trn_secret",
		LeaseOwner:       "worker-1",
		Metadata:         map[string]string{"internal": "hidden"},
		UpdatedAt:        now,
		Result: &domain.TaskResult{
			Status:     domain.ResultSucceeded,
			Summary:    "done",
			Output:     []byte(`{"ok":true}`),
			Usage:      domain.Usage{PromptTokens: 8, CompletionTokens: 2, TotalTokens: 10},
			FinishedAt: finished,
			Runtime: &domain.RuntimeRef{
				NodeID: "node-a", SessionID: "ses_1", TurnID: "trn_1",
			},
			Children: []domain.ChildResult{{TaskID: "tsk_child", Status: domain.TaskSucceeded}},
		},
	}

	snap := FleetSnapshot(task)
	if snap.ID != "tsk_1" || snap.Status != string(domain.PlatoonSucceeded) {
		t.Fatalf("snapshot = %+v", snap)
	}
	if snap.UpdatedAt == nil || !snap.UpdatedAt.Equal(now) {
		t.Fatalf("updated_at = %v", snap.UpdatedAt)
	}
	if snap.Result == nil || snap.Result.Status != domain.ResultSucceeded || snap.Result.Summary != "done" ||
		string(snap.Result.Output) != `{"ok":true}` || snap.Result.Usage.TotalTokens != 10 {
		t.Fatalf("result = %+v", snap.Result)
	}
	if snap.Result.FinishedAt == nil || !snap.Result.FinishedAt.Equal(finished) {
		t.Fatalf("finished_at = %v", snap.Result.FinishedAt)
	}
	if snap.Error != nil {
		t.Fatalf("unexpected error = %+v", snap.Error)
	}

	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	body := string(raw)
	for _, forbidden := range []string{
		`"attempts"`, `"node_id"`, `"assigned_node"`, `"runtime`, `"session`, `"turn`,
		`"lease`, `"metadata"`, `"goal"`, `"acceptance"`, `"children"`, `"source"`, `"issuer"`,
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("snapshot JSON leaked %s: %s", forbidden, body)
		}
	}
}

func TestFleetSnapshotStatesAndFallbackErrors(t *testing.T) {
	cases := []struct {
		state  domain.TaskState
		status domain.PlatoonStatus
	}{
		{domain.TaskQueued, domain.PlatoonAccepted},
		{domain.TaskScheduled, domain.PlatoonAccepted},
		{domain.TaskDispatching, domain.PlatoonAccepted},
		{domain.TaskRetryWait, domain.PlatoonAccepted},
		{domain.TaskRunning, domain.PlatoonRunning},
		{domain.TaskAggregating, domain.PlatoonRunning},
		{domain.TaskSucceeded, domain.PlatoonSucceeded},
		{domain.TaskFailed, domain.PlatoonFailed},
		{domain.TaskAwaitingHuman, domain.PlatoonFailed},
		{domain.TaskCancelled, domain.PlatoonCancelled},
	}
	for _, tc := range cases {
		snap := FleetSnapshot(domain.Task{ID: "tsk", State: tc.state, UpdatedAt: time.Unix(1, 0).UTC()})
		if snap.Status != string(tc.status) {
			t.Fatalf("state %s -> status %s, want %s", tc.state, snap.Status, tc.status)
		}
	}

	failed := FleetSnapshot(domain.Task{
		ID: "tsk_f", State: domain.TaskFailed, StateReason: "tests_failed",
		LastError: &domain.TaskError{Code: "tests_failed", Message: "unit tests failed", Retryable: true},
	})
	if failed.Status != string(domain.PlatoonFailed) || failed.Error == nil ||
		failed.Error.Code != "tests_failed" || failed.Error.Message != "unit tests failed" || !failed.Error.Retryable {
		t.Fatalf("failed snapshot = %+v error=%+v", failed, failed.Error)
	}

	awaiting := FleetSnapshot(domain.Task{ID: "tsk_h", State: domain.TaskAwaitingHuman})
	if awaiting.Status != string(domain.PlatoonFailed) || awaiting.Error == nil ||
		awaiting.Error.Code != "awaiting_human" || awaiting.Error.Retryable {
		t.Fatalf("awaiting snapshot = %+v error=%+v", awaiting, awaiting.Error)
	}

	cancelled := FleetSnapshot(domain.Task{ID: "tsk_c", State: domain.TaskCancelled})
	if cancelled.Status != string(domain.PlatoonCancelled) || cancelled.Error != nil {
		t.Fatalf("cancelled snapshot = %+v error=%+v", cancelled, cancelled.Error)
	}
}
