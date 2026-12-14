package aggregate

import (
	"context"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestAggregateWinningAttemptAndUsage(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	finish := now.Add(time.Minute)
	first := domain.Attempt{
		ID: "att_1", Number: 1, NodeID: "node-a", State: domain.AttemptFailed,
		Usage: domain.Usage{PromptTokens: 10, TotalTokens: 10},
		Error: &domain.TaskError{Code: "provider_error", Message: "boom"},
	}
	second := domain.Attempt{
		ID: "att_2", Number: 2, NodeID: "node-b", State: domain.AttemptSucceeded,
		RuntimeSessionID: "ses_1", RuntimeTurnID: "turn_1", FinishedAt: &finish,
		Usage: domain.Usage{PromptTokens: 20, CompletionTokens: 5, TotalTokens: 25},
		Result: &domain.TaskResult{
			Status: domain.ResultSucceeded, Summary: "done", Output: []byte(`{"ok":true}`),
			Artifacts: []domain.ArtifactRef{{Kind: "file", URI: "file:///tmp/out"}},
		},
	}
	task := domain.Task{ID: "tsk_1", State: domain.TaskRunning, UpdatedAt: now}

	res, err := New().Aggregate(context.Background(), task, []domain.Attempt{first, second}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != domain.ResultSucceeded || res.Attempt != 2 || res.Summary != "done" {
		t.Fatalf("result = %+v", res)
	}
	if res.Truncated {
		t.Fatalf("unexpected truncation for short summary")
	}
	if res.Usage.TotalTokens != 25 {
		t.Fatalf("usage = %+v", res.Usage)
	}
	if res.Runtime == nil || res.Runtime.NodeID != "node-b" || res.Runtime.TurnID != "turn_1" {
		t.Fatalf("runtime = %+v", res.Runtime)
	}
	if string(res.Output) != `{"ok":true}` || len(res.Artifacts) != 1 {
		t.Fatalf("output/artifacts = %+v", res)
	}
	if !res.FinishedAt.Equal(finish) {
		t.Fatalf("finished = %v, want %v", res.FinishedAt, finish)
	}
}

func TestAggregateNoSucceededUsesLastAttempt(t *testing.T) {
	task := domain.Task{ID: "tsk_1", State: domain.TaskRunning}
	attempts := []domain.Attempt{
		{Number: 1, State: domain.AttemptFailed, Error: &domain.TaskError{Code: "provider_error", Message: "first"}},
		{Number: 2, State: domain.AttemptFailed, Error: &domain.TaskError{Code: "provider_error", Message: "second"}},
	}
	res, err := New().Aggregate(context.Background(), task, attempts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != domain.ResultFailed || res.Attempt != 2 || res.Summary != "second" {
		t.Fatalf("result = %+v", res)
	}
}

func TestAggregateChildrenSortedAndTruncated(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	long := strings.Repeat("界", childSummaryLimit)
	children := []domain.Task{
		{ID: "tsk_b", State: domain.TaskSucceeded, CreatedAt: base.Add(time.Second),
			Result: &domain.TaskResult{Summary: long}},
		{ID: "tsk_a", State: domain.TaskFailed, CreatedAt: base,
			Result:    &domain.TaskResult{Summary: "child a"},
			LastError: &domain.TaskError{Code: "child_failed", Message: "bad"}},
	}
	res, err := New().Aggregate(context.Background(), domain.Task{ID: "tsk_p", State: domain.TaskAggregating}, nil, children)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Children) != 2 || res.Children[0].TaskID != "tsk_a" || res.Children[1].TaskID != "tsk_b" {
		t.Fatalf("children = %+v", res.Children)
	}
	if len(res.Children[1].Summary) > childSummaryLimit || !utf8.ValidString(res.Children[1].Summary) {
		t.Fatalf("truncated summary len = %d valid=%v", len(res.Children[1].Summary), utf8.ValidString(res.Children[1].Summary))
	}
	if res.Children[0].Error == nil || res.Children[0].Error.Code != "child_failed" {
		t.Fatalf("child error = %+v", res.Children[0].Error)
	}
	if res.Summary != "aggregated 2 child task(s)" {
		t.Fatalf("summary = %q", res.Summary)
	}
}

func TestEvaluateChildrenPolicies(t *testing.T) {
	succeeded := domain.Task{ID: "tsk_s", State: domain.TaskSucceeded}
	failed := domain.Task{ID: "tsk_f", State: domain.TaskFailed}
	running := domain.Task{ID: "tsk_r", State: domain.TaskRunning}
	awaiting := domain.Task{ID: "tsk_h", State: domain.TaskAwaitingHuman}

	cases := []struct {
		name     string
		policy   string
		children []domain.Task
		quorum   int
		want     domain.TaskState
		wantErr  string
	}{
		{"none ignores children", "none", []domain.Task{running}, 0, domain.TaskSucceeded, ""},
		{"all success waits", "all_success", []domain.Task{succeeded, running}, 0, "", ""},
		{"all success", "all_success", []domain.Task{succeeded, succeeded}, 0, domain.TaskSucceeded, ""},
		{"all success fails on one", "all_success", []domain.Task{succeeded, failed}, 0, domain.TaskFailed, "child_failed"},
		{"all success waits for human", "all_success", []domain.Task{awaiting}, 0, domain.TaskAwaitingHuman, "child_awaiting_human"},
		{"any success", "any_success", []domain.Task{failed, succeeded, running}, 0, domain.TaskSucceeded, ""},
		{"any success waits", "any_success", []domain.Task{failed, running}, 0, "", ""},
		{"any success fails", "any_success", []domain.Task{failed, failed}, 0, domain.TaskFailed, "child_failed"},
		{"quorum met", "quorum", []domain.Task{succeeded, succeeded, failed}, 2, domain.TaskSucceeded, ""},
		{"quorum default majority", "quorum", []domain.Task{succeeded, failed, failed}, 0, domain.TaskFailed, "child_failed"},
		{"quorum waits", "quorum", []domain.Task{succeeded, running, running}, 2, "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state, err := EvaluateChildren(tc.policy, tc.children, tc.quorum)
			if state != tc.want {
				t.Fatalf("state = %q, want %q", state, tc.want)
			}
			gotCode := ""
			if err != nil {
				gotCode = err.Code
			}
			if gotCode != tc.wantErr {
				t.Fatalf("error = %+v, want code %q", err, tc.wantErr)
			}
		})
	}
}

func TestAggregateTruncatesLongSummary(t *testing.T) {
	long := strings.Repeat("x", resultSummaryLimit+10)
	attempt := domain.Attempt{
		Number: 1, State: domain.AttemptSucceeded,
		Result: &domain.TaskResult{Status: domain.ResultSucceeded, Summary: long},
	}
	res, err := New().Aggregate(context.Background(), domain.Task{ID: "tsk_1"}, []domain.Attempt{attempt}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Truncated {
		t.Fatalf("truncated = false for %d byte summary", len(long))
	}
	if len(res.Summary) != resultSummaryLimit {
		t.Fatalf("summary len = %d, want %d", len(res.Summary), resultSummaryLimit)
	}
}
