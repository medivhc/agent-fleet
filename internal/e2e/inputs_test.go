package e2e

import (
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// TestE2ETaskInputsReachTurnAndSurviveRetry covers the §4.4/§8.3 input
// contract end to end: POST /v1/tasks persists normalized inputs, GET exposes
// them, and every dispatch attempt (including a retry) includes their URIs in
// the runtime turn input.
func TestE2ETaskInputsReachTurnAndSurviveRetry(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.retryBase = 2 * time.Millisecond
	})
	body := `{
		"goal": "summarize the attached references",
		"acceptance": "mention both inputs",
		"inputs": [
			{"uri": "file:///tmp/spec.md", "kind": "file", "metadata": {"role": "spec"}},
			{"kind": "url", "uri": "https://example.com/context", "sha256": "cafe", "size": 12}
		],
		"max_attempts": 3,
		"timeout": "5s",
		"metadata": {"model": "gpt-test", "workspace": "/workspace/e2e"}
	}`
	id := env.createTaskOK(body, map[string]string{"X-Fleet-Issuer": "ci"})

	detail := env.getTask(id)
	if len(detail.Task.Inputs) != 2 {
		t.Fatalf("inputs after create = %+v", detail.Task.Inputs)
	}
	if detail.Task.Inputs[0].URI != "file:///tmp/spec.md" || detail.Task.Inputs[0].Metadata["role"] != "spec" ||
		detail.Task.Inputs[1].Kind != "url" || detail.Task.Inputs[1].SHA256 != "cafe" {
		t.Fatalf("normalized inputs = %+v", detail.Task.Inputs)
	}

	first := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	for _, want := range []string{"输入：", "file:///tmp/spec.md", "https://example.com/context"} {
		if !strings.Contains(first.Input, want) {
			t.Fatalf("first turn input missing %q: %q", want, first.Input)
		}
	}
	if !rt.CompleteTurn(first.SessionID, first.Turn.ID, "failed", "error", "provider_overloaded", "upstream busy", "") {
		t.Fatal("CompleteTurn first failed")
	}

	var second testutil.SubmittedTurn
	testutil.Eventually(t, 4*time.Second, func() bool {
		got := rt.SubmittedTurns()
		if len(got) >= 2 {
			second = got[1]
			return true
		}
		return false
	})
	for _, want := range []string{"file:///tmp/spec.md", "https://example.com/context"} {
		if !strings.Contains(second.Input, want) {
			t.Fatalf("retry turn input missing %q: %q", want, second.Input)
		}
	}
	if !rt.CompleteTurn(second.SessionID, second.Turn.ID, "completed", "stop", "", "", "both inputs processed") {
		t.Fatal("CompleteTurn second failed")
	}
	task := env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if task.Result == nil || task.Result.Summary != "both inputs processed" || task.Result.Attempt != 2 {
		t.Fatalf("task result = %+v", task.Result)
	}
	if len(task.Inputs) != 2 || task.Inputs[0].URI != "file:///tmp/spec.md" {
		t.Fatalf("stored task inputs changed after retry: %+v", task.Inputs)
	}
}
