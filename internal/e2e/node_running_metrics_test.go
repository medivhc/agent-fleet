package e2e

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

func TestE2ENodeRunningLoadAndGauge(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.metrics = obs.NewPrometheusMetrics()
	})
	id := env.createTaskOK(taskBody("", 1, "5s", "text"), map[string]string{
		"Idempotency-Key": "node-running-1",
	})
	submitted := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskRunning
	})

	// /v1/nodes must expose real Running/Load derived from active attempts.
	testutil.Eventually(t, 3*time.Second, func() bool {
		status, raw := env.do(http.MethodGet, "/v1/nodes", "", nil)
		if status != http.StatusOK {
			return false
		}
		var body struct {
			Nodes []domain.Node `json:"nodes"`
		}
		if err := json.Unmarshal(raw, &body); err != nil {
			return false
		}
		for _, n := range body.Nodes {
			if n.ID == "node-a" {
				return n.Running == 1 && n.Queued == 0 && n.Load == 0.25
			}
		}
		return false
	})

	// The Prometheus gauge reflects the same active attempt count.
	testutil.Eventually(t, 3*time.Second, func() bool {
		status, raw := env.do(http.MethodGet, "/v1/metrics", "", nil)
		return status == http.StatusOK && strings.Contains(string(raw), `fleet_node_running{node="node-a"} 1`)
	})

	if !rt.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "done") {
		t.Fatal("CompleteTurn failed")
	}
	env.waitTask(id, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	testutil.Eventually(t, 3*time.Second, func() bool {
		status, raw := env.do(http.MethodGet, "/v1/metrics", "", nil)
		return status == http.StatusOK && strings.Contains(string(raw), `fleet_node_running{node="node-a"} 0`)
	})
}

func TestE2EClaimBatchRespectsNodeMaxConcurrent(t *testing.T) {
	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.nodeMut = map[domain.NodeID]func(*registry.NodeSpec){
			"node-a": func(spec *registry.NodeSpec) { spec.MaxConcurrent = 1 },
		}
	})
	id1 := env.createTaskOK(taskBody("", 1, "5s", "text"), map[string]string{"Idempotency-Key": "capacity-1"})
	id2 := env.createTaskOK(taskBody("", 1, "5s", "text"), map[string]string{"Idempotency-Key": "capacity-2"})

	first := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	time.Sleep(120 * time.Millisecond)
	if got := len(rt.SubmittedTurns()); got != 1 {
		t.Fatalf("submitted turns = %d while node is at max_concurrent=1, want 1", got)
	}
	if !rt.CompleteTurn(first.SessionID, first.Turn.ID, "completed", "stop", "", "", "first") {
		t.Fatal("CompleteTurn first failed")
	}
	env.waitTask(id1, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})

	env.waitSubmitted(rt, 2, 3*time.Second)
	second := rt.SubmittedTurns()[1]
	if !rt.CompleteTurn(second.SessionID, second.Turn.ID, "completed", "stop", "", "", "second") {
		t.Fatal("CompleteTurn second failed")
	}
	env.waitTask(id2, 3*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
}
