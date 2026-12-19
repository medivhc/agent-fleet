package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/runtime/platoon"
	"github.com/medivhc/agent-fleet/internal/scheduler"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// TestE2EHybridRoutesBetweenAgentRuntimeAndPlatoonVirtualNode covers W-21:
// one coordinator routes capability-matched tasks to either a real
// agent-runtime node or the virtual platoon node, and reconnects each attempt
// to the right executor.
func TestE2EHybridRoutesBetweenAgentRuntimeAndPlatoonVirtualNode(t *testing.T) {
	var (
		mu      sync.Mutex
		submits int
		gets    int
		lastReq map[string]any
	)
	platoonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/tasks":
			submits++
			lastReq = map[string]any{}
			_ = json.NewDecoder(r.Body).Decode(&lastReq)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "pt_hybrid", "status": "accepted",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/tasks/pt_hybrid":
			gets++
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "pt_hybrid", "status": "succeeded",
				"result": map[string]any{
					"summary": "accepted by platoon",
					"usage":   map[string]any{"total_tokens": 9},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(platoonSrv.Close)

	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.nodeMut = map[domain.NodeID]func(*registry.NodeSpec){
			"node-a": func(spec *registry.NodeSpec) {
				spec.Capabilities["executor"] = "agent-runtime"
			},
		}
		o.extraNodes = []registry.NodeSpec{{
			ID:            "platoon",
			Endpoint:      domain.PlatoonVirtualEndpoint,
			MaxConcurrent: 4,
			Weight:        1,
			Capabilities:  map[string]string{"executor": "platoon"},
			Labels:        map[string]string{"executor": "platoon"},
		}}
		o.wrapDispatcher = func(db *store.DB, res *results.Service, base *scheduler.HTTPDispatcher) scheduler.Dispatcher {
			client, err := platoon.New(platoon.Options{
				BaseURL:    platoonSrv.URL,
				HTTPClient: platoonSrv.Client(),
			})
			if err != nil {
				t.Fatalf("platoon.New: %v", err)
			}
			adapter := platoon.NewAdapter(client, platoon.AdapterOptions{
				DefaultTo: "agent-qa",
				Poll: platoon.PollOptions{
					InitialDelay: time.Millisecond,
					MaxDelay:     5 * time.Millisecond,
					Multiplier:   2,
					Jitter:       0,
				},
			})
			pd := platoon.NewDispatcher(adapter, platoon.DispatcherOptions{Store: db, Results: res})
			return scheduler.NewNodeDispatcher(base, map[domain.NodeID]scheduler.Dispatcher{
				"platoon": pd,
			})
		}
	})

	// Capability match routes this task to the virtual platoon node.
	platoonTaskID := env.createTaskOK(taskBody(`{"executor":"platoon"}`, 1, "5s", "text"), map[string]string{
		"Idempotency-Key": "hybrid-platoon",
	})
	platoonTask := env.waitTask(platoonTaskID, 5*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if platoonTask.AssignedNode == nil || *platoonTask.AssignedNode != "platoon" {
		t.Fatalf("platoon task assigned node = %v, want platoon", platoonTask.AssignedNode)
	}
	if platoonTask.Result == nil || platoonTask.Result.Summary != "accepted by platoon" ||
		platoonTask.Result.Usage.TotalTokens != 9 {
		t.Fatalf("platoon task result = %+v", platoonTask.Result)
	}
	if sessions := rt.Sessions(); len(sessions) != 0 {
		t.Fatalf("agent-runtime received sessions for platoon task: %+v", sessions)
	}
	attempts := env.attempts(platoonTaskID)
	if len(attempts) != 1 || attempts[0].NodeID != "platoon" ||
		attempts[0].RuntimeSessionID != "pt_hybrid" || attempts[0].State != domain.AttemptSucceeded {
		t.Fatalf("platoon attempt = %+v", attempts)
	}
	mu.Lock()
	if submits != 1 || gets < 1 || lastReq["goal"] == "" || lastReq["to"] != "agent-qa" {
		mu.Unlock()
		t.Fatalf("platoon calls submits=%d gets=%d last=%+v", submits, gets, lastReq)
	}
	mu.Unlock()

	// A task requiring the runtime executor still goes through HTTPDispatcher.
	runtimeTaskID := env.createTaskOK(taskBody(`{"executor":"agent-runtime"}`, 1, "5s", "text"), map[string]string{
		"Idempotency-Key": "hybrid-runtime",
	})
	submitted := env.waitSubmitted(rt, 1, 3*time.Second)[0]
	if !rt.CompleteTurn(submitted.SessionID, submitted.Turn.ID, "completed", "stop", "", "", "runtime done") {
		t.Fatal("CompleteTurn failed")
	}
	runtimeTask := env.waitTask(runtimeTaskID, 5*time.Second, func(task domain.Task) bool {
		return task.State == domain.TaskSucceeded
	})
	if runtimeTask.AssignedNode == nil || *runtimeTask.AssignedNode != "node-a" ||
		runtimeTask.Result == nil || runtimeTask.Result.Summary != "runtime done" {
		t.Fatalf("runtime task = %+v result=%+v", runtimeTask, runtimeTask.Result)
	}
	attempts = env.attempts(runtimeTaskID)
	if len(attempts) != 1 || attempts[0].NodeID != "node-a" ||
		attempts[0].RuntimeTurnID != submitted.Turn.ID {
		t.Fatalf("runtime attempt = %+v", attempts)
	}
	mu.Lock()
	if submits != 1 {
		mu.Unlock()
		t.Fatalf("platoon submits after runtime task = %d, want 1", submits)
	}
	mu.Unlock()

	// Health snapshot exposes both executor nodes as healthy.
	nodes, err := env.reg.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 2 {
		t.Fatalf("nodes = %+v, want node-a and platoon", nodes)
	}
	for _, n := range nodes {
		if n.Status != domain.NodeHealthy {
			t.Fatalf("node %s status = %s, want healthy", n.ID, n.Status)
		}
	}
}
