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

type fakePlatoonUpstream struct {
	mu      sync.Mutex
	submits int
	lastReq map[string]any
	taskID  string
	summary string
	tokens  int
	srv     *httptest.Server
}

func newFakePlatoonUpstream(t *testing.T, taskID, summary string, tokens int) *fakePlatoonUpstream {
	t.Helper()
	up := &fakePlatoonUpstream{taskID: taskID, summary: summary, tokens: tokens}
	up.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up.mu.Lock()
		defer up.mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/tasks":
			up.submits++
			req := map[string]any{}
			_ = json.NewDecoder(r.Body).Decode(&req)
			up.lastReq = req
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": up.taskID, "status": "accepted",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/tasks/"+up.taskID:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": up.taskID, "status": "succeeded",
				"result": map[string]any{
					"summary": up.summary,
					"usage":   map[string]any{"total_tokens": up.tokens},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(up.srv.Close)
	return up
}

func (u *fakePlatoonUpstream) stats() (submits int, to any) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.submits, u.lastReq["to"]
}

func TestE2EHybridRoutesToMultiplePlatoonUpstreams(t *testing.T) {
	alpha := newFakePlatoonUpstream(t, "pt_alpha", "alpha result", 3)
	beta := newFakePlatoonUpstream(t, "pt_beta", "beta result", 7)

	rt := testutil.NewFakeRuntime(t)
	env := newEnv(t, map[domain.NodeID]*testutil.FakeRuntime{"node-a": rt}, func(o *envOptions) {
		o.nodeMut = map[domain.NodeID]func(*registry.NodeSpec){
			"node-a": func(spec *registry.NodeSpec) {
				spec.Capabilities["executor"] = "agent-runtime"
			},
		}
		o.extraNodes = []registry.NodeSpec{
			{
				ID: "platoon-a", Endpoint: domain.PlatoonVirtualEndpoint,
				MaxConcurrent: 3, Weight: 2,
				Capabilities: map[string]string{"executor": "platoon", "pool": "alpha"},
				Labels:       map[string]string{"executor": "platoon"},
			},
			{
				ID: "platoon-b", Endpoint: domain.PlatoonVirtualEndpoint,
				MaxConcurrent: 2, Weight: 1,
				Capabilities: map[string]string{"executor": "platoon", "pool": "beta"},
				Labels:       map[string]string{"executor": "platoon"},
			},
		}
		o.wrapDispatcher = func(db *store.DB, res *results.Service, base *scheduler.HTTPDispatcher) scheduler.Dispatcher {
			makeDispatcher := func(up *fakePlatoonUpstream, target string) *platoon.Dispatcher {
				client, err := platoon.New(platoon.Options{
					BaseURL:    up.srv.URL,
					HTTPClient: up.srv.Client(),
				})
				if err != nil {
					t.Fatalf("platoon.New: %v", err)
				}
				adapter := platoon.NewAdapter(client, platoon.AdapterOptions{
					DefaultTo: target,
					Poll: platoon.PollOptions{
						InitialDelay: time.Millisecond,
						MaxDelay:     5 * time.Millisecond,
						Multiplier:   2,
					},
				})
				return platoon.NewDispatcher(adapter, platoon.DispatcherOptions{
					Store: db, Results: res,
				})
			}
			return scheduler.NewNodeDispatcher(base, map[domain.NodeID]scheduler.Dispatcher{
				"platoon-a": makeDispatcher(alpha, "agent-alpha"),
				"platoon-b": makeDispatcher(beta, "agent-beta"),
			})
		}
	})

	assertTask := func(taskID, nodeID, sessionID, summary string, tokens int, key string) {
		t.Helper()
		tsk := env.waitTask(taskID, 5*time.Second, func(task domain.Task) bool {
			return task.State == domain.TaskSucceeded
		})
		if tsk.AssignedNode == nil || *tsk.AssignedNode != domain.NodeID(nodeID) {
			t.Fatalf("%s assigned node = %v, want %s", key, tsk.AssignedNode, nodeID)
		}
		if tsk.Result == nil || tsk.Result.Summary != summary || tsk.Result.Usage.TotalTokens != int64(tokens) {
			t.Fatalf("%s result = %+v", key, tsk.Result)
		}
		attempts := env.attempts(taskID)
		if len(attempts) != 1 || attempts[0].NodeID != domain.NodeID(nodeID) ||
			attempts[0].RuntimeSessionID != sessionID || attempts[0].State != domain.AttemptSucceeded {
			t.Fatalf("%s attempt = %+v", key, attempts)
		}
	}

	alphaTaskID := env.createTaskOK(taskBody(`{"executor":"platoon","pool":"alpha"}`, 1, "5s", "text"),
		map[string]string{"Idempotency-Key": "hybrid-alpha"})
	assertTask(alphaTaskID, "platoon-a", "pt_alpha", "alpha result", 3, "alpha")
	if submits, target := alpha.stats(); submits != 1 || target != "agent-alpha" {
		t.Fatalf("alpha upstream submits=%d target=%v", submits, target)
	}
	if submits, _ := beta.stats(); submits != 0 {
		t.Fatalf("beta upstream submits after alpha task = %d, want 0", submits)
	}
	if sessions := rt.Sessions(); len(sessions) != 0 {
		t.Fatalf("agent-runtime received sessions for platoon tasks: %+v", sessions)
	}

	betaTaskID := env.createTaskOK(taskBody(`{"executor":"platoon","pool":"beta"}`, 1, "5s", "text"),
		map[string]string{"Idempotency-Key": "hybrid-beta"})
	assertTask(betaTaskID, "platoon-b", "pt_beta", "beta result", 7, "beta")
	if submits, target := beta.stats(); submits != 1 || target != "agent-beta" {
		t.Fatalf("beta upstream submits=%d target=%v", submits, target)
	}
	if submits, _ := alpha.stats(); submits != 1 {
		t.Fatalf("alpha upstream submits after beta task = %d, want 1", submits)
	}

	nodes, err := env.reg.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 3 {
		t.Fatalf("nodes = %+v, want node-a and two platoon virtual nodes", nodes)
	}
	for _, n := range nodes {
		if n.Status != domain.NodeHealthy {
			t.Fatalf("node %s status = %s, want healthy", n.ID, n.Status)
		}
	}
}
