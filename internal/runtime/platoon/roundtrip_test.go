package platoon_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/api"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/id"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/runtime/platoon"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

// TestPlatoonFleetRoundTrip exercises both §12.8 directions in one flow:
// fleet asks platoon to execute (POST /tasks + polling) and platoon delegates
// execution back to fleet (source=platoon task, reduced facade polling).
func TestPlatoonFleetRoundTrip(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	resSvc := results.New(results.Deps{Store: db})
	fleetSrv := api.New(api.Deps{
		Store: db, Results: resSvc, IDs: id.New(), Version: "roundtrip",
	})
	fleetTS := httptest.NewServer(fleetSrv.Handler())
	t.Cleanup(fleetTS.Close)
	httpClient := &http.Client{Timeout: 5 * time.Second}

	var (
		mu               sync.Mutex
		seq              int
		fleetByPlatoon   = map[string]string{}
		submitRequests   []platoon.SubmitRequest
		getCalls         int
		cancelCalls      int
		lastFleetSnapRaw string
		fleetFound       string
	)

	platoonTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/tasks":
			var req platoon.SubmitRequest
			if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
				writeRoundError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
				return
			}
			mu.Lock()
			seq++
			pid := fmt.Sprintf("pt_%d", seq)
			submitRequests = append(submitRequests, req)
			mu.Unlock()

			body, _ := json.Marshal(map[string]any{
				"goal": req.Goal, "acceptance": req.Acceptance, "to": req.To,
			})
			freq, err := http.NewRequestWithContext(ctx, http.MethodPost, fleetTS.URL+"/v1/tasks", bytes.NewReader(body))
			if err != nil {
				writeRoundError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
				return
			}
			freq.Header.Set("Content-Type", "application/json")
			freq.Header.Set("X-Fleet-Issuer", "platoon")
			freq.Header.Set("Idempotency-Key", pid)
			resp, err := httpClient.Do(freq)
			if err != nil {
				writeRoundError(w, http.StatusBadGateway, "fleet_unreachable", err.Error(), true)
				return
			}
			defer resp.Body.Close()
			var created struct {
				ID string `json:"id"`
			}
			if resp.StatusCode != http.StatusCreated || json.NewDecoder(resp.Body).Decode(&created) != nil || created.ID == "" {
				writeRoundError(w, http.StatusBadGateway, "fleet_rejected", "fleet did not create task", true)
				return
			}
			mu.Lock()
			fleetByPlatoon[pid] = created.ID
			fleetFound = created.ID
			mu.Unlock()
			now := time.Now().UTC()
			writeRoundJSON(w, http.StatusAccepted, platoon.TaskSnapshot{
				ID: pid, Status: string(domain.PlatoonAccepted), UpdatedAt: &now,
			})

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/tasks/"):
			pid := strings.TrimPrefix(r.URL.Path, "/tasks/")
			mu.Lock()
			getCalls++
			fid := fleetByPlatoon[pid]
			mu.Unlock()
			if fid == "" {
				writeRoundError(w, http.StatusNotFound, "task_not_found", "unknown platoon task", false)
				return
			}
			freq, err := http.NewRequestWithContext(ctx, http.MethodGet,
				fleetTS.URL+"/v1/tasks/"+fid+"/platoon", nil)
			if err != nil {
				writeRoundError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
				return
			}
			freq.Header.Set("X-Fleet-Issuer", "platoon")
			resp, err := httpClient.Do(freq)
			if err != nil {
				writeRoundError(w, http.StatusBadGateway, "fleet_unreachable", err.Error(), true)
				return
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			mu.Lock()
			lastFleetSnapRaw = string(raw)
			mu.Unlock()
			if resp.StatusCode != http.StatusOK {
				w.WriteHeader(resp.StatusCode)
				_, _ = w.Write(raw)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
			mu.Lock()
			cancelCalls++
			mu.Unlock()
			writeRoundError(w, http.StatusMethodNotAllowed, "cancel_unsupported", "cancel not supported", false)

		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(platoonTS.Close)

	client, err := platoon.New(platoon.Options{
		BaseURL: platoonTS.URL, Token: "roundtrip-token", HTTPClient: platoonTS.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	adapter := platoon.NewAdapter(client, platoon.AdapterOptions{
		DefaultTo: "agent-qa",
		Poll: platoon.PollOptions{
			InitialDelay: time.Millisecond,
			MaxDelay:     5 * time.Millisecond,
			Multiplier:   2,
			Jitter:       0,
			MaxPolls:     5,
			Sleep:        func(context.Context, time.Duration) error { return nil },
		},
	})

	// 1. Fleet submits to platoon; platoon submits a task to fleet.
	submitted, err := adapter.Submit(ctx, domain.Task{
		ID: "tsk_local", Goal: "fix login", Acceptance: "unit tests pass",
	})
	if err != nil {
		t.Fatalf("adapter.Submit: %v", err)
	}
	if submitted.TaskID != "pt_1" || submitted.Mapping.Status != domain.PlatoonAccepted {
		t.Fatalf("submitted = %+v", submitted)
	}

	tasks, _, err := db.ListTasks(ctx, domain.TaskFilter{Issuer: "platoon", Limit: 10})
	if err != nil {
		t.Fatalf("ListTasks: %v", err)
	}
	if len(tasks) != 1 {
		t.Fatalf("fleet tasks = %+v", tasks)
	}
	fleetTask := tasks[0]
	if fleetTask.Source != "platoon" || fleetTask.Issuer != "platoon" ||
		fleetTask.Metadata["platoon_to"] != "agent-qa" {
		t.Fatalf("fleet task = %+v", fleetTask)
	}
	mu.Lock()
	if fleetFound != string(fleetTask.ID) {
		t.Fatalf("platoon mapped fleet id %q, want %q", fleetFound, fleetTask.ID)
	}
	if len(submitRequests) != 1 || submitRequests[0].Goal != "fix login" ||
		submitRequests[0].Acceptance != "unit tests pass" || submitRequests[0].To != "agent-qa" {
		t.Fatalf("platoon submit requests = %+v", submitRequests)
	}
	mu.Unlock()

	// 2. Fleet "executes" the task and reports a successful result.
	now := time.Now().UTC()
	if err := db.UpsertNode(ctx, testutil.Node("node-a", func(n *domain.Node) {
		n.LastHeartbeat = now
		n.RegisteredAt = now
		n.UpdatedAt = now
	})); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	for _, state := range []domain.TaskState{domain.TaskScheduled, domain.TaskDispatching} {
		cur, err := db.GetTask(ctx, fleetTask.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.UpdateTask(ctx, cur.ID, cur.Version, func(tt *domain.Task) error {
			tt.State = state
			if state == domain.TaskDispatching {
				tt.Attempts = 1
				node := domain.NodeID("node-a")
				tt.AssignedNode = &node
			}
			return nil
		}); err != nil {
			t.Fatalf("UpdateTask %s: %v", state, err)
		}
	}
	attemptID := domain.AttemptID("att_" + string(fleetTask.ID))
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: attemptID, TaskID: fleetTask.ID, Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: string(fleetTask.ID) + ":1",
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if _, err := resSvc.ReportAttempt(ctx, fleetTask.ID, results.Report{
		AttemptID: attemptID,
		State:     domain.AttemptSucceeded,
		Result:    domain.TaskResult{Summary: "login fixed", Output: json.RawMessage(`{"ok":true}`)},
		Usage:     domain.Usage{PromptTokens: 5, CompletionTokens: 3, TotalTokens: 8},
	}); err != nil {
		t.Fatalf("ReportAttempt: %v", err)
	}

	// 3. Fleet polls platoon; platoon polls fleet's reduced facade; the
	// succeeded result maps back without any acceptance re-run in fleet.
	out, err := adapter.Wait(ctx, submitted.TaskID)
	if err != nil {
		t.Fatalf("adapter.Wait: %v", err)
	}
	if !out.Mapping.Terminal || !out.Mapping.Accepted || out.Error != nil || out.Result == nil {
		t.Fatalf("outcome = %+v", out)
	}
	if out.Result.Status != domain.ResultSucceeded || out.Result.Summary != "login fixed" ||
		out.Result.Usage.TotalTokens != 8 || string(out.Result.Output) != `{"ok":true}` {
		t.Fatalf("outcome result = %+v", out.Result)
	}

	mu.Lock()
	sawFleetSnap := lastFleetSnapRaw
	sawGets := getCalls
	mu.Unlock()
	if sawGets < 1 {
		t.Fatalf("platoon GET calls = %d", sawGets)
	}
	for _, forbidden := range []string{"attempts", "node_id", "assigned_node", "runtime_session_id", "goal"} {
		if strings.Contains(sawFleetSnap, forbidden) {
			t.Fatalf("fleet facade leaked %q: %s", forbidden, sawFleetSnap)
		}
	}
	if !strings.Contains(sawFleetSnap, `"status":"succeeded"`) || !strings.Contains(sawFleetSnap, `"summary":"login fixed"`) {
		t.Fatalf("fleet facade snapshot = %s", sawFleetSnap)
	}

	// 4. Cancel-timeout mapping: a platoon deployment without cancel yields
	// cancel_unsupported instead of failing immediately.
	if _, err := adapter.Submit(ctx, domain.Task{ID: "tsk_local2", Goal: "second"}); err != nil {
		t.Fatalf("second Submit: %v", err)
	}
	co, err := adapter.CancelTask(ctx, "pt_2")
	if err != nil {
		t.Fatalf("CancelTask: %v", err)
	}
	if !co.Unsupported || co.Marker != platoon.CodeCancelUnsupported {
		t.Fatalf("cancel outcome = %+v", co)
	}
	mu.Lock()
	if cancelCalls != 1 {
		t.Fatalf("cancel calls = %d", cancelCalls)
	}
	mu.Unlock()
}

func writeRoundJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeRoundError(w http.ResponseWriter, status int, code, msg string, retryable bool) {
	writeRoundJSON(w, status, map[string]any{
		"error": map[string]any{"code": code, "message": msg, "retryable": retryable},
	})
}
