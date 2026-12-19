package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime/platoon"
	"github.com/medivhc/agent-fleet/internal/store"
)

func prepareAttempt(t *testing.T, db *store.DB, taskID, attemptID string) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Endpoint: "http://node-a.internal:7419", Status: domain.NodeHealthy,
		MaxConcurrent: 4, Weight: 1, LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	for _, state := range []domain.TaskState{domain.TaskScheduled, domain.TaskDispatching} {
		cur, err := db.GetTask(ctx, domain.TaskID(taskID))
		if err != nil {
			t.Fatalf("GetTask: %v", err)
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
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: domain.AttemptID(attemptID), TaskID: domain.TaskID(taskID), Number: 1, NodeID: "node-a",
		State: domain.AttemptDispatching, IdempotencyKey: taskID + ":1", CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
}

func TestPlatoonSubmitCreatesSourceAndStoresTo(t *testing.T) {
	srv, db := newTaskServer(t)
	headers := map[string]string{
		"X-Fleet-Issuer":  "platoon",
		"Idempotency-Key": "platoon-key-1",
	}
	body := `{"goal":"fix login","acceptance":"tests pass","to":"agent-qa"}`
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", body, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	if created.ID == "" || created.Issuer != "platoon" || created.State != domain.TaskQueued {
		t.Fatalf("created = %+v", created)
	}

	task, err := db.GetTask(context.Background(), domain.TaskID(created.ID))
	if err != nil {
		t.Fatal(err)
	}
	if task.Source != "platoon" || task.Issuer != "platoon" {
		t.Fatalf("source=%q issuer=%q", task.Source, task.Issuer)
	}
	if task.Metadata["platoon_to"] != "agent-qa" {
		t.Fatalf("metadata = %+v", task.Metadata)
	}

	// Idempotent replay keeps the same task; a different body conflicts.
	replay := doJSON(t, srv, http.MethodPost, "/v1/tasks", body, headers)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay status = %d body = %s", replay.Code, replay.Body.String())
	}
	if again := decode[taskCreatedResponse](t, replay); again.ID != created.ID {
		t.Fatalf("replay id = %s, want %s", again.ID, created.ID)
	}
	conflict := doJSON(t, srv, http.MethodPost, "/v1/tasks",
		`{"goal":"different","acceptance":"tests pass","to":"agent-qa"}`, headers)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d body = %s", conflict.Code, conflict.Body.String())
	}
	if code := decode[errorBody](t, conflict).Error.Code; code != "idempotency_conflict" {
		t.Fatalf("conflict code = %q", code)
	}

	// Generic API submissions keep source=api.
	apiRec := doJSON(t, srv, http.MethodPost, "/v1/tasks", `{"goal":"plain"}`, nil)
	if apiRec.Code != http.StatusCreated {
		t.Fatalf("api status = %d body = %s", apiRec.Code, apiRec.Body.String())
	}
	apiTask, err := db.GetTask(context.Background(), domain.TaskID(decode[taskCreatedResponse](t, apiRec).ID))
	if err != nil {
		t.Fatal(err)
	}
	if apiTask.Source != "api" || apiTask.Issuer != "api" {
		t.Fatalf("api source=%q issuer=%q", apiTask.Source, apiTask.Issuer)
	}

	tooLong := `{"goal":"g","to":"` + strings.Repeat("x", 1025) + `"}`
	if rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", tooLong, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("long to status = %d body = %s", rec.Code, rec.Body.String())
	}
}

func TestPlatoonFacadeHidesAttemptAndNodeDetails(t *testing.T) {
	srv, db := newTaskServer(t)
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks",
		`{"goal":"hidden goal","acceptance":"hidden acceptance","to":"agent-qa"}`, map[string]string{
			"X-Fleet-Issuer": "platoon",
		})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	prepareAttempt(t, db, created.ID, created.ID+"_att1")

	for _, tc := range []struct {
		name    string
		path    string
		headers map[string]string
	}{
		{"dedicated route", "/v1/tasks/" + created.ID + "/platoon", nil},
		{"platoon issuer header", "/v1/tasks/" + created.ID, map[string]string{"X-Fleet-Issuer": "platoon"}},
		{"view query", "/v1/tasks/" + created.ID + "?view=platoon", nil},
	} {
		rec := doJSON(t, srv, http.MethodGet, tc.path, "", tc.headers)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d body = %s", tc.name, rec.Code, rec.Body.String())
		}
		var snap platoon.TaskSnapshot
		if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
			t.Fatalf("%s decode: %v body=%s", tc.name, err, rec.Body.String())
		}
		if snap.ID != created.ID || snap.Status != string(domain.PlatoonAccepted) || snap.UpdatedAt == nil {
			t.Fatalf("%s snapshot = %+v", tc.name, snap)
		}
		if snap.Result != nil || snap.Error != nil {
			t.Fatalf("%s queued snapshot has result/error: %+v", tc.name, snap)
		}
		body := rec.Body.String()
		for _, forbidden := range []string{
			"attempts", "assigned_node", "node_id", "runtime_session_id", "runtime_turn_id",
			"goal", "acceptance", "lease", "metadata",
		} {
			if strings.Contains(body, forbidden) {
				t.Fatalf("%s leaked %q: %s", tc.name, forbidden, body)
			}
		}
	}

	// The normal control-plane detail still includes attempts for operators.
	detailRec := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	if detailRec.Code != http.StatusOK {
		t.Fatalf("detail status = %d", detailRec.Code)
	}
	detail := decode[taskDetailResponse](t, detailRec)
	if detail.Task.ID != created.ID || len(detail.Attempts) != 1 || detail.Attempts[0].NodeID != "node-a" {
		t.Fatalf("detail = %+v", detail)
	}

	missing := doJSON(t, srv, http.MethodGet, "/v1/tasks/tsk_missing/platoon", "", nil)
	if missing.Code != http.StatusNotFound {
		t.Fatalf("missing status = %d body = %s", missing.Code, missing.Body.String())
	}
	if code := decode[errorBody](t, missing).Error.Code; code != "task_not_found" {
		t.Fatalf("missing code = %q", code)
	}

	// A server without persistence reports the typed 503.
	bare := New(Deps{})
	bareRec := doJSON(t, bare, http.MethodGet, "/v1/tasks/tsk_x/platoon", "", nil)
	if bareRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("bare status = %d body = %s", bareRec.Code, bareRec.Body.String())
	}
	if code := decode[errorBody](t, bareRec).Error.Code; code != "task_service_unavailable" {
		t.Fatalf("bare code = %q", code)
	}
}

func TestPlatoonFacadeStatusResultAndError(t *testing.T) {
	srv, db := newTaskServer(t)
	ctx := context.Background()

	create := func(body string) string {
		t.Helper()
		rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", body, map[string]string{"X-Fleet-Issuer": "platoon"})
		if rec.Code != http.StatusCreated {
			t.Fatalf("create status = %d body = %s", rec.Code, rec.Body.String())
		}
		return decode[taskCreatedResponse](t, rec).ID
	}
	getSnap := func(id string) platoon.TaskSnapshot {
		t.Helper()
		rec := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+id+"/platoon", "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("snapshot status = %d body = %s", rec.Code, rec.Body.String())
		}
		var snap platoon.TaskSnapshot
		if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
			t.Fatalf("decode snapshot: %v body=%s", err, rec.Body.String())
		}
		return snap
	}

	// succeeded with result/usage
	okID := create(`{"goal":"fix login"}`)
	prepareAttempt(t, db, okID, okID+"_att1")
	report := doJSON(t, srv, http.MethodPost, "/v1/tasks/"+okID+"/attempts/"+okID+"_att1/result",
		`{"status":"succeeded","summary":"fixed login","output":{"ok":true},"usage":{"total_tokens":12}}`, nil)
	if report.Code != http.StatusOK {
		t.Fatalf("report status = %d body = %s", report.Code, report.Body.String())
	}
	snap := getSnap(okID)
	if snap.Status != string(domain.PlatoonSucceeded) || snap.Error != nil || snap.Result == nil {
		t.Fatalf("ok snapshot = %+v", snap)
	}
	if snap.Result.Status != domain.ResultSucceeded || snap.Result.Summary != "fixed login" ||
		snap.Result.Usage.TotalTokens != 12 || string(snap.Result.Output) != `{"ok":true}` {
		t.Fatalf("ok result = %+v", snap.Result)
	}

	// failed with error mapping
	failID := create(`{"goal":"break login"}`)
	prepareAttempt(t, db, failID, failID+"_att1")
	report = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+failID+"/attempts/"+failID+"_att1/result",
		`{"status":"failed","error":{"code":"qa_rejected","message":"acceptance rejected","retryable":false}}`, nil)
	if report.Code != http.StatusOK {
		t.Fatalf("fail report status = %d body = %s", report.Code, report.Body.String())
	}
	snap = getSnap(failID)
	if snap.Status != string(domain.PlatoonFailed) || snap.Error == nil ||
		snap.Error.Code != "qa_rejected" || snap.Error.Message != "acceptance rejected" || snap.Error.Retryable {
		t.Fatalf("fail snapshot = %+v error=%+v", snap, snap.Error)
	}
	if snap.Result == nil || snap.Result.Status != domain.ResultFailed || snap.Result.Summary != "acceptance rejected" {
		t.Fatalf("fail result = %+v", snap.Result)
	}

	// awaiting_human surfaces as failed with the stored error
	humanID := create(`{"goal":"needs human","max_attempts":1,"metadata":{"on_exhausted":"human"}}`)
	prepareAttempt(t, db, humanID, humanID+"_att1")
	report = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+humanID+"/attempts/"+humanID+"_att1/result",
		`{"status":"failed","error":{"code":"provider_error","message":"provider exploded","retryable":true}}`, nil)
	if report.Code != http.StatusOK {
		t.Fatalf("human report status = %d body = %s", report.Code, report.Body.String())
	}
	task, err := db.GetTask(ctx, domain.TaskID(humanID))
	if err != nil {
		t.Fatal(err)
	}
	if task.State != domain.TaskAwaitingHuman {
		t.Fatalf("human task state = %s", task.State)
	}
	snap = getSnap(humanID)
	if snap.Status != string(domain.PlatoonFailed) || snap.Error == nil ||
		snap.Error.Code != "attempts_exhausted" || snap.Error.Retryable {
		t.Fatalf("human snapshot = %+v error=%+v", snap, snap.Error)
	}

	// cancelled snapshot
	cancelID := create(`{"goal":"cancel me"}`)
	cancelRec := doJSON(t, srv, http.MethodPost, "/v1/tasks/"+cancelID+"/cancel", "", nil)
	if cancelRec.Code != http.StatusAccepted {
		t.Fatalf("cancel status = %d body = %s", cancelRec.Code, cancelRec.Body.String())
	}
	snap = getSnap(cancelID)
	if snap.Status != string(domain.PlatoonCancelled) {
		t.Fatalf("cancel snapshot = %+v", snap)
	}
}
