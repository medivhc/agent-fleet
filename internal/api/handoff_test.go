package api

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/id"
	"github.com/medivhc/agent-fleet/internal/migration"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/runtime/agentruntime"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

type apiRuntimeFactory struct{}

func (apiRuntimeFactory) ForNode(_ context.Context, n domain.Node) (runtime.RuntimeClient, error) {
	return agentruntime.New(agentruntime.Options{
		BaseURL:    n.Endpoint,
		HTTPClient: &http.Client{Timeout: 2 * time.Second},
	})
}

type handoffFixture struct {
	srv   *Server
	db    *store.DB
	oldRT *testutil.FakeRuntime
	newRT *testutil.FakeRuntime
}

func newHandoffFixture(t *testing.T) handoffFixture {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "handoff.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	oldRT := testutil.NewFakeRuntime(t)
	newRT := testutil.NewFakeRuntime(t)
	oldRT.SeedSession("ses_old", runtime.Session{
		Provider: "openai", Model: "gpt-x", Workspace: "/ws/old",
	}, runtime.Message{Seq: 1, Role: "user", Content: "please fix login"})

	now := time.Now().UTC()
	for _, n := range []domain.Node{
		{
			ID: "node-a", Endpoint: oldRT.URL(), Status: domain.NodeHealthy,
			Capabilities:  map[string]string{"os": "linux", "models": "gpt-x"},
			Labels:        map[string]string{"workspace": "/ws/a"},
			MaxConcurrent: 4, Weight: 1, RegisteredAt: now, UpdatedAt: now, LastHeartbeat: now,
		},
		{
			ID: "node-b", Endpoint: newRT.URL(), Status: domain.NodeHealthy,
			Capabilities:  map[string]string{"os": "linux", "models": "gpt-x"},
			Labels:        map[string]string{"workspace": "/ws/b"},
			MaxConcurrent: 4, Weight: 1, RegisteredAt: now, UpdatedAt: now, LastHeartbeat: now,
		},
		{
			ID: "node-off", Endpoint: newRT.URL(), Status: domain.NodeOffline,
			Capabilities:  map[string]string{"os": "linux", "models": "gpt-x"},
			MaxConcurrent: 4, Weight: 1, RegisteredAt: now, UpdatedAt: now, LastHeartbeat: now,
		},
	} {
		if err := db.UpsertNode(ctx, n); err != nil {
			t.Fatalf("UpsertNode %s: %v", n.ID, err)
		}
	}

	migrator := migration.New(db, apiRuntimeFactory{},
		migration.Options{IDs: id.New()})
	resSvc := results.New(results.Deps{Store: db})
	srv := New(Deps{Store: db, Results: resSvc, Migrator: migrator, IDs: id.New(), Version: "test"})
	return handoffFixture{srv: srv, db: db, oldRT: oldRT, newRT: newRT}
}

func (f handoffFixture) createTaskWithAttempt(t *testing.T, body, taskID, attemptID string) {
	t.Helper()
	rec := doJSON(t, f.srv, http.MethodPost, "/v1/tasks", body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create task status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	now := time.Now().UTC()
	sessionID := "ses_" + attemptID
	f.oldRT.SeedSession(sessionID, runtime.Session{
		Provider: "openai", Model: "gpt-x", Workspace: "/ws/old",
	}, runtime.Message{Seq: 1, Role: "user", Content: "please fix login"})
	a := domain.Attempt{
		ID: domain.AttemptID(attemptID), TaskID: domain.TaskID(created.ID),
		Number: 1, NodeID: "node-a", State: domain.AttemptRunning,
		IdempotencyKey:   created.ID + ":1",
		RuntimeSessionID: sessionID, RuntimeTurnID: "trn_" + attemptID,
		DispatchAt: &now, StartedAt: &now, CreatedAt: now, UpdatedAt: now,
	}
	if err := f.db.CreateAttempt(context.Background(), a); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if taskID != "" && created.ID != taskID {
		t.Fatalf("created task id = %s, want %s", created.ID, taskID)
	}
}

func TestHandoffAcceptedAndRepeatDoesNotDuplicate(t *testing.T) {
	f := newHandoffFixture(t)
	f.createTaskWithAttempt(t, `{"goal":"fix login","acceptance":"tests pass","capabilities":{"required":{"os":"linux"}}}`, "", "att_1")

	rec := doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+taskIDFromAttempt(t, f.db, "att_1")+"/handoff",
		`{"to_node":"node-b"}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("handoff status = %d body = %s", rec.Code, rec.Body.String())
	}
	var out struct {
		TaskID         string            `json:"task_id"`
		MigrationID    string            `json:"migration_id"`
		Mode           string            `json:"mode"`
		FromNode       string            `json:"from_node"`
		ToNode         string            `json:"to_node"`
		NewAttemptID   string            `json:"new_attempt_id"`
		NewAttemptNo   int               `json:"new_attempt_no"`
		NewSessionID   string            `json:"new_session_id"`
		NewTurnID      string            `json:"new_turn_id"`
		WorkspaceMoved bool              `json:"workspace_moved"`
		Reused         bool              `json:"reused"`
		Links          map[string]string `json:"links"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.MigrationID == "" || out.Mode != "logical" || out.FromNode != "node-a" || out.ToNode != "node-b" ||
		out.NewAttemptID == "" || out.NewAttemptNo != 2 || out.NewSessionID == "" || out.NewTurnID == "" ||
		out.WorkspaceMoved || out.Reused {
		t.Fatalf("handoff response = %+v", out)
	}
	if out.Links["self"] != "/v1/tasks/"+out.TaskID || out.Links["events"] != "/v1/tasks/"+out.TaskID+"/events" {
		t.Fatalf("links = %+v", out.Links)
	}

	// Task is running on the target with the new session/turn and old attempt lost.
	task, err := f.db.GetTask(context.Background(), domain.TaskID(out.TaskID))
	if err != nil {
		t.Fatal(err)
	}
	if task.State != domain.TaskRunning || task.Attempts != 2 ||
		task.RuntimeSessionID != out.NewSessionID || task.RuntimeTurnID != out.NewTurnID ||
		task.AssignedNode == nil || *task.AssignedNode != "node-b" {
		t.Fatalf("task = %+v", task)
	}
	if old, err := f.db.GetAttempt(context.Background(), "att_1"); err != nil || old.State != domain.AttemptLost {
		t.Fatalf("old attempt = %+v err=%v", old, err)
	}
	migs, err := f.db.ListMigrations(context.Background(), task.ID)
	if err != nil || len(migs) != 1 || migs[0].State != domain.MigrationCompleted {
		t.Fatalf("migrations = %+v err=%v", migs, err)
	}

	// Repeating the same handoff request must not create a second session or
	// migration: the task already lives on node-b, so the same target is a
	// no-op 400 and nothing on the target runtime changes.
	repeat := doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+out.TaskID+"/handoff", `{"to_node":"node-b"}`, nil)
	if repeat.Code != http.StatusBadRequest {
		t.Fatalf("repeat status = %d body = %s", repeat.Code, repeat.Body.String())
	}
	if body := decode[errorBody](t, repeat); body.Error.Code != "same_node" {
		t.Fatalf("repeat code = %q", body.Error.Code)
	}
	if n := len(f.newRT.CreateSessionRequests()); n != 1 {
		t.Fatalf("repeat created %d sessions, want 1", n)
	}
	if n := len(f.newRT.SubmittedTurns()); n != 1 {
		t.Fatalf("repeat submitted %d turns, want 1", n)
	}
	migs, _ = f.db.ListMigrations(context.Background(), task.ID)
	if len(migs) != 1 {
		t.Fatalf("repeat created migrations: %+v", migs)
	}
}

func TestHandoffErrors(t *testing.T) {
	f := newHandoffFixture(t)
	f.createTaskWithAttempt(t, `{"goal":"fix login","capabilities":{"required":{"os":"linux"}}}`, "", "att_1")
	taskID := taskIDFromAttempt(t, f.db, "att_1")
	path := "/v1/tasks/" + taskID + "/handoff"

	cases := []struct {
		name   string
		method string
		path   string
		body   string
		status int
		code   string
	}{
		{"missing body", http.MethodPost, path, ``, http.StatusBadRequest, "invalid_request"},
		{"empty to_node", http.MethodPost, path, `{"to_node":"  "}`, http.StatusBadRequest, "invalid_request"},
		{"unknown field", http.MethodPost, path, `{"to_node":"node-b","x":1}`, http.StatusBadRequest, "invalid_request"},
		{"bad mode", http.MethodPost, path, `{"to_node":"node-b","mode":"teleport"}`, http.StatusBadRequest, "invalid_request"},
		{"unknown task", http.MethodPost, "/v1/tasks/tsk_missing/handoff", `{"to_node":"node-b"}`, http.StatusNotFound, "task_not_found"},
		{"unknown target", http.MethodPost, path, `{"to_node":"node-zzz"}`, http.StatusNotFound, "target_node_not_found"},
		{"same node", http.MethodPost, path, `{"to_node":"node-a"}`, http.StatusBadRequest, "same_node"},
		{"unhealthy target", http.MethodPost, path, `{"to_node":"node-off"}`, http.StatusConflict, "target_unhealthy"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doJSON(t, f.srv, tc.method, tc.path, tc.body, nil)
			if rec.Code != tc.status {
				t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
			}
			if got := decode[errorBody](t, rec); got.Error.Code != tc.code {
				t.Fatalf("error code = %q, want %q", got.Error.Code, tc.code)
			}
		})
	}

	// Capability mismatch.
	f.createTaskWithAttempt(t, `{"goal":"gpu job","capabilities":{"required":{"gpu":"yes"}}}`, "", "att_gpu")
	gpuTask := taskIDFromAttempt(t, f.db, "att_gpu")
	rec := doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+gpuTask+"/handoff", `{"to_node":"node-b"}`, nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("capability status = %d body = %s", rec.Code, rec.Body.String())
	}
	if got := decode[errorBody](t, rec); got.Error.Code != "capability_mismatch" {
		t.Fatalf("capability code = %q", got.Error.Code)
	}

	// Runtime version floor mismatch (fixture nodes report no version).
	f.createTaskWithAttempt(t, `{"goal":"new runtime","min_runtime_version":"1.0.0"}`, "", "att_ver")
	verTask := taskIDFromAttempt(t, f.db, "att_ver")
	rec = doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+verTask+"/handoff", `{"to_node":"node-b"}`, nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("version status = %d body = %s", rec.Code, rec.Body.String())
	}
	if got := decode[errorBody](t, rec); got.Error.Code != "version_mismatch" {
		t.Fatalf("version code = %q", got.Error.Code)
	}

	// migration=never.
	f.createTaskWithAttempt(t, `{"goal":"no migrate","metadata":{"migration":"never"}}`, "", "att_never")
	neverTask := taskIDFromAttempt(t, f.db, "att_never")
	rec = doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+neverTask+"/handoff", `{"to_node":"node-b"}`, nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("never status = %d body = %s", rec.Code, rec.Body.String())
	}
	if got := decode[errorBody](t, rec); got.Error.Code != "migration_disabled" {
		t.Fatalf("never code = %q", got.Error.Code)
	}

	// Task with no attempts has no source node.
	rec = doJSON(t, f.srv, http.MethodPost, "/v1/tasks", `{"goal":"fresh"}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create fresh status = %d", rec.Code)
	}
	fresh := decode[taskCreatedResponse](t, rec)
	rec = doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+fresh.ID+"/handoff", `{"to_node":"node-b"}`, nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("no attempt status = %d body = %s", rec.Code, rec.Body.String())
	}
	if got := decode[errorBody](t, rec); got.Error.Code != "no_source_node" {
		t.Fatalf("no attempt code = %q", got.Error.Code)
	}
}

func TestHandoffTargetFailureMapsBadGateway(t *testing.T) {
	f := newHandoffFixture(t)
	f.createTaskWithAttempt(t, `{"goal":"fix login","capabilities":{"required":{"os":"linux"}}}`, "", "att_1")
	taskID := taskIDFromAttempt(t, f.db, "att_1")
	f.newRT.SetFailCreateSession(true)
	rec := doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+taskID+"/handoff", `{"to_node":"node-b"}`, nil)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	if got := decode[errorBody](t, rec); got.Error.Code != "migration_failed" {
		t.Fatalf("code = %q", got.Error.Code)
	}
}

func taskIDFromAttempt(t *testing.T, db *store.DB, attemptID domain.AttemptID) string {
	t.Helper()
	a, err := db.GetAttempt(context.Background(), attemptID)
	if err != nil {
		t.Fatalf("GetAttempt %s: %v", attemptID, err)
	}
	return string(a.TaskID)
}

func TestHandoffPhysicalMode(t *testing.T) {
	f := newHandoffFixture(t)
	f.createTaskWithAttempt(t, `{"goal":"fix login","acceptance":"tests pass","capabilities":{"required":{"os":"linux"}}}`, "", "att_1")
	taskID := taskIDFromAttempt(t, f.db, "att_1")

	rec := doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+taskID+"/handoff",
		`{"to_node":"node-b","mode":"physical"}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("physical handoff status = %d body = %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Mode           string `json:"mode"`
		NewSessionID   string `json:"new_session_id"`
		NewTurnID      string `json:"new_turn_id"`
		WorkspaceMoved bool   `json:"workspace_moved"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.Mode != "physical" || out.NewSessionID == "" || out.NewTurnID == "" || out.WorkspaceMoved {
		t.Fatalf("physical response = %+v", out)
	}
	imported := f.newRT.ImportedSessions()
	if len(imported) != 1 || imported[0] != out.NewSessionID {
		t.Fatalf("imported sessions = %v, response = %s", imported, out.NewSessionID)
	}
	task, err := f.db.GetTask(context.Background(), domain.TaskID(taskID))
	if err != nil {
		t.Fatal(err)
	}
	if task.Metadata["migration_mode"] != "physical" || task.Metadata["migrated_session_from"] == "" {
		t.Fatalf("task metadata = %+v", task.Metadata)
	}
	migs, err := f.db.ListMigrations(context.Background(), task.ID)
	if err != nil || len(migs) != 1 || migs[0].Mode != domain.MigrationPhysical {
		t.Fatalf("migrations = %+v err=%v", migs, err)
	}
}

func TestHandoffPhysicalFallsBackToLogical(t *testing.T) {
	f := newHandoffFixture(t)
	f.createTaskWithAttempt(t, `{"goal":"fix login","capabilities":{"required":{"os":"linux"}}}`, "", "att_1")
	taskID := taskIDFromAttempt(t, f.db, "att_1")
	f.oldRT.SetExportUnsupported(true)

	rec := doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+taskID+"/handoff",
		`{"to_node":"node-b","mode":"physical"}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("fallback handoff status = %d body = %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Mode string `json:"mode"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Mode != "logical" {
		t.Fatalf("fallback mode = %q", out.Mode)
	}
	if n := len(f.newRT.ImportedSessions()); n != 0 {
		t.Fatalf("physical import happened despite fallback: %d", n)
	}
	if n := len(f.newRT.CreateSessionRequests()); n != 1 {
		t.Fatalf("logical fallback sessions = %d", n)
	}
}
