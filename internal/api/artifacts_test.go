package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestListTaskArtifacts(t *testing.T) {
	ctx := context.Background()
	srv, db := newTaskServer(t)
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)
	taskID := created.ID

	// Report a terminal attempt with declared artifacts through the real API.
	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	// Walk the task to running the way the scheduler does, so the terminal
	// report exercises the real aggregation path.
	for _, state := range []domain.TaskState{domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning} {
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
			t.Fatalf("advance to %s: %v", state, err)
		}
	}
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: "att_api_art", TaskID: domain.TaskID(taskID), Number: 1, NodeID: "node-a",
		State: domain.AttemptRunning, IdempotencyKey: taskID + ":1",
	}); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}

	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+taskID+"/artifacts", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty artifacts status = %d body = %s", rec.Code, rec.Body.String())
	}
	var empty struct {
		TaskID    string         `json:"task_id"`
		Artifacts []artifactView `json:"artifacts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &empty); err != nil {
		t.Fatalf("decode empty: %v", err)
	}
	if empty.TaskID != taskID || len(empty.Artifacts) != 0 {
		t.Fatalf("empty artifacts = %+v", empty)
	}

	report := `{"status":"succeeded","summary":"ok","artifacts":[
		{"kind":"file","uri":"file:///tmp/api.json","sha256":"cafe","size":9},
		{"kind":"url","uri":"https://example.com/report"},
		{"kind":"evil","uri":"ftp://example.com/dropped"}]}`
	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+taskID+"/attempts/att_api_art/result", report, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("report status = %d body = %s", rec.Code, rec.Body.String())
	}

	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+taskID+"/artifacts", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("artifacts status = %d body = %s", rec.Code, rec.Body.String())
	}
	var out struct {
		TaskID    string            `json:"task_id"`
		Artifacts []artifactView    `json:"artifacts"`
		Links     map[string]string `json:"links"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.TaskID != taskID || len(out.Artifacts) != 2 {
		t.Fatalf("artifacts = %+v", out)
	}
	if out.Links["self"] != "/v1/tasks/"+taskID+"/artifacts" {
		t.Fatalf("links = %+v", out.Links)
	}
	for _, a := range out.Artifacts {
		if a.AttemptID != "att_api_art" || a.ID == "" || a.Verified {
			t.Fatalf("artifact view = %+v", a)
		}
		if a.URI == "ftp://example.com/dropped" {
			t.Fatalf("ftp artifact leaked into API: %+v", a)
		}
	}
	if out.Artifacts[0].URI != "file:///tmp/api.json" || out.Artifacts[0].SHA256 != "cafe" ||
		out.Artifacts[0].Size != 9 {
		t.Fatalf("first artifact = %+v", out.Artifacts[0])
	}
}

func TestListTaskArtifactsErrors(t *testing.T) {
	srv, _ := newTaskServer(t)
	rec := doJSON(t, srv, http.MethodGet, "/v1/tasks/tsk_missing/artifacts", "", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing task status = %d body = %s", rec.Code, rec.Body.String())
	}

	empty := New(Deps{})
	rec = httptest.NewRecorder()
	empty.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tasks/tsk_x/artifacts", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured store status = %d", rec.Code)
	}
}

func TestListTaskArtifactsPagination(t *testing.T) {
	ctx := context.Background()
	srv, db := newTaskServer(t)
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", taskBody, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body = %s", rec.Code, rec.Body.String())
	}
	taskID := decode[taskCreatedResponse](t, rec).ID

	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-p", Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	for _, state := range []domain.TaskState{domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning} {
		cur, err := db.GetTask(ctx, domain.TaskID(taskID))
		if err != nil {
			t.Fatalf("GetTask: %v", err)
		}
		if err := db.UpdateTask(ctx, cur.ID, cur.Version, func(tt *domain.Task) error {
			tt.State = state
			if state == domain.TaskDispatching {
				tt.Attempts = 1
				node := domain.NodeID("node-p")
				tt.AssignedNode = &node
			}
			return nil
		}); err != nil {
			t.Fatalf("advance to %s: %v", state, err)
		}
	}
	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: "att_api_page", TaskID: domain.TaskID(taskID), Number: 1, NodeID: "node-p",
		State: domain.AttemptRunning, IdempotencyKey: taskID + ":1",
	}); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	report := `{"status":"succeeded","summary":"ok","artifacts":[
		{"kind":"file","uri":"file:///tmp/page1"},
		{"kind":"file","uri":"file:///tmp/page2"},
		{"kind":"file","uri":"file:///tmp/page3"}]}`
	rec = doJSON(t, srv, http.MethodPost, "/v1/tasks/"+taskID+"/attempts/att_api_page/result", report, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("report status = %d body = %s", rec.Code, rec.Body.String())
	}

	type artifactPage struct {
		TaskID    string         `json:"task_id"`
		Artifacts []artifactView `json:"artifacts"`
		NextAfter string         `json:"next_after"`
	}
	first := decode[artifactPage](t, doJSON(t, srv, http.MethodGet,
		"/v1/tasks/"+taskID+"/artifacts?limit=2", "", nil))
	if len(first.Artifacts) != 2 || first.NextAfter != first.Artifacts[1].ID {
		t.Fatalf("first page = %+v", first)
	}
	second := decode[artifactPage](t, doJSON(t, srv, http.MethodGet,
		"/v1/tasks/"+taskID+"/artifacts?limit=2&after="+first.NextAfter, "", nil))
	if len(second.Artifacts) != 1 || second.NextAfter != "" {
		t.Fatalf("second page = %+v", second)
	}
	if second.Artifacts[0].ID == first.Artifacts[0].ID || second.Artifacts[0].ID == first.Artifacts[1].ID {
		t.Fatalf("pages overlap: first=%+v second=%+v", first.Artifacts, second.Artifacts)
	}

	// A cursor that is not one of this task's artifacts is a bad request, and
	// a non-positive limit is rejected rather than silently defaulted.
	bad := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+taskID+"/artifacts?after=art_missing", "", nil)
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("bad cursor status = %d body = %s", bad.Code, bad.Body.String())
	}
	var errBody struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(bad.Body.Bytes(), &errBody); err != nil || errBody.Error.Code != "invalid_cursor" {
		t.Fatalf("bad cursor body = %s", bad.Body.String())
	}
	badLimit := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+taskID+"/artifacts?limit=0", "", nil)
	if badLimit.Code != http.StatusBadRequest {
		t.Fatalf("limit=0 status = %d body = %s", badLimit.Code, badLimit.Body.String())
	}
}
