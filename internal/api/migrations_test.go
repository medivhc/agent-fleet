package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestListTaskMigrations(t *testing.T) {
	f := newHandoffFixture(t)
	f.createTaskWithAttempt(t, `{"goal":"fix login","acceptance":"tests pass","capabilities":{"required":{"os":"linux"}}}`, "", "att_1")
	taskID := taskIDFromAttempt(t, f.db, "att_1")

	rec := doJSON(t, f.srv, http.MethodPost, "/v1/tasks/"+taskID+"/handoff", `{"to_node":"node-b"}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("handoff status = %d body = %s", rec.Code, rec.Body.String())
	}

	rec = doJSON(t, f.srv, http.MethodGet, "/v1/tasks/"+taskID+"/migrations", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("migrations status = %d body = %s", rec.Code, rec.Body.String())
	}
	var out struct {
		TaskID     string `json:"task_id"`
		Migrations []struct {
			ID        string `json:"id"`
			TaskID    string `json:"task_id"`
			AttemptID string `json:"attempt_id"`
			FromNode  string `json:"from_node"`
			ToNode    string `json:"to_node"`
			Mode      string `json:"mode"`
			State     string `json:"state"`
		} `json:"migrations"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.TaskID != taskID || len(out.Migrations) != 1 {
		t.Fatalf("migrations response = %+v", out)
	}
	m := out.Migrations[0]
	if m.ID == "" || m.TaskID != taskID || m.AttemptID != "att_1" ||
		m.FromNode != "node-a" || m.ToNode != "node-b" ||
		m.Mode != "logical" || m.State != "completed" {
		t.Fatalf("migration view = %+v", m)
	}

	rec = doJSON(t, f.srv, http.MethodGet, "/v1/tasks/tsk_missing/migrations", "", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing task status = %d body = %s", rec.Code, rec.Body.String())
	}
	empty := New(Deps{})
	rec = httptest.NewRecorder()
	empty.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tasks/tsk_x/migrations", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured store status = %d", rec.Code)
	}
}
