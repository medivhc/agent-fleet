package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// healthzBody mirrors the documented GET /v1/healthz shape (§12.7).
type healthzBody struct {
	Status        string         `json:"status"`
	CoordinatorID string         `json:"coordinator_id"`
	SchemaVersion *int           `json:"schema_version"`
	Nodes         map[string]int `json:"nodes"`
	Queue         map[string]int `json:"queue"`
	Time          string         `json:"time"`
}

func getHealthz(t *testing.T, srv *Server) (int, healthzBody) {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/healthz", nil))
	var body healthzBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return rec.Code, body
}

func TestHealthzReportsCoordinatorAndSchema(t *testing.T) {
	srv, _ := newTaskServer(t)
	srv.deps.CoordinatorID = "fleet-a"

	code, body := getHealthz(t, srv)
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if body.Status != "ok" {
		t.Fatalf("status = %q", body.Status)
	}
	if body.CoordinatorID != "fleet-a" {
		t.Fatalf("coordinator_id = %q", body.CoordinatorID)
	}
	if body.SchemaVersion == nil || *body.SchemaVersion <= 0 {
		t.Fatalf("schema_version = %v", body.SchemaVersion)
	}
	if body.Time == "" {
		t.Fatal("time is empty")
	}
}

func TestHealthzQueueRunningCountsActiveTasks(t *testing.T) {
	srv, db := newTaskServer(t)

	// One queued task, one running task, one terminal task.
	queued := createChild(t, srv, "", "queued goal")
	running := createChild(t, srv, "", "running goal")
	done := createChild(t, srv, "", "done goal")
	walkTaskStates(t, db, running, []domain.TaskState{
		domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning,
	})
	walkTaskStates(t, db, done, []domain.TaskState{
		domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning,
		domain.TaskAggregating, domain.TaskSucceeded,
	})

	_, body := getHealthz(t, srv)
	if body.Queue["queued"] != 1 {
		t.Fatalf("queue.queued = %d, want 1 (%s)", body.Queue["queued"], queued)
	}
	if body.Queue["running"] != 1 {
		t.Fatalf("queue.running = %d, want 1 (%s)", body.Queue["running"], running)
	}
}

func TestHealthzOmitsEmptyCoordinatorID(t *testing.T) {
	srv := New(Deps{Version: "test"})
	code, body := getHealthz(t, srv)
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if body.CoordinatorID != "" {
		t.Fatalf("coordinator_id = %q, want omitted", body.CoordinatorID)
	}
	if body.SchemaVersion != nil {
		t.Fatalf("schema_version = %v, want omitted without a store", *body.SchemaVersion)
	}
}
