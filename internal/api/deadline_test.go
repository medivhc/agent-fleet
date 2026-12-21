package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestCreateTaskAcceptsDeadline(t *testing.T) {
	srv, db := newTaskServer(t)
	deadline := time.Date(2030, 1, 2, 3, 4, 5, 0, time.FixedZone("CST", 8*3600))
	body, err := json.Marshal(map[string]any{
		"goal":     "finish before the deadline",
		"deadline": deadline.Format(time.RFC3339),
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", string(body), map[string]string{"X-Fleet-Issuer": "ci"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	created := decode[taskCreatedResponse](t, rec)

	stored, err := db.GetTask(context.Background(), domain.TaskID(created.ID))
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if stored.Deadline == nil || !stored.Deadline.Equal(deadline) {
		t.Fatalf("stored deadline = %v, want %v", stored.Deadline, deadline.UTC())
	}

	rec = doJSON(t, srv, http.MethodGet, "/v1/tasks/"+created.ID, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get status = %d body = %s", rec.Code, rec.Body.String())
	}
	detail := decode[taskDetailResponse](t, rec)
	if detail.Task.Deadline == nil || !detail.Task.Deadline.Equal(deadline) {
		t.Fatalf("task view deadline = %v, want %v", detail.Task.Deadline, deadline.UTC())
	}
	if !strings.HasSuffix(detail.Task.Deadline.Format(time.RFC3339), "Z") {
		t.Fatalf("task view deadline should be UTC, got %s", detail.Task.Deadline.Format(time.RFC3339))
	}
}

func TestCreateTaskRejectsInvalidDeadline(t *testing.T) {
	srv, db := newTaskServer(t)
	for _, body := range []string{
		`{"goal":"x","deadline":"tomorrow"}`,
		`{"goal":"x","deadline":12345}`,
	} {
		rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", body, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("body %s status = %d body = %s", body, rec.Code, rec.Body.String())
		}
		if got := decode[errorBody](t, rec); got.Error.Code != "invalid_request" {
			t.Fatalf("body %s error code = %q", body, got.Error.Code)
		}
	}
	tasks, _, err := db.ListTasks(context.Background(), domain.TaskFilter{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 0 {
		t.Fatalf("invalid deadline created tasks: %+v", tasks)
	}
}
