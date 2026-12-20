package api

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// createChild submits a child task through the real handler so the parent link,
// root id and task.created event all go through the production path. An empty
// parentID creates a root task.
func createChild(t *testing.T, srv *Server, parentID, goal string) string {
	t.Helper()
	body := fmt.Sprintf(`{"goal":%q,"parent_id":%q}`, goal, parentID)
	rec := doJSON(t, srv, http.MethodPost, "/v1/tasks", body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create child status = %d body = %s", rec.Code, rec.Body.String())
	}
	return decode[taskCreatedResponse](t, rec).ID
}

// walkTaskStates moves a queued task along the legal §5.2 path so a test can
// reach a terminal state without going through a real dispatcher.
func walkTaskStates(t *testing.T, db interface {
	GetTask(context.Context, domain.TaskID) (domain.Task, error)
	UpdateTask(context.Context, domain.TaskID, int64, func(*domain.Task) error) error
}, taskID string, states []domain.TaskState) {
	t.Helper()
	ctx := context.Background()
	for _, state := range states {
		cur, err := db.GetTask(ctx, domain.TaskID(taskID))
		if err != nil {
			t.Fatalf("GetTask %s: %v", taskID, err)
		}
		if err := db.UpdateTask(ctx, cur.ID, cur.Version, func(task *domain.Task) error {
			task.State = state
			return nil
		}); err != nil {
			t.Fatalf("UpdateTask %s -> %s: %v", taskID, state, err)
		}
	}
}

func TestTaskDetailIncludesChildrenSummary(t *testing.T) {
	srv, db := newTaskServer(t)

	parent := createChild(t, srv, "", "parent goal")
	first := createChild(t, srv, parent, "first child")
	second := createChild(t, srv, parent, "second child")

	// Give the first child a finished result so the summary projection is
	// exercised end to end, not just the state field.
	walkTaskStates(t, db, first, []domain.TaskState{
		domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning, domain.TaskAggregating,
	})
	ctx := context.Background()
	cur, err := db.GetTask(ctx, domain.TaskID(first))
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if err := db.UpdateTask(ctx, cur.ID, cur.Version, func(task *domain.Task) error {
		now := time.Now().UTC()
		task.State = domain.TaskSucceeded
		task.Result = &domain.TaskResult{
			Status:     domain.ResultSucceeded,
			Summary:    "child one finished",
			Attempt:    1,
			FinishedAt: now,
		}
		task.FinishedAt = &now
		return nil
	}); err != nil {
		t.Fatalf("UpdateTask: %v", err)
	}

	rec := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+parent, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("detail status = %d body = %s", rec.Code, rec.Body.String())
	}
	detail := decode[taskDetailResponse](t, rec)
	if detail.Task.ID != parent {
		t.Fatalf("detail task = %+v", detail.Task)
	}
	if len(detail.Children) != 2 {
		t.Fatalf("children = %+v", detail.Children)
	}
	// Ordering is (created_at, task_id); ids are random, so two children
	// created in the same millisecond may legitimately swap. Match by id.
	byID := map[domain.TaskID]domain.ChildResult{}
	for _, c := range detail.Children {
		byID[c.TaskID] = c
	}
	if got := byID[domain.TaskID(first)]; got.Status != domain.TaskSucceeded || got.Summary != "child one finished" {
		t.Fatalf("first child summary = %+v", got)
	}
	if got := byID[domain.TaskID(second)]; got.Status != domain.TaskQueued {
		t.Fatalf("second child summary = %+v", got)
	}
	if detail.ChildrenTruncated {
		t.Fatalf("children_truncated should be false for 2 children")
	}

	// A leaf task carries no children key at all (omitempty).
	leaf := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+first, "", nil)
	if leaf.Code != http.StatusOK {
		t.Fatalf("leaf status = %d", leaf.Code)
	}
	leafDetail := decode[taskDetailResponse](t, leaf)
	if len(leafDetail.Children) != 0 || leafDetail.ChildrenTruncated {
		t.Fatalf("leaf children = %+v truncated=%v", leafDetail.Children, leafDetail.ChildrenTruncated)
	}
}

func TestTaskDetailChildrenSummaryIsBounded(t *testing.T) {
	srv, _ := newTaskServer(t)

	parent := createChild(t, srv, "", "fan-out parent")
	for i := 0; i < maxDetailChildren+5; i++ {
		createChild(t, srv, parent, fmt.Sprintf("child %03d", i))
	}

	rec := doJSON(t, srv, http.MethodGet, "/v1/tasks/"+parent, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("detail status = %d body = %s", rec.Code, rec.Body.String())
	}
	detail := decode[taskDetailResponse](t, rec)
	if len(detail.Children) != maxDetailChildren {
		t.Fatalf("children = %d, want %d", len(detail.Children), maxDetailChildren)
	}
	if !detail.ChildrenTruncated {
		t.Fatalf("children_truncated should be true when the fan-out exceeds the cap")
	}

	// The full child list stays reachable through the paginated task list, so
	// truncation never hides data.
	list := doJSON(t, srv, http.MethodGet, "/v1/tasks?parent_id="+parent+"&limit=200", "", nil)
	if list.Code != http.StatusOK {
		t.Fatalf("list status = %d body = %s", list.Code, list.Body.String())
	}
	page := decode[listTasksResponse](t, list)
	if len(page.Tasks) != 200 || page.NextAfter == "" {
		t.Fatalf("first page = %d tasks next=%q", len(page.Tasks), page.NextAfter)
	}
}
