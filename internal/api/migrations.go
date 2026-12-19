package api

import (
	"errors"
	"net/http"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

type migrationView struct {
	ID          string     `json:"id"`
	TaskID      string     `json:"task_id"`
	AttemptID   string     `json:"attempt_id,omitempty"`
	FromNode    string     `json:"from_node"`
	ToNode      string     `json:"to_node"`
	Mode        string     `json:"mode"`
	State       string     `json:"state"`
	BundleRef   string     `json:"bundle_ref,omitempty"`
	LastError   string     `json:"last_error,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

// handleListMigrations lists a task's logical handoff history, including
// automatic failover migrations, for operator visibility (W-18).
func (s *Server) handleListMigrations(w http.ResponseWriter, r *http.Request) {
	if s.deps.Store == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}
	taskID := domain.TaskID(r.PathValue("id"))
	if _, err := s.deps.Store.GetTask(r.Context(), taskID); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "task_not_found", "task not found", false)
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	migs, err := s.deps.Store.ListMigrations(r.Context(), taskID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	out := make([]migrationView, 0, len(migs))
	for _, m := range migs {
		view := migrationView{
			ID:          string(m.ID),
			TaskID:      string(m.TaskID),
			FromNode:    string(m.FromNode),
			ToNode:      string(m.ToNode),
			Mode:        string(m.Mode),
			State:       string(m.State),
			BundleRef:   m.BundleRef,
			LastError:   m.LastError,
			CreatedAt:   m.CreatedAt,
			UpdatedAt:   m.UpdatedAt,
			CompletedAt: m.CompletedAt,
		}
		if m.AttemptID != nil {
			view.AttemptID = string(*m.AttemptID)
		}
		out = append(out, view)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"task_id":    string(taskID),
		"migrations": out,
		"links": map[string]string{
			"self":   "/v1/tasks/" + string(taskID) + "/migrations",
			"task":   "/v1/tasks/" + string(taskID),
			"events": "/v1/tasks/" + string(taskID) + "/events",
		},
	})
}
