package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/store"
)

type artifactView struct {
	ID        string            `json:"id"`
	TaskID    string            `json:"task_id"`
	AttemptID string            `json:"attempt_id,omitempty"`
	Kind      string            `json:"kind"`
	URI       string            `json:"uri"`
	SHA256    string            `json:"sha256,omitempty"`
	Size      int64             `json:"size,omitempty"`
	Verified  bool              `json:"verified"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	CreatedAt time.Time         `json:"created_at"`
}

func newArtifactViews(recs []store.ArtifactRecord) []artifactView {
	out := make([]artifactView, 0, len(recs))
	for _, r := range recs {
		v := artifactView{
			ID:        r.ID,
			TaskID:    string(r.TaskID),
			Kind:      r.Kind,
			URI:       r.URI,
			SHA256:    r.SHA256,
			Size:      r.Size,
			Verified:  r.Verified,
			Metadata:  r.Metadata,
			CreatedAt: r.CreatedAt,
		}
		if r.AttemptID != nil {
			v.AttemptID = string(*r.AttemptID)
		}
		out = append(out, v)
	}
	return out
}

// handleListArtifacts returns the declared artifact references for a task
// (§9.2). References are recorded when an attempt reports a terminal result;
// fleet never fetches them, so Verified stays false. Listing is paginated like
// every other collection (§12.1): limit defaults to 50, caps at 200, and
// next_after carries the (created_at, id) cursor.
func (s *Server) handleListArtifacts(w http.ResponseWriter, r *http.Request) {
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
	q := r.URL.Query()
	limit, err := parseLimit(q.Get("limit"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}
	page, err := s.deps.Store.ListArtifactsPage(r.Context(), taskID, strings.TrimSpace(q.Get("after")), limit)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusBadRequest, "invalid_cursor", "after artifact not found", false)
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"task_id":    string(taskID),
		"artifacts":  newArtifactViews(page.Records),
		"next_after": page.NextAfter,
		"links": map[string]string{
			"self":   "/v1/tasks/" + string(taskID) + "/artifacts",
			"task":   "/v1/tasks/" + string(taskID),
			"events": "/v1/tasks/" + string(taskID) + "/events",
		},
	})
}
