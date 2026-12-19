package api

import (
	"errors"
	"net/http"
	"strings"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime/platoon"
)

// handlePlatoonTaskSnapshot is the platoon-facing polling view (§12.8). It
// returns only platoon's task snapshot vocabulary (id/status/result/error);
// fleet attempts, node assignments, leases and session references stay
// internal to the control plane.
func (s *Server) handlePlatoonTaskSnapshot(w http.ResponseWriter, r *http.Request) {
	if s.deps.Store == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}
	id := domain.TaskID(r.PathValue("id"))
	t, err := s.deps.Store.GetTask(r.Context(), id)
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task_not_found", "task not found", false)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	writeJSON(w, http.StatusOK, platoon.FleetSnapshot(t))
}

// isPlatoonRequest reports whether the caller asked for the reduced platoon
// view. The dedicated /v1/tasks/{id}/platoon route always uses it; the plain
// detail route switches when the trusted issuer header or view=platoon says
// the caller is platoon.
func isPlatoonRequest(r *http.Request) bool {
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Fleet-Issuer")), "platoon") {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("view")), "platoon")
}
