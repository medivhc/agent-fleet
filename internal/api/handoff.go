package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/migration"
	"github.com/medivhc/agent-fleet/internal/runtime"
)

type handoffRequest struct {
	ToNode   string `json:"to_node"`
	FromNode string `json:"from_node,omitempty"`
	Mode     string `json:"mode,omitempty"` // logical|physical; empty keeps the migrator default
}

// handleHandoff implements POST /v1/tasks/{id}/handoff (§10.4/§12.2): force a
// logical session handoff to a named healthy node. The migrator owns all state
// changes; the handler only validates and maps errors.
func (s *Server) handleHandoff(w http.ResponseWriter, r *http.Request) {
	taskID := domain.TaskID(r.PathValue("id"))
	if s.deps.Store == nil {
		writeError(w, http.StatusServiceUnavailable, "task_service_unavailable",
			"task persistence is not configured", true)
		return
	}
	if s.deps.Migrator == nil {
		writeError(w, http.StatusServiceUnavailable, "migration_service_unavailable",
			"session migration is not configured", true)
		return
	}

	// Match the shared 1 MiB body contract: read one byte past the cap and
	// always answer 413 payload_too_large when it is exceeded.
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxTaskBody+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "read body: "+err.Error(), false)
		return
	}
	if len(raw) > maxTaskBody {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB", false)
		return
	}
	var req handoffRequest
	if len(bytes.TrimSpace(raw)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "decode body: "+err.Error(), false)
			return
		}
		if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, "invalid_request", "body must contain exactly one JSON object", false)
			return
		}
	}
	toID := domain.NodeID(strings.TrimSpace(req.ToNode))
	if toID == "" {
		writeError(w, http.StatusBadRequest, "invalid_request", "to_node is required", false)
		return
	}
	mode := ""
	switch strings.ToLower(strings.TrimSpace(req.Mode)) {
	case "":
	case string(domain.MigrationLogical):
		mode = string(domain.MigrationLogical)
	case string(domain.MigrationPhysical):
		mode = string(domain.MigrationPhysical)
	default:
		writeError(w, http.StatusBadRequest, "invalid_request", "mode must be logical or physical", false)
		return
	}

	t, err := s.deps.Store.GetTask(r.Context(), taskID)
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task_not_found", "task not found", false)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}

	fromID := domain.NodeID(strings.TrimSpace(req.FromNode))
	if fromID == "" {
		if t.AssignedNode != nil {
			fromID = *t.AssignedNode
		} else if attempts, lerr := s.deps.Store.ListAttempts(r.Context(), t.ID); lerr == nil && len(attempts) > 0 {
			fromID = attempts[len(attempts)-1].NodeID
		}
	}
	if fromID == "" {
		writeError(w, http.StatusConflict, "no_source_node", "task has no source node to migrate from", false)
		return
	}

	fromNode, err := s.deps.Store.GetNode(r.Context(), fromID)
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "source_node_not_found", "source node not found", false)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	toNode, err := s.deps.Store.GetNode(r.Context(), toID)
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, http.StatusNotFound, "target_node_not_found", "target node not found", false)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}

	plan, err := s.deps.Migrator.Plan(r.Context(), t, fromNode, toNode)
	if err != nil {
		writeMigrationError(w, err)
		return
	}
	if mode != "" {
		plan.Mode = domain.MigrationMode(mode)
	}
	res, err := s.deps.Migrator.Execute(r.Context(), plan)
	if err != nil {
		if s.deps.Metrics != nil {
			mode := string(plan.Mode)
			if mode == "" {
				mode = string(domain.MigrationLogical)
			}
			s.deps.Metrics.Inc("fleet_migration_total", map[string]string{
				"mode":   mode,
				"result": "failed",
			})
		}
		writeMigrationError(w, err)
		return
	}
	if s.deps.Metrics != nil {
		s.deps.Metrics.Inc("fleet_migration_total", map[string]string{
			"mode":   string(res.Mode),
			"result": "ok",
		})
	}
	s.recordAudit(r, "task.handoff", &taskID, &toID, map[string]any{
		"from_node":    string(fromNode.ID),
		"to_node":      string(toNode.ID),
		"mode":         string(res.Mode),
		"migration_id": string(res.MigrationID),
		"new_attempt":  res.NewAttemptNo,
		"reused":       res.Reused,
	})
	writeJSON(w, http.StatusAccepted, map[string]any{
		"task_id":         string(t.ID),
		"migration_id":    string(res.MigrationID),
		"mode":            res.Mode,
		"from_node":       string(fromNode.ID),
		"to_node":         string(toNode.ID),
		"new_attempt_id":  string(res.NewAttemptID),
		"new_attempt_no":  res.NewAttemptNo,
		"new_session_id":  res.NewSessionID,
		"new_turn_id":     res.NewTurnID,
		"workspace_moved": res.WorkspaceMoved,
		"reused":          res.Reused,
		"links": map[string]string{
			"self":     "/v1/tasks/" + string(t.ID),
			"events":   "/v1/tasks/" + string(t.ID) + "/events",
			"attempts": "/v1/tasks/" + string(t.ID) + "/attempts",
		},
	})
}

func writeMigrationError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "task, attempt or node not found", false)
	case errors.Is(err, migration.ErrSameNode):
		writeError(w, http.StatusBadRequest, "same_node", err.Error(), false)
	case errors.Is(err, migration.ErrTargetUnhealthy):
		writeError(w, http.StatusConflict, "target_unhealthy", err.Error(), false)
	case errors.Is(err, migration.ErrCapabilityMismatch):
		writeError(w, http.StatusConflict, "capability_mismatch", err.Error(), false)
	case errors.Is(err, migration.ErrVersionMismatch):
		writeError(w, http.StatusConflict, "version_mismatch", err.Error(), false)
	case errors.Is(err, migration.ErrMigrationDisabled):
		writeError(w, http.StatusConflict, "migration_disabled", err.Error(), false)
	case errors.Is(err, migration.ErrNoAttempt):
		writeError(w, http.StatusConflict, "no_attempt", err.Error(), false)
	case errors.Is(err, domain.ErrInvalidTransition):
		writeError(w, http.StatusConflict, "invalid_transition", err.Error(), false)
	case errors.Is(err, domain.ErrConflict):
		writeError(w, http.StatusConflict, "conflict", err.Error(), true)
	case errors.Is(err, runtime.ErrPhysicalUnsupported):
		writeError(w, http.StatusNotImplemented, "physical_migration_unsupported", err.Error(), false)
	case errors.Is(err, domain.ErrNotImplemented):
		writeError(w, http.StatusNotImplemented, "not_implemented", err.Error(), false)
	default:
		writeError(w, http.StatusBadGateway, "migration_failed", err.Error(), true)
	}
}
