package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/results"
)

type attemptResultRequest struct {
	Status    string               `json:"status"`
	Summary   string               `json:"summary"`
	Output    json.RawMessage      `json:"output,omitempty"`
	Artifacts []domain.ArtifactRef `json:"artifacts,omitempty"`
	Usage     domain.Usage         `json:"usage"`
	Error     *domain.TaskError    `json:"error,omitempty"`
	SessionID string               `json:"session_id,omitempty"`
	TurnID    string               `json:"turn_id,omitempty"`
}

// handleAttemptResult is the node/dispatcher report path (§8.4/§9.1). It is
// idempotent: replaying the same terminal report returns the current task
// without scheduling another retry.
func (s *Server) handleAttemptResult(w http.ResponseWriter, r *http.Request) {
	if s.deps.Results == nil {
		writeError(w, http.StatusServiceUnavailable, "result_service_unavailable",
			"result aggregation is not configured", true)
		return
	}
	taskID := domain.TaskID(r.PathValue("id"))
	attemptID := domain.AttemptID(r.PathValue("attempt_id"))

	// Read at most one byte beyond the cap, like POST /v1/tasks, so every
	// oversized body maps to 413 payload_too_large regardless of how far it
	// exceeds the limit (http.MaxBytesReader errors early on larger bodies).
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxTaskBody+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "read body: "+err.Error(), false)
		return
	}
	if len(raw) > maxTaskBody {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB", false)
		return
	}
	var req attemptResultRequest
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

	state, err := parseAttemptStatus(req.Status)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}
	rep := results.Report{
		AttemptID: attemptID,
		State:     state,
		Result: domain.TaskResult{
			Summary:   req.Summary,
			Output:    req.Output,
			Artifacts: req.Artifacts,
		},
		Error:     req.Error,
		Usage:     req.Usage,
		SessionID: strings.TrimSpace(req.SessionID),
		TurnID:    strings.TrimSpace(req.TurnID),
	}

	task, err := s.deps.Results.ReportAttempt(r.Context(), taskID, rep)
	switch {
	case errors.Is(err, results.ErrAlreadyFinished):
		// The first report won; return the current snapshot as an idempotent 200.
		writeJSON(w, http.StatusOK, map[string]any{"task": newTaskView(task), "result": task.Result})
		return
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, http.StatusNotFound, "attempt_not_found", "task or attempt not found", false)
		return
	case errors.Is(err, domain.ErrInvalidTransition):
		writeError(w, http.StatusConflict, "invalid_transition", err.Error(), false)
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": newTaskView(task), "result": task.Result})
}

func parseAttemptStatus(raw string) (domain.AttemptState, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "succeeded":
		return domain.AttemptSucceeded, nil
	case "failed":
		return domain.AttemptFailed, nil
	case "cancelled":
		return domain.AttemptCancelled, nil
	case "lost":
		return domain.AttemptLost, nil
	default:
		return "", fmt.Errorf("status must be succeeded, failed, cancelled or lost")
	}
}
