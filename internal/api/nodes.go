package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// drainRequest is the optional POST /v1/nodes/{id}/drain body (§12.6). An
// absent body means "drain only": running attempts finish on their own.
type drainRequest struct {
	CancelRunning bool `json:"cancel_running"`
}

// drainNode implements POST /v1/nodes/{id}/drain. It always moves the node to
// draining (no new claims), and with cancel_running=true it also cancels the
// tasks that currently hold an attempt on that node. Cancellation goes through
// the scheduler so the runtime session is cancelled and the usual
// task.cancelled event/audit/metrics path runs; the handler never edits task
// state itself.
func (s *Server) drainNode(w http.ResponseWriter, r *http.Request) {
	id := domain.NodeID(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "invalid_request", "node id is required", false)
		return
	}
	if s.deps.Registry == nil {
		writeError(w, http.StatusServiceUnavailable, "registry_unavailable",
			"node registry is not configured", true)
		return
	}

	req, err := decodeDrainRequest(w, r)
	if err != nil {
		if errors.Is(err, errRequestBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large",
				"request body exceeds 1 MiB", false)
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}

	if err := s.deps.Registry.Mark(r.Context(), id, domain.NodeDraining, "api"); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "node_not_found", "node not found", false)
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}

	resp := map[string]any{"node_id": string(id), "status": domain.NodeDraining}
	if req.CancelRunning {
		cancelled, tasks, err := s.cancelNodeRunning(r, id)
		if err != nil {
			// The drain itself already took effect; report the partial failure
			// so the operator can retry the cancellation.
			writeError(w, http.StatusInternalServerError, "cancel_running_failed", err.Error(), true)
			return
		}
		resp["cancel_running"] = true
		resp["cancelled_tasks"] = cancelled
		resp["task_ids"] = tasks
	}
	if s.deps.Store != nil {
		if n, err := s.deps.Store.GetNode(r.Context(), id); err == nil {
			resp["node"] = n
		}
	}
	writeJSON(w, http.StatusAccepted, resp)
}

// cancelNodeRunning cancels every task with an active attempt on the node and
// returns the number of cancelled tasks plus their ids.
func (s *Server) cancelNodeRunning(r *http.Request, id domain.NodeID) (int, []string, error) {
	if s.deps.Store == nil {
		return 0, nil, errors.New("task persistence is not configured")
	}
	if s.deps.Scheduler == nil {
		return 0, nil, errors.New("scheduler is not configured")
	}
	taskIDs, err := s.deps.Store.ListNodeActiveTaskIDs(r.Context(), id)
	if err != nil {
		return 0, nil, err
	}
	cancelled := 0
	ids := make([]string, 0, len(taskIDs))
	for _, taskID := range taskIDs {
		n, cerr := s.deps.Scheduler.Cancel(r.Context(), taskID)
		if cerr != nil {
			if errors.Is(cerr, domain.ErrNotFound) {
				continue
			}
			return cancelled, ids, cerr
		}
		cancelled += n
		ids = append(ids, string(taskID))
	}
	s.recordAudit(r, "node.drain_cancel_running", nil, &id, map[string]any{
		"cancelled_tasks": cancelled, "task_ids": ids,
	})
	return cancelled, ids, nil
}

var errRequestBodyTooLarge = errors.New("request body exceeds 1 MiB")

// decodeDrainRequest accepts an empty body or a single JSON object. Unknown
// fields are rejected so a typo in cancel_running cannot silently leave tasks
// running. Bodies over the shared 1 MiB cap return errRequestBodyTooLarge so
// the handler can answer 413 payload_too_large like the other write endpoints.
func decodeDrainRequest(w http.ResponseWriter, r *http.Request) (drainRequest, error) {
	var req drainRequest
	if r.Body == nil {
		return req, nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxTaskBody+1))
	if err != nil {
		return req, errors.New("read body: " + err.Error())
	}
	if len(raw) > maxTaskBody {
		return req, errRequestBodyTooLarge
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return req, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return req, errors.New("decode body: " + err.Error())
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return req, errors.New("body must contain exactly one JSON object")
	}
	return req, nil
}
