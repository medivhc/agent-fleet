package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/domain"
)

type auditEventView struct {
	Seq      int64           `json:"seq"`
	TS       time.Time       `json:"ts"`
	Actor    string          `json:"actor"`
	Action   string          `json:"action"`
	TaskID   *string         `json:"task_id,omitempty"`
	NodeID   *string         `json:"node_id,omitempty"`
	Detail   json.RawMessage `json:"detail"`
	PrevHash string          `json:"prev_hash"`
	Hash     string          `json:"hash"`
}

// handleAuditVerify implements GET /v1/audit/verify (§13.2). A broken chain is
// reported as 200 with ok=false and the first broken sequence.
func (s *Server) handleAuditVerify(w http.ResponseWriter, r *http.Request) {
	if s.deps.Audit == nil {
		writeError(w, http.StatusServiceUnavailable, "audit_unavailable",
			"audit recorder is not configured", true)
		return
	}
	res, err := s.deps.Audit.Verify(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	// Publish the chain state for Prometheus alerting (§13.3 "audit chain
	// broken"); startup verification also seeds the gauge once at boot.
	if s.deps.Metrics != nil {
		ok := 0.0
		if res.OK {
			ok = 1.0
		}
		s.deps.Metrics.Gauge("fleet_audit_chain_ok", ok, nil)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         res.OK,
		"events":     res.Events,
		"head_hash":  res.HeadHash,
		"broken_seq": res.BrokenSeq,
		"reason":     res.Reason,
	})
}

// handleAuditEvents is an operator-oriented paginated audit listing.
func (s *Server) handleAuditEvents(w http.ResponseWriter, r *http.Request) {
	if s.deps.Audit == nil {
		writeError(w, http.StatusServiceUnavailable, "audit_unavailable",
			"audit recorder is not configured", true)
		return
	}
	q := r.URL.Query()
	after := int64(0)
	if raw := q.Get("after"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			writeError(w, http.StatusBadRequest, "invalid_request", "after must be a non-negative integer", false)
			return
		}
		after = v
	}
	limit, err := parseLimit(q.Get("limit"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error(), false)
		return
	}
	events, next, err := s.deps.Audit.List(r.Context(), after, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	views := make([]auditEventView, 0, len(events))
	for _, e := range events {
		view := auditEventView{
			Seq: e.Seq, TS: e.TS, Actor: e.Actor, Action: e.Action,
			Detail: e.Detail, PrevHash: e.PrevHash, Hash: e.Hash,
		}
		if e.TaskID != nil {
			v := string(*e.TaskID)
			view.TaskID = &v
		}
		if e.NodeID != nil {
			v := string(*e.NodeID)
			view.NodeID = &v
		}
		views = append(views, view)
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": views, "next_after": next})
}

func (s *Server) recordAudit(r *http.Request, action string, taskID *domain.TaskID, nodeID *domain.NodeID, detail map[string]any) {
	if s.deps.Audit == nil {
		return
	}
	raw := json.RawMessage(`{}`)
	if detail != nil {
		if b, err := json.Marshal(detail); err == nil {
			raw = b
		}
	}
	now := time.Now().UTC()
	if s.deps.Clock != nil {
		now = s.deps.Clock.Now().UTC()
	}
	_ = s.deps.Audit.Append(r.Context(), audit.Event{
		TS:     now,
		Actor:  requestActor(r),
		Action: action,
		TaskID: taskID,
		NodeID: nodeID,
		Detail: raw,
	})
}
