package api

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// HealthState is the coordinator readiness state surfaced by /v1/healthz.
type HealthState int

const (
	HealthStarting HealthState = iota
	HealthReady
	HealthDraining
)

// healthStateString maps HealthState to the wire vocabulary from DESIGN §12.2.
func (s HealthState) String() string {
	switch s {
	case HealthReady:
		return "ok"
	case HealthDraining:
		return "draining"
	default:
		return "starting"
	}
}

// HTTPStatus returns the status code for a health state.
func (s HealthState) HTTPStatus() int {
	if s == HealthReady {
		return http.StatusOK
	}
	return http.StatusServiceUnavailable
}

// SetHealthState stores the coordinator readiness on the server. It is safe to
// call from the coord lifecycle.
func (s *Server) SetHealthState(state HealthState) {
	s.healthMu.Lock()
	defer s.healthMu.Unlock()
	s.healthState = state
}

func (s *Server) healthStateValue() HealthState {
	s.healthMu.Lock()
	defer s.healthMu.Unlock()
	return s.healthState
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	state := s.healthStateValue()
	status := state.HTTPStatus()
	body := map[string]any{
		"status": state.String(),
		"time":   time.Now().UTC(),
	}
	if s.deps.Version != "" {
		body["version"] = s.deps.Version
	}
	if s.deps.CoordinatorID != "" {
		body["coordinator_id"] = s.deps.CoordinatorID
	}
	if s.deps.Store != nil {
		if v, err := s.deps.Store.SchemaVersion(r.Context()); err == nil {
			body["schema_version"] = v
		}
	}
	if s.deps.Store != nil && s.deps.Registry != nil {
		nodes, err := s.deps.Registry.Snapshot(r.Context())
		if err == nil {
			counts := map[string]int{}
			for _, n := range nodes {
				counts[string(n.Status)]++
			}
			body["nodes"] = counts
		}
	}
	if s.deps.Store != nil {
		queue := map[string]int{}
		if tasks, _, err := s.deps.Store.ListTasks(r.Context(), domain.TaskFilter{State: domain.TaskQueued, Limit: 200}); err == nil {
			queue["queued"] = len(tasks)
		}
		// running counts tasks actually occupying execution capacity
		// (scheduled/dispatching/running), matching CountActiveTasksByIssuer
		// and the fleet_tasks_inflight definition rather than attempt rows.
		running := 0
		for _, st := range []domain.TaskState{domain.TaskScheduled, domain.TaskDispatching, domain.TaskRunning} {
			tasks, _, err := s.deps.Store.ListTasks(r.Context(), domain.TaskFilter{State: st, Limit: 200})
			if err != nil {
				continue
			}
			running += len(tasks)
		}
		queue["running"] = running
		body["queue"] = queue
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
