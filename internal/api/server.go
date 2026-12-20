// Package api is the HTTP control plane. It serves health/version, node
// management, task/event/handoff, and audit endpoints behind bearer auth
// (when configured). Handlers validate and delegate; they never dispatch or
// change task state directly.
package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"

	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/migration"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/scheduler"
	"github.com/medivhc/agent-fleet/internal/store"
)

// Deps are the server collaborators. Nil services are tolerated for health
// checks so doctor/tests can construct a server before the scheduler exists.
type Deps struct {
	Store     store.Store
	Scheduler scheduler.Service
	Registry  registry.Registry
	Results   *results.Service
	Migrator  migration.Migrator
	Audit     audit.Recorder
	Clock     domain.Clock
	IDs       domain.IDGenerator
	// CoordinatorID is the configured coordinator identity surfaced by
	// /v1/healthz (§12.7); empty omits the field.
	CoordinatorID string
	Version       string
	Commit        string
	BuildDate     string
	AuthToken     string
	MaxQueue      int
	Logger        *slog.Logger
	Metrics       obs.Metrics
}

// Server owns the HTTP routes.
type Server struct {
	deps Deps
	mux  *http.ServeMux
	http http.Handler

	healthMu    sync.Mutex
	healthState HealthState
}

// New builds the route table.
func New(deps Deps) *Server {
	s := &Server{deps: deps, mux: http.NewServeMux(), healthState: HealthReady}
	s.routes()
	s.http = requestIDMiddleware(requestLogMiddleware(deps.Logger, s.withAuth(s.mux)))
	return s
}

// Handler returns the root handler.
func (s *Server) Handler() http.Handler { return s.http }

func (s *Server) routes() {
	s.mux.HandleFunc("GET /v1/healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /v1/version", s.handleVersion)
	s.mux.HandleFunc("GET /v1/nodes", s.handleListNodes)
	s.mux.HandleFunc("POST /v1/nodes/{id}/drain", s.handleDrainNode)
	s.mux.HandleFunc("POST /v1/nodes/{id}/resume", s.handleResumeNode)
	s.mux.HandleFunc("POST /v1/tasks", s.handleCreateTask)
	s.mux.HandleFunc("GET /v1/tasks", s.handleListTasks)
	s.mux.HandleFunc("GET /v1/tasks/{id}", s.handleGetTask)
	s.mux.HandleFunc("GET /v1/tasks/{id}/platoon", s.handlePlatoonTaskSnapshot)
	s.mux.HandleFunc("GET /v1/tasks/{id}/attempts", s.handleListAttempts)
	s.mux.HandleFunc("GET /v1/tasks/{id}/events", s.handleTaskEvents)
	s.mux.HandleFunc("GET /v1/tasks/{id}/migrations", s.handleListMigrations)
	s.mux.HandleFunc("GET /v1/tasks/{id}/artifacts", s.handleListArtifacts)
	s.mux.HandleFunc("POST /v1/tasks/{id}/cancel", s.handleCancelTask)
	s.mux.HandleFunc("POST /v1/tasks/{id}/retry", s.handleRetryTask)
	s.mux.HandleFunc("POST /v1/tasks/{id}/attempts/{attempt_id}/result", s.handleAttemptResult)
	s.mux.HandleFunc("POST /v1/tasks/{id}/handoff", s.handleHandoff)
	s.mux.HandleFunc("GET /v1/audit/verify", s.handleAuditVerify)
	s.mux.HandleFunc("GET /v1/audit/events", s.handleAuditEvents)
	s.mux.HandleFunc("GET /v1/metrics", s.handleMetrics)

	// Dispatch/reconcile is internal to the scheduler; HTTP exposes commands,
	// result reports and handoff only.
	s.mux.HandleFunc("/v1/", s.handleNotImplemented)
}

// versionResponse is the GET /v1/version body from §12.2: version, commit,
// build date and the SQLite schema version operators use to spot a stale
// database during upgrades.
type versionResponse struct {
	Version       string `json:"version"`
	Commit        string `json:"commit,omitempty"`
	BuildDate     string `json:"build_date,omitempty"`
	SchemaVersion int    `json:"schema_version"`
}

func (s *Server) handleVersion(w http.ResponseWriter, r *http.Request) {
	body := versionResponse{
		Version:   s.deps.Version,
		Commit:    s.deps.Commit,
		BuildDate: s.deps.BuildDate,
	}
	if body.Version == "" {
		body.Version = "dev"
	}
	if s.deps.Store != nil {
		v, err := s.deps.Store.SchemaVersion(r.Context())
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
			return
		}
		body.SchemaVersion = v
	}
	writeJSON(w, http.StatusOK, body)
}

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	if s.deps.Registry == nil {
		writeError(w, http.StatusServiceUnavailable, "registry_unavailable",
			"node registry is not configured", true)
		return
	}
	nodes, err := s.deps.Registry.Snapshot(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

func (s *Server) handleDrainNode(w http.ResponseWriter, r *http.Request) {
	s.drainNode(w, r)
}

func (s *Server) handleResumeNode(w http.ResponseWriter, r *http.Request) {
	s.markNode(w, r, domain.NodePending)
}

// markNode applies an operator transition and returns the refreshed node. The
// transition itself is owned by registry.Mark; handlers never edit status.
func (s *Server) markNode(w http.ResponseWriter, r *http.Request, target domain.NodeStatus) {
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
	if err := s.deps.Registry.Mark(r.Context(), id, target, "api"); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "node_not_found", "node not found", false)
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error(), true)
		return
	}
	if s.deps.Store != nil {
		if n, err := s.deps.Store.GetNode(r.Context(), id); err == nil {
			writeJSON(w, http.StatusAccepted, map[string]any{"node": n})
			return
		}
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"node": map[string]any{"id": id, "status": target},
	})
}

func (s *Server) handleNotImplemented(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusNotImplemented, "not_implemented",
		"endpoint "+r.Method+" "+r.URL.Path+" lands in a later work item", false)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

func writeError(w http.ResponseWriter, status int, code, message string, retryable bool) {
	writeJSON(w, status, errorBody{Error: errorDetail{
		Code:      code,
		Message:   message,
		Retryable: retryable,
	}})
}
