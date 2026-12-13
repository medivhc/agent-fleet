// Package api is the HTTP control plane. In W-02 it only serves health/version
// and returns a typed 501 for the task/node/SSE endpoints that W-10/W-11 fill
// in. Handlers validate and enqueue; they never dispatch or change task state
// directly.
package api

import (
	"encoding/json"
	"net/http"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/scheduler"
	"github.com/medivhc/agent-fleet/internal/store"
)

// Deps are the server collaborators. Nil services are tolerated for health
// checks so doctor/tests can construct a server before the scheduler exists.
type Deps struct {
	Store     store.Store
	Scheduler scheduler.Service
	Registry  registry.Registry
	Clock     domain.Clock
	Version   string
}

// Server owns the HTTP routes.
type Server struct {
	deps Deps
	mux  *http.ServeMux
}

// New builds the route table.
func New(deps Deps) *Server {
	s := &Server{deps: deps, mux: http.NewServeMux()}
	s.routes()
	return s
}

// Handler returns the root handler.
func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes() {
	s.mux.HandleFunc("GET /v1/healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /v1/version", s.handleVersion)

	// >>> W-10 TODO: GET/POST /v1/nodes, POST /v1/nodes/{id}/resume
	// >>> W-11 TODO: POST/GET /v1/tasks, GET /v1/tasks/{id}, cancel/retry, events/SSE
	// >>> W-12 TODO: task result/attempt summaries
	s.mux.HandleFunc("/v1/", s.handleNotImplemented)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleVersion(w http.ResponseWriter, _ *http.Request) {
	v := s.deps.Version
	if v == "" {
		v = "dev"
	}
	writeJSON(w, http.StatusOK, map[string]string{"version": v})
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
