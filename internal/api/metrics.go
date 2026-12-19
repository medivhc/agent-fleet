package api

import (
	"net/http"
)

// handleMetrics renders the Prometheus text exposition (§12.2/§13.3). When no
// metrics sink is configured it returns 503 metrics_unavailable.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if s.deps.Metrics == nil {
		writeError(w, http.StatusServiceUnavailable, "metrics_unavailable",
			"metrics sink is not configured", true)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.deps.Metrics.Render(w)
}
