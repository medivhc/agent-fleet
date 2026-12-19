package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/medivhc/agent-fleet/internal/obs"
)

func TestMetricsEndpointRendersPrometheus(t *testing.T) {
	m := obs.NewPrometheusMetrics()
	m.Inc("fleet_tasks_total", map[string]string{"state": "succeeded"})
	m.Gauge("fleet_queue_depth", 7, nil)
	m.Observe("fleet_dispatch_latency_seconds", 0.25, map[string]string{"node": "node-a"})
	srv := New(Deps{Metrics: m})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"fleet_tasks_total{state=\"succeeded\"} 1",
		"fleet_queue_depth 7",
		"fleet_dispatch_latency_seconds_bucket{node=\"node-a\",le=\"+Inf\"} 1",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("body missing %q: %s", want, body)
		}
	}
	if strings.Contains(body, "fleet_queue_depth_bucket") {
		t.Fatalf("gauge rendered as histogram: %s", body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("content-type = %q", ct)
	}
}

func TestMetricsUnavailable(t *testing.T) {
	srv := New(Deps{})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/metrics", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestHealthzStartingAndDraining(t *testing.T) {
	srv := New(Deps{})
	srv.SetHealthState(HealthStarting)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("starting status = %d", rec.Code)
	}
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	if body["status"] != "starting" {
		t.Fatalf("starting body = %v", body)
	}
	srv.SetHealthState(HealthDraining)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining status = %d", rec.Code)
	}
}
