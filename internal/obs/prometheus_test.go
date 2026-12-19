package obs

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func renderMetrics(t *testing.T, m *prometheusMetrics) string {
	t.Helper()
	var buf bytes.Buffer
	m.Render(&buf)
	return buf.String()
}

func TestPrometheusRender(t *testing.T) {
	m := NewPrometheusMetrics().(*prometheusMetrics)
	m.Inc("fleet_tasks_total", map[string]string{"state": "succeeded"})
	m.Inc("fleet_tasks_total", map[string]string{"state": "succeeded"})
	m.Inc("fleet_tasks_total", map[string]string{"state": "failed"})
	m.Gauge("fleet_tasks_inflight", 3, nil)
	m.Gauge("fleet_tasks_inflight", 2, nil)
	m.Gauge("fleet_node_healthy", 1, map[string]string{"node": "node-a"})
	m.Observe("fleet_dispatch_latency_seconds", 0.12, map[string]string{"node": "node-a"})
	m.Since("fleet_dispatch_latency_seconds", time.Now().Add(-10*time.Millisecond), map[string]string{"node": "node-b"})

	out := renderMetrics(t, m)
	for _, want := range []string{
		"# TYPE fleet_tasks_total counter",
		"fleet_tasks_total{state=\"failed\"} 1",
		"fleet_tasks_total{state=\"succeeded\"} 2",
		"# TYPE fleet_tasks_inflight gauge",
		"fleet_tasks_inflight 2",
		"# TYPE fleet_node_healthy gauge",
		"fleet_node_healthy{node=\"node-a\"} 1",
		"# TYPE fleet_dispatch_latency_seconds histogram",
		"fleet_dispatch_latency_seconds_bucket{node=\"node-a\",le=\"+Inf\"} 1",
		"fleet_dispatch_latency_seconds_count{node=\"node-a\"} 1",
		"fleet_dispatch_latency_seconds_sum{node=\"node-a\"} 0.12",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("render missing %q:\n%s", want, out)
		}
	}
	for _, unwanted := range []string{
		"fleet_tasks_inflight_bucket",
		"fleet_tasks_inflight_count",
		"fleet_tasks_inflight_sum",
		"fleet_node_healthy_bucket",
		"NaN",
	} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("render unexpectedly contains %q:\n%s", unwanted, out)
		}
	}
}

func TestPrometheusHistogramCumulativeBuckets(t *testing.T) {
	m := newPrometheusMetrics()
	for _, v := range []float64{0.003, 0.02, 0.2, 7.5, 20} {
		m.Observe("fleet_dispatch_latency_seconds", v, map[string]string{"node": "n"})
	}
	out := renderMetrics(t, m)
	expected := []string{
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"0.005\"} 1",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"0.01\"} 1",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"0.025\"} 2",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"0.05\"} 2",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"0.1\"} 2",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"0.25\"} 3",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"0.5\"} 3",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"1\"} 3",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"2.5\"} 3",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"5\"} 3",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"10\"} 4",
		"fleet_dispatch_latency_seconds_bucket{node=\"n\",le=\"+Inf\"} 5",
		"fleet_dispatch_latency_seconds_count{node=\"n\"} 5",
	}
	last := -1
	for _, line := range expected {
		idx := strings.Index(out, line+"\n")
		if idx < 0 {
			t.Fatalf("render missing %q:\n%s", line, out)
		}
		if idx <= last {
			t.Fatalf("bucket line out of order %q:\n%s", line, out)
		}
		last = idx
	}
	if !strings.Contains(out, "fleet_dispatch_latency_seconds_sum{node=\"n\"} 27.723") {
		t.Fatalf("render missing sum:\n%s", out)
	}
}

func TestPrometheusLabelEscapingAndSeparation(t *testing.T) {
	m := newPrometheusMetrics()
	tricky := "a\"b,c=d\ne\\f"
	m.Gauge("fleet_node_healthy", 1, map[string]string{"node": tricky, "zone": "lan"})
	m.Gauge("fleet_node_healthy", 0, map[string]string{"node": "x,y=z"})
	m.Gauge("fleet_node_healthy", 1, map[string]string{"a": "x", "b": "y"})
	m.Observe("fleet_dispatch_latency_seconds", 0.02, map[string]string{"node": tricky})

	out := renderMetrics(t, m)
	for _, want := range []string{
		`fleet_node_healthy{node="a\"b,c=d\ne\\f",zone="lan"} 1`,
		`fleet_node_healthy{node="x,y=z"} 0`,
		`fleet_node_healthy{a="x",b="y"} 1`,
		`fleet_dispatch_latency_seconds_bucket{node="a\"b,c=d\ne\\f",le="+Inf"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("render missing %q:\n%s", want, out)
		}
	}
	if got := strings.Count(out, "fleet_node_healthy{"); got != 3 {
		t.Fatalf("fleet_node_healthy series count = %d, want 3:\n%s", got, out)
	}
}

func TestPrometheusConcurrency(t *testing.T) {
	m := newPrometheusMetrics()
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			for j := 0; j < 100; j++ {
				m.Inc("fleet_dispatch_total", nil)
				m.Gauge("fleet_queue_depth", float64(j), nil)
				m.Observe("fleet_dispatch_latency_seconds", 0.01, map[string]string{"node": "n"})
			}
			done <- struct{}{}
		}()
	}
	for i := 0; i < 8; i++ {
		<-done
	}
	out := renderMetrics(t, m)
	if !strings.Contains(out, "fleet_dispatch_total 800") {
		t.Fatalf("counter missing: %s", out)
	}
	if !strings.Contains(out, "fleet_dispatch_latency_seconds_count{node=\"n\"} 800") {
		t.Fatalf("histogram count missing: %s", out)
	}
	if !strings.Contains(out, "fleet_queue_depth ") || strings.Contains(out, "fleet_queue_depth_bucket") {
		t.Fatalf("gauge render unexpected: %s", out)
	}
}
