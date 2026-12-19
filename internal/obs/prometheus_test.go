package obs

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestPrometheusRender(t *testing.T) {
	m := NewPrometheusMetrics()
	m.Inc("fleet_tasks_total", map[string]string{"state": "succeeded"})
	m.Inc("fleet_tasks_total", map[string]string{"state": "succeeded"})
	m.Inc("fleet_tasks_total", map[string]string{"state": "failed"})
	m.Observe("fleet_dispatch_latency_seconds", 0.12, map[string]string{"node": "node-a"})
	m.Since("fleet_dispatch_latency_seconds", time.Now().Add(-10*time.Millisecond), map[string]string{"node": "node-b"})

	var buf bytes.Buffer
	m.Render(&buf)
	out := buf.String()
	for _, want := range []string{
		"fleet_tasks_total{state=\"failed\"} 1",
		"fleet_tasks_total{state=\"succeeded\"} 2",
		"fleet_dispatch_latency_seconds_bucket",
		"fleet_dispatch_latency_seconds_count",
		"fleet_dispatch_latency_seconds_sum",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("render missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "NaN") {
		t.Fatalf("render contains NaN:\n%s", out)
	}
}

func TestPrometheusConcurrency(t *testing.T) {
	m := NewPrometheusMetrics()
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			for j := 0; j < 100; j++ {
				m.Inc("fleet_queue_depth", nil)
				m.Observe("fleet_dispatch_latency_seconds", 0.01, map[string]string{"node": "n"})
			}
			done <- struct{}{}
		}()
	}
	for i := 0; i < 8; i++ {
		<-done
	}
	var buf bytes.Buffer
	m.Render(&buf)
	if !strings.Contains(buf.String(), "fleet_queue_depth 800") {
		t.Fatalf("counter = %s", buf.String())
	}
}
