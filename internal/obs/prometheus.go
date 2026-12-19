package obs

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

// NewPrometheusMetrics returns an in-memory metrics sink that renders the
// Design §13.3 metric names in Prometheus text format. Counters, gauges and
// cumulative histograms are kept in separate stores so exposition types match
// the documented metric semantics. It is safe for concurrent use.
func NewPrometheusMetrics() Metrics { return newPrometheusMetrics() }

type prometheusMetrics struct {
	mu       sync.Mutex
	counters map[string]map[string]float64
	gauges   map[string]map[string]float64
	hists    map[string]map[string]promHist
}

type promHist struct {
	count   float64
	sum     float64
	buckets map[float64]float64
}

func newPrometheusMetrics() *prometheusMetrics {
	return &prometheusMetrics{
		counters: make(map[string]map[string]float64),
		gauges:   make(map[string]map[string]float64),
		hists:    make(map[string]map[string]promHist),
	}
}

var prometheusBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

func (p *prometheusMetrics) Inc(name string, labels map[string]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := labelKey(labels)
	if p.counters[name] == nil {
		p.counters[name] = make(map[string]float64)
	}
	p.counters[name][key] += 1
}

func (p *prometheusMetrics) Gauge(name string, value float64, labels map[string]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := labelKey(labels)
	if p.gauges[name] == nil {
		p.gauges[name] = make(map[string]float64)
	}
	p.gauges[name][key] = value
}

func (p *prometheusMetrics) Observe(name string, value float64, labels map[string]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := labelKey(labels)
	if p.hists[name] == nil {
		p.hists[name] = make(map[string]promHist)
	}
	h := p.hists[name][key]
	if h.buckets == nil {
		h.buckets = make(map[float64]float64, len(prometheusBuckets))
	}
	h.count += 1
	h.sum += value
	for _, b := range prometheusBuckets {
		if value <= b {
			h.buckets[b] += 1
		}
	}
	p.hists[name][key] = h
}

func (p *prometheusMetrics) Since(name string, start time.Time, labels map[string]string) {
	p.Observe(name, time.Since(start).Seconds(), labels)
}

func (p *prometheusMetrics) Render(w io.Writer) {
	p.mu.Lock()
	defer p.mu.Unlock()

	nameSet := make(map[string]bool, len(p.counters)+len(p.gauges)+len(p.hists))
	for n := range p.counters {
		nameSet[n] = true
	}
	for n := range p.gauges {
		nameSet[n] = true
	}
	for n := range p.hists {
		nameSet[n] = true
	}
	names := make([]string, 0, len(nameSet))
	for n := range nameSet {
		names = append(names, n)
	}
	sort.Strings(names)

	for _, name := range names {
		switch {
		case len(p.hists[name]) > 0:
			fmt.Fprintf(w, "# TYPE %s histogram\n", name)
		case len(p.gauges[name]) > 0:
			fmt.Fprintf(w, "# TYPE %s gauge\n", name)
		case len(p.counters[name]) > 0:
			fmt.Fprintf(w, "# TYPE %s counter\n", name)
		}
		if c, ok := p.counters[name]; ok && len(c) > 0 {
			for _, lk := range sortedKeys(c) {
				fmt.Fprintf(w, "%s%s %g\n", name, labelString(lk), c[lk])
			}
		}
		if g, ok := p.gauges[name]; ok && len(g) > 0 {
			for _, lk := range sortedKeys(g) {
				fmt.Fprintf(w, "%s%s %g\n", name, labelString(lk), g[lk])
			}
		}
		if h, ok := p.hists[name]; ok && len(h) > 0 {
			for _, lk := range sortedKeys(h) {
				v := h[lk]
				for _, b := range prometheusBuckets {
					fmt.Fprintf(w, "%s_bucket%s %g\n", name, labelStringWithLE(lk, b), v.buckets[b])
				}
				fmt.Fprintf(w, "%s_bucket%s %g\n", name, labelStringWithLE(lk, math.Inf(1)), v.count)
				fmt.Fprintf(w, "%s_count%s %g\n", name, labelString(lk), v.count)
				fmt.Fprintf(w, "%s_sum%s %g\n", name, labelString(lk), v.sum)
			}
		}
	}
}

// labelKey encodes labels into a deterministic, reversible map key. JSON
// avoids collisions when label values contain commas or equals signs and keeps
// keys sorted regardless of map iteration order.
func labelKey(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	b, err := json.Marshal(labels)
	if err != nil {
		return ""
	}
	return string(b)
}

func sortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func labelString(key string) string {
	if key == "" {
		return ""
	}
	var labels map[string]string
	if err := json.Unmarshal([]byte(key), &labels); err != nil || len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=\"%s\"", k, escapeLabelValue(labels[k])))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func escapeLabelValue(v string) string {
	v = strings.ReplaceAll(v, "\\", "\\\\")
	v = strings.ReplaceAll(v, "\n", "\\n")
	v = strings.ReplaceAll(v, "\"", "\\\"")
	return v
}

func labelStringWithLE(key string, le float64) string {
	escapedLE := formatLE(le)
	base := labelString(key)
	if base == "" {
		return fmt.Sprintf("{le=\"%s\"}", escapedLE)
	}
	return strings.TrimSuffix(base, "}") + fmt.Sprintf(",le=\"%s\"}", escapedLE)
}

func formatLE(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	case v == float64(int64(v)):
		return fmt.Sprintf("%d", int64(v))
	default:
		return fmt.Sprintf("%g", v)
	}
}
