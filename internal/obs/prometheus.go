package obs

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

// NewPrometheusMetrics returns an in-memory metrics sink that renders the
// Design §13.3 metric names in Prometheus text format. It is safe for
// concurrent use.
func NewPrometheusMetrics() Metrics { return newPrometheusMetrics() }

type prometheusMetrics struct {
	mu       sync.Mutex
	counters map[string]map[string]float64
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
	names := make([]string, 0, len(p.counters)+len(p.hists))
	seen := make(map[string]bool)
	for n := range p.counters {
		if !seen[n] {
			names = append(names, n)
			seen[n] = true
		}
	}
	for n := range p.hists {
		if !seen[n] {
			names = append(names, n)
			seen[n] = true
		}
	}
	sort.Strings(names)
	for _, name := range names {
		if c, ok := p.counters[name]; ok && len(c) > 0 {
			for _, lk := range sortedKeys(c) {
				fmt.Fprintf(w, "%s%s %g\n", name, labelString(lk), c[lk])
			}
		}
		if h, ok := p.hists[name]; ok && len(h) > 0 {
			for _, lk := range sortedKeys(h) {
				v := h[lk]
				for _, b := range prometheusBuckets {
					fmt.Fprintf(w, "%s_bucket%s %g\n", name, labelStringWithLE(lk, b), v.buckets[b])
				}
				fmt.Fprintf(w, "%s_count%s %g\n", name, labelString(lk), v.count)
				fmt.Fprintf(w, "%s_sum%s %g\n", name, labelString(lk), v.sum)
			}
		}
	}
}

func labelKey(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	parts := make([]string, 0, len(labels))
	for k, v := range labels {
		parts = append(parts, k+"="+v)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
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
	parts := strings.Split(key, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		kv := strings.SplitN(p, "=", 2)
		if len(kv) != 2 {
			continue
		}
		out = append(out, fmt.Sprintf("%s=%q", kv[0], kv[1]))
	}
	return "{" + strings.Join(out, ",") + "}"
}

func labelStringWithLE(key string, le float64) string {
	base := labelString(key)
	if base == "" {
		return fmt.Sprintf("{le=%q}", formatLE(le))
	}
	return strings.TrimSuffix(base, "}") + ",le=" + fmt.Sprintf("%q", formatLE(le)) + "}"
}

func formatLE(v float64) string {
	if v == float64(int64(v)) {
		return fmt.Sprintf("%d", int64(v))
	}
	return fmt.Sprintf("%g", v)
}
