// Package obs contains structured logging, metrics and tracing adapters. It
// has no dependency on business packages besides domain.
package obs

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"
)

// NewLogger returns a JSON slog logger at the requested level
// (debug|info|warn|error). An empty writer defaults to stderr.
func NewLogger(w io.Writer, level string) *slog.Logger {
	if w == nil {
		w = os.Stderr
	}
	var lvl slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lvl}))
}

// Metrics is the minimal counter/gauge/histogram surface the scheduler and API
// need. W-02 ships a no-op implementation; a Prometheus/expvar adapter can be
// added without touching callers.
type Metrics interface {
	Inc(name string, labels map[string]string)
	Gauge(name string, value float64, labels map[string]string)
	Observe(name string, value float64, labels map[string]string)
	Since(name string, start time.Time, labels map[string]string)
	Render(w io.Writer)
}

type noopMetrics struct{}

// NewNoopMetrics returns a metrics sink that discards everything.
func NewNoopMetrics() Metrics { return noopMetrics{} }

func (noopMetrics) Inc(string, map[string]string)              {}
func (noopMetrics) Gauge(string, float64, map[string]string)   {}
func (noopMetrics) Observe(string, float64, map[string]string) {}
func (noopMetrics) Since(string, time.Time, map[string]string) {}
func (noopMetrics) Render(io.Writer)                           {}

// Span is the tracing seam used around dispatch/reconciliation. The default
// implementation is a no-op; tracekit can be wired in W-12/W-15.
type Span interface {
	End()
}

// Tracer starts spans. Implementations must be safe for concurrent use.
type Tracer interface {
	Start(ctx context.Context, name string, attrs map[string]string) (context.Context, Span)
}

type noopSpan struct{}

func (noopSpan) End() {}

type noopTracer struct{}

// NewNoopTracer returns a tracer that only keeps context.
func NewNoopTracer() Tracer { return noopTracer{} }

func (noopTracer) Start(ctx context.Context, _ string, _ map[string]string) (context.Context, Span) {
	return ctx, noopSpan{}
}
