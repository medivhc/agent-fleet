package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/store"
)

// ProberOptions tunes the active heartbeat loop (§6.1).
type ProberOptions struct {
	// Interval is the delay between full probe sweeps (config heartbeat_interval).
	Interval time.Duration
	// Timeout bounds one node's /healthz + /version round trip (default 2s).
	Timeout time.Duration
	// MaxConcurrency bounds in-flight probes per sweep (default 8).
	MaxConcurrency int
	// Logger receives probe failures; nil discards them.
	Logger *slog.Logger
}

const (
	defaultProbeTimeout        = 2 * time.Second
	defaultProbeMaxConcurrency = 8
)

// Prober actively probes registered nodes. It is separate from Registry so the
// state machine stays deterministic and testable without HTTP.
type Prober struct {
	registry Registry
	store    store.Store
	runtime  runtime.RuntimeFactory
	clock    domain.Clock
	opts     ProberOptions
}

// NewProber wires a heartbeat loop. A nil runtime factory is allowed; probes
// then fail and age nodes offline, which keeps doctor/tests usable.
func NewProber(reg Registry, st store.Store, rt runtime.RuntimeFactory, clk domain.Clock, opts ProberOptions) *Prober {
	if clk == nil {
		clk = clock.System{}
	}
	if opts.Timeout <= 0 {
		opts.Timeout = defaultProbeTimeout
	}
	if opts.MaxConcurrency <= 0 {
		opts.MaxConcurrency = defaultProbeMaxConcurrency
	}
	return &Prober{registry: reg, store: st, runtime: rt, clock: clk, opts: opts}
}

// Run probes immediately, then once per interval until ctx is cancelled.
func (p *Prober) Run(ctx context.Context) {
	p.sweep(ctx)
	if p.opts.Interval <= 0 {
		return
	}
	ticker := time.NewTicker(p.opts.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.sweep(ctx)
		}
	}
}

// ProbeOnce runs one probe sweep. It is exported for startup readiness and
// doctor-style checks.
func (p *Prober) ProbeOnce(ctx context.Context) error {
	nodes, err := p.store.ListNodes(ctx)
	if err != nil {
		return fmt.Errorf("registry.ProbeOnce: %w", err)
	}
	now := p.clock.Now()

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	sem := make(chan struct{}, p.opts.MaxConcurrency)

	for _, n := range nodes {
		if domain.IsVirtualNodeEndpoint(n.Endpoint) {
			continue // virtual executor node (platoon) is not probed via HTTP
		}
		if n.CooldownUntil != nil && now.Before(*n.CooldownUntil) {
			continue // quarantined node in exponential backoff
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(n domain.Node) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := p.probe(ctx, n); err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}(n)
	}
	wg.Wait()
	return firstErr
}

func (p *Prober) sweep(ctx context.Context) {
	if err := p.ProbeOnce(ctx); err != nil && p.opts.Logger != nil {
		p.opts.Logger.Warn("node probe sweep failed", "err", err)
	}
}

func (p *Prober) probe(ctx context.Context, n domain.Node) error {
	if p.runtime == nil {
		return p.failure(ctx, n, errors.New("no runtime factory configured"))
	}
	client, err := p.runtime.ForNode(ctx, n)
	if err != nil {
		return p.failure(ctx, n, fmt.Errorf("build runtime client: %w", err))
	}

	probeCtx, cancel := context.WithTimeout(ctx, p.opts.Timeout)
	defer cancel()

	start := p.clock.Now()
	if err := client.Health(probeCtx); err != nil {
		var httpErr *runtime.HTTPError
		if errors.As(err, &httpErr) && (httpErr.Status == http.StatusUnauthorized || httpErr.Status == http.StatusForbidden) {
			// Authentication failures do not heal with retries; isolate the
			// node until an operator fixes the token and resumes it.
			if markErr := p.registry.Mark(ctx, n.ID, domain.NodeQuarantined, "authentication failed"); markErr != nil {
				return fmt.Errorf("registry: quarantine %s: %w", n.ID, markErr)
			}
			p.logf("node quarantined after auth failure", "node", n.ID, "err", err)
			return nil
		}
		return p.failure(ctx, n, fmt.Errorf("health: %w", err))
	}
	latency := float64(p.clock.Now().Sub(start).Milliseconds())

	var (
		version  string
		platform string
	)
	if v, verr := client.Version(probeCtx); verr == nil {
		version = v.Version
		if v.GOOS != "" || v.GOARCH != "" {
			platform = v.GOOS + "/" + v.GOARCH
		}
	} else {
		// /version is advisory; a reachable /healthz still counts as healthy.
		p.logf("node version probe failed", "node", n.ID, "err", verr)
	}

	h := domain.Heartbeat{
		NodeID:    n.ID,
		Status:    domain.NodeHealthy,
		Version:   version,
		Platform:  platform,
		LatencyMS: latency,
		At:        p.clock.Now(),
	}
	if err := p.registry.Heartbeat(ctx, h); err != nil {
		return fmt.Errorf("registry: record healthy %s: %w", n.ID, err)
	}
	return nil
}

func (p *Prober) failure(ctx context.Context, n domain.Node, cause error) error {
	h := domain.Heartbeat{
		NodeID: n.ID,
		Status: domain.NodeOffline,
		At:     p.clock.Now(),
	}
	if err := p.registry.Heartbeat(ctx, h); err != nil {
		return fmt.Errorf("registry: record failure %s: %w", n.ID, err)
	}
	p.logf("node probe failed", "node", n.ID, "err", cause)
	return nil
}

func (p *Prober) logf(msg string, args ...any) {
	if p.opts.Logger != nil {
		p.opts.Logger.Warn(msg, args...)
	}
}
