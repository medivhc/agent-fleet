// Package routing is the pure, side-effect-free node selector (§7). It never
// writes to the store and only depends on domain.
package routing

import (
	"context"
	"fmt"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// RouteDecision is the selected node plus the score/reasons recorded in the
// task.routed event.
type RouteDecision struct {
	NodeID  domain.NodeID
	Score   float64
	Reasons []string
}

// Router selects a node for one task attempt.
type Router interface {
	Route(ctx context.Context, t domain.Task, nodes []domain.Node, attempt int) (RouteDecision, error)
}

// Options are the tunables from config.RoutingConfig, copied here so routing
// stays independent of the config package (dependency direction §2.3).
type Options struct {
	WeightCapacity   float64
	WeightHealth     float64
	WeightLatency    float64
	WeightAffinity   float64
	WeightPreference float64
	LatencyCapMS     float64
}

// weighted is the W-11 implementation placeholder.
type weighted struct {
	opts Options
}

var _ Router = (*weighted)(nil)

// New returns a router skeleton.
func New(opts Options) Router { return &weighted{opts: opts} }

// >>> W-11 TODO: hard capability filtering (required/preferred), capacity
// checks, weighted scoring, deterministic tie-break and affinity/cooldown.
func (r *weighted) Route(context.Context, domain.Task, []domain.Node, int) (RouteDecision, error) {
	return RouteDecision{}, fmt.Errorf("routing.Route: %w", domain.ErrNotImplemented)
}
