// Package registry owns node registration, health state and drain/quarantine.
// It never changes task state; the scheduler consumes node snapshots and
// decides what happens to running attempts.
package registry

import (
	"context"
	"fmt"

	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/discovery"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/store"
)

// NodeSpec is the static registration input; it aliases discovery.Spec so the
// config loader, discovery and registry share one shape.
type NodeSpec = discovery.Spec

// Heartbeat is the result of one active probe.
type Heartbeat = domain.Heartbeat

// Registry is the node lifecycle contract from §4.5.
type Registry interface {
	Register(ctx context.Context, spec NodeSpec) (domain.Node, error)
	Heartbeat(ctx context.Context, h Heartbeat) error
	Snapshot(ctx context.Context) ([]domain.Node, error)
	Mark(ctx context.Context, id domain.NodeID, st domain.NodeStatus, reason string) error
}

// Deps are the collaborators a registry implementation needs. Prober uses the
// runtime factory to call /healthz and /version.
type Deps struct {
	Store     store.Store
	Discovery discovery.Discovery
	Runtime   runtime.RuntimeFactory
	Clock     domain.Clock
}

// service is the W-10 implementation placeholder.
type service struct {
	deps Deps
}

var _ Registry = (*service)(nil)

// New returns a registry skeleton. W-10 fills in the probe loop and TTL state
// machine; until then every method reports ErrNotImplemented.
func New(deps Deps) Registry {
	if deps.Clock == nil {
		deps.Clock = clock.System{}
	}
	return &service{deps: deps}
}

// >>> W-10 TODO: upsert configured nodes, run the heartbeat prober, implement
// pending/healthy/degraded/draining/offline/quarantined transitions and TTL.

func (s *service) Register(context.Context, NodeSpec) (domain.Node, error) {
	return domain.Node{}, fmt.Errorf("registry.Register: %w", domain.ErrNotImplemented)
}

func (s *service) Heartbeat(context.Context, Heartbeat) error {
	return fmt.Errorf("registry.Heartbeat: %w", domain.ErrNotImplemented)
}

func (s *service) Snapshot(context.Context) ([]domain.Node, error) {
	return nil, fmt.Errorf("registry.Snapshot: %w", domain.ErrNotImplemented)
}

func (s *service) Mark(context.Context, domain.NodeID, domain.NodeStatus, string) error {
	return fmt.Errorf("registry.Mark: %w", domain.ErrNotImplemented)
}
