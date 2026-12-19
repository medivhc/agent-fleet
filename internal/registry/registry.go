// Package registry owns node registration, health state and drain/quarantine.
// It never changes task state; the scheduler consumes node snapshots and
// decides what happens to running attempts.
package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/discovery"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/obs"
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

// DispatchRecorder feeds dispatch outcomes back into the node circuit breaker
// (§7.7). It is optional on Registry so lightweight UI/test registries need not
// implement it; the scheduler type-asserts the concrete registry.
type DispatchRecorder interface {
	RecordDispatchSuccess(ctx context.Context, id domain.NodeID) error
	RecordDispatchFailure(ctx context.Context, id domain.NodeID, code, reason string) error
}

// Deps are the collaborators a registry implementation needs. Discovery is
// used by the coordinator wiring to seed Register; the registry itself is
// transport-free and only persists state transitions.
type Deps struct {
	Store     store.Store
	Discovery discovery.Discovery
	Runtime   runtime.RuntimeFactory
	Audit     audit.Recorder
	Metrics   obs.Metrics
	Clock     domain.Clock

	// NodeTTL is how long a node may go without a successful probe before it
	// is marked offline (default 35s, §6.1).
	NodeTTL time.Duration
	// DegradeThreshold is the consecutive dispatch infrastructure failure count
	// that marks a node degraded (default 3, §7.7).
	DegradeThreshold int
	// QuarantineThreshold is the consecutive failure count that isolates a
	// node (default 5, §6.1/§7.7).
	QuarantineThreshold int
	// QuarantineBaseBackoff and QuarantineMaxBackoff bound the exponential
	// probe backoff for a quarantined node (30s..5m, §6.1).
	QuarantineBaseBackoff time.Duration
	QuarantineMaxBackoff  time.Duration
	// LatencyAlpha is the EWMA weight of the newest sample (default 0.2, §6.4).
	LatencyAlpha float64
}

const (
	defaultNodeTTL             = 35 * time.Second
	defaultDegradeThreshold    = 3
	defaultQuarantineThreshold = 5
	defaultQuarantineBase      = 30 * time.Second
	defaultQuarantineMax       = 5 * time.Minute
	defaultLatencyAlpha        = 0.2
)

type service struct {
	deps Deps

	// mu serializes read-modify-write health updates from probes, operator
	// actions and concurrent dispatch workers so failure streaks cannot be
	// lost to a stale snapshot.
	mu                  sync.Mutex
	nodeTTL             time.Duration
	degradeThreshold    int
	quarantineThreshold int
	quarantineBase      time.Duration
	quarantineMax       time.Duration
	latencyAlpha        float64
}

var (
	_ Registry         = (*service)(nil)
	_ DispatchRecorder = (*service)(nil)
)

// New returns the W-10 registry implementation.
func New(deps Deps) Registry {
	if deps.Clock == nil {
		deps.Clock = clock.System{}
	}
	s := &service{
		deps:                deps,
		nodeTTL:             deps.NodeTTL,
		degradeThreshold:    deps.DegradeThreshold,
		quarantineThreshold: deps.QuarantineThreshold,
		quarantineBase:      deps.QuarantineBaseBackoff,
		quarantineMax:       deps.QuarantineMaxBackoff,
		latencyAlpha:        deps.LatencyAlpha,
	}
	if s.nodeTTL <= 0 {
		s.nodeTTL = defaultNodeTTL
	}
	if s.degradeThreshold <= 0 {
		s.degradeThreshold = defaultDegradeThreshold
	}
	if s.quarantineThreshold <= 0 {
		s.quarantineThreshold = defaultQuarantineThreshold
	}
	if s.quarantineBase <= 0 {
		s.quarantineBase = defaultQuarantineBase
	}
	if s.quarantineMax < s.quarantineBase {
		s.quarantineMax = defaultQuarantineMax
	}
	if s.latencyAlpha <= 0 || s.latencyAlpha > 1 {
		s.latencyAlpha = defaultLatencyAlpha
	}
	return s
}

// Register upserts one configured node. The first registration starts in
// pending; a restart keeps the stored status so health history survives.
func (s *service) Register(ctx context.Context, spec NodeSpec) (domain.Node, error) {
	if spec.ID == "" {
		return domain.Node{}, fmt.Errorf("registry.Register: node id is required")
	}
	if spec.Endpoint == "" {
		return domain.Node{}, fmt.Errorf("registry.Register %s: endpoint is required", spec.ID)
	}
	if spec.MaxConcurrent <= 0 {
		spec.MaxConcurrent = 1
	}
	weight := spec.Weight
	if weight <= 0 {
		weight = 1
	}

	now := s.deps.Clock.Now()
	status := domain.NodePending
	if domain.IsVirtualNodeEndpoint(spec.Endpoint) {
		// Virtual executor nodes have no agent-runtime endpoint to probe; they
		// are healthy as long as they are registered.
		status = domain.NodeHealthy
	}
	n := domain.Node{
		ID:            domain.NodeID(spec.ID),
		Endpoint:      spec.Endpoint,
		Status:        status,
		Capabilities:  copyMap(spec.Capabilities),
		Labels:        copyMap(spec.Labels),
		MaxConcurrent: spec.MaxConcurrent,
		Weight:        weight,
		TokenRef:      spec.TokenRef,
		LastHeartbeat: now,
		RegisteredAt:  now,
		UpdatedAt:     now,
	}
	if err := s.deps.Store.UpsertNode(ctx, n); err != nil {
		return domain.Node{}, err
	}
	s.publishHealthyMetric(n.ID, n.Status)
	s.recordAudit("registry", "node.registered", n.ID, map[string]any{
		"endpoint":       n.Endpoint,
		"max_concurrent": n.MaxConcurrent,
	})
	return s.deps.Store.GetNode(ctx, n.ID)
}

// Heartbeat applies one probe result to the node state machine.
//
// A successful probe clears the failure streak and returns operator-controlled
// states (draining, quarantined) untouched. A failed probe increments the
// streak, quarantines at the threshold, and ages the node to offline once the
// TTL since the last successful heartbeat has elapsed.
func (s *service) Heartbeat(ctx context.Context, h Heartbeat) error {
	if h.NodeID == "" {
		return fmt.Errorf("registry.Heartbeat: node id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, err := s.deps.Store.GetNode(ctx, h.NodeID)
	if err != nil {
		return err
	}
	now := h.At
	if now.IsZero() {
		now = s.deps.Clock.Now()
	}

	next := nodeHealthFrom(cur, now)
	next.Version = h.Version
	next.Platform = h.Platform

	if h.Status == domain.NodeHealthy {
		next.LatencyMS = s.ewma(cur.LatencyMS, h.LatencyMS)
		next.FailureCount = 0
		next.LastHeartbeat = now
		switch cur.Status {
		case domain.NodeDraining:
			// Operator intent wins until an explicit resume.
			next.Status = domain.NodeDraining
		case domain.NodeQuarantined:
			// A healthy probe proves reachability but never auto-resumes a
			// quarantined node; an operator must call resume.
			next.Status = domain.NodeQuarantined
			next.CooldownUntil = nil
		default:
			// Preserve the dispatch circuit breaker: a reachable /healthz does
			// not prove dispatch recovered, so degraded remains until a
			// successful dispatch or operator resume resets the streak.
			if next.DispatchFailures >= s.degradeThreshold {
				next.Status = domain.NodeDegraded
			} else {
				next.Status = domain.NodeHealthy
			}
			next.CooldownUntil = nil
		}
		if err := s.deps.Store.UpdateNodeHealth(ctx, h.NodeID, next); err != nil {
			return err
		}
		s.recordTransition("registry", h.NodeID, cur.Status, next.Status, "heartbeat", "")
		return nil
	}

	next.FailureCount = cur.FailureCount + 1
	switch cur.Status {
	case domain.NodeDraining:
		// Keep the operator's drain state; failures still count.
	case domain.NodeQuarantined:
		next.CooldownUntil = s.quarantineCooldown(now, next.FailureCount)
	default:
		if next.FailureCount >= s.quarantineThreshold {
			next.Status = domain.NodeQuarantined
			next.CooldownUntil = s.quarantineCooldown(now, next.FailureCount)
		} else if !cur.LastHeartbeat.IsZero() && now.Sub(cur.LastHeartbeat) >= s.nodeTTL {
			next.Status = domain.NodeOffline
		}
	}
	if err := s.deps.Store.UpdateNodeHealth(ctx, h.NodeID, next); err != nil {
		return err
	}
	s.recordTransition("registry", h.NodeID, cur.Status, next.Status, "heartbeat_failed", "")
	return nil
}

// Snapshot returns the current node list, ordered by id by the store, with
// Running/Queued/Load computed from persisted task_attempts (§6.4).
func (s *service) Snapshot(ctx context.Context) ([]domain.Node, error) {
	nodes, err := s.deps.Store.ListNodes(ctx)
	if err != nil {
		return nil, err
	}
	counts, err := s.deps.Store.ListNodeAttemptCounts(ctx)
	if err != nil {
		return nil, err
	}
	for i := range nodes {
		nodes[i].ApplyAttemptCounts(counts[nodes[i].ID])
	}
	return nodes, nil
}

// Mark applies an operator transition. resume is represented as NodePending:
// the next probe decides whether the node becomes healthy.
func (s *service) Mark(ctx context.Context, id domain.NodeID, st domain.NodeStatus, reason string) error {
	if id == "" {
		return fmt.Errorf("registry.Mark: node id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, err := s.deps.Store.GetNode(ctx, id)
	if err != nil {
		return err
	}
	now := s.deps.Clock.Now()
	next := nodeHealthFrom(cur, now)
	next.Status = st
	switch st {
	case domain.NodePending: // resume
		next.FailureCount = 0
		next.DispatchFailures = 0
		next.CooldownUntil = nil
	case domain.NodeDraining:
		// no extra state
	case domain.NodeQuarantined:
		next.CooldownUntil = s.quarantineCooldown(now, maxInt(next.FailureCount, s.quarantineThreshold))
	default:
		return fmt.Errorf("registry.Mark %s: unsupported target status %q", id, st)
	}
	if err := s.deps.Store.UpdateNodeHealth(ctx, id, next); err != nil {
		return err
	}
	action := "node." + string(st)
	switch st {
	case domain.NodeDraining:
		action = "node.drain"
	case domain.NodePending:
		action = "node.resume"
	case domain.NodeQuarantined:
		action = "node.quarantine"
	}
	s.recordTransition("api", id, cur.Status, st, action, reason)
	return nil
}

func nodeHealthFrom(n domain.Node, now time.Time) domain.NodeHealth {
	return domain.NodeHealth{
		Status:           n.Status,
		Version:          n.Version,
		Platform:         n.Platform,
		LatencyMS:        n.LatencyMS,
		FailureCount:     n.FailureCount,
		DispatchFailures: n.DispatchFailures,
		CooldownUntil:    n.CooldownUntil,
		LastHeartbeat:    n.LastHeartbeat,
		At:               now,
	}
}

// RecordDispatchSuccess resets a node's consecutive dispatch failure streak
// after an attempt succeeds. A degraded node returns to healthy; operator
// states (draining/quarantined) remain sticky until resume (§7.7).
func (s *service) RecordDispatchSuccess(ctx context.Context, id domain.NodeID) error {
	if id == "" {
		return fmt.Errorf("registry.RecordDispatchSuccess: node id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, err := s.deps.Store.GetNode(ctx, id)
	if err != nil {
		return err
	}
	now := s.deps.Clock.Now()
	next := nodeHealthFrom(cur, now)
	next.FailureCount = 0
	next.DispatchFailures = 0
	if cur.Status == domain.NodeDegraded {
		next.Status = domain.NodeHealthy
		next.CooldownUntil = nil
	}
	if err := s.deps.Store.UpdateNodeHealth(ctx, id, next); err != nil {
		return err
	}
	if next.Status != cur.Status {
		s.recordTransition("scheduler", id, cur.Status, next.Status,
			"node."+string(next.Status), "dispatch_success")
	}
	return nil
}

// RecordDispatchFailure records one failed attempt outcome for the node
// circuit breaker (§7.7). Only infrastructure/auth failures count; business
// failures are ignored (§7.7). Reaching DegradeThreshold marks the node
// degraded and reaching QuarantineThreshold (or an auth error) quarantines it.
func (s *service) RecordDispatchFailure(ctx context.Context, id domain.NodeID, code, reason string) error {
	if id == "" {
		return fmt.Errorf("registry.RecordDispatchFailure: node id is required")
	}
	auth := domain.IsNodeAuthFailureCode(code)
	if !auth && !domain.IsNodeDispatchFailureCode(code) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, err := s.deps.Store.GetNode(ctx, id)
	if err != nil {
		return err
	}
	now := s.deps.Clock.Now()
	next := nodeHealthFrom(cur, now)
	next.FailureCount = cur.FailureCount + 1
	next.DispatchFailures = cur.DispatchFailures + 1
	if auth {
		next.Status = domain.NodeQuarantined
		next.CooldownUntil = s.quarantineCooldown(now, maxInt(next.FailureCount, s.quarantineThreshold))
	} else {
		switch cur.Status {
		case domain.NodeDraining:
			// Keep the operator's drain state; failures still count above.
		case domain.NodeQuarantined:
			next.Status = domain.NodeQuarantined
			next.CooldownUntil = s.quarantineCooldown(now, maxInt(next.FailureCount, s.quarantineThreshold))
		default:
			if next.DispatchFailures >= s.quarantineThreshold {
				next.Status = domain.NodeQuarantined
				next.CooldownUntil = s.quarantineCooldown(now, maxInt(next.FailureCount, s.quarantineThreshold))
			} else if next.DispatchFailures >= s.degradeThreshold {
				next.Status = domain.NodeDegraded
				next.CooldownUntil = nil
			}
		}
	}
	if err := s.deps.Store.UpdateNodeHealth(ctx, id, next); err != nil {
		return err
	}
	if next.Status != cur.Status {
		auditReason := "dispatch failure: " + code
		if reason != "" {
			auditReason += ": " + reason
		}
		s.recordTransition("scheduler", id, cur.Status, next.Status,
			"node."+string(next.Status), auditReason)
	}
	return nil
}

func (s *service) recordTransition(actor string, id domain.NodeID, from, to domain.NodeStatus, action, reason string) {
	s.publishHealthyMetric(id, to)
	if s.deps.Audit == nil {
		return
	}
	if action == "heartbeat" || action == "heartbeat_failed" {
		if from == to {
			return
		}
		action = "node." + string(to)
	}
	detail := map[string]any{"from": string(from), "to": string(to)}
	if reason != "" {
		detail["reason"] = reason
	}
	raw, err := json.Marshal(detail)
	if err != nil {
		return
	}
	now := s.deps.Clock.Now().UTC()
	_ = s.deps.Audit.Append(context.Background(), audit.Event{
		TS: now, Actor: actor, Action: action, NodeID: &id, Detail: raw,
	})
}

// publishHealthyMetric keeps fleet_node_healthy in sync with transitions even
// when audit recording is not configured. fleet_node_running is owned by the
// scheduler, which derives it from active attempts.
func (s *service) publishHealthyMetric(id domain.NodeID, status domain.NodeStatus) {
	if s.deps.Metrics == nil {
		return
	}
	val := 0.0
	if status == domain.NodeHealthy || status == domain.NodeDegraded {
		val = 1.0
	}
	s.deps.Metrics.Gauge("fleet_node_healthy", val, map[string]string{"node": string(id)})
}

func (s *service) recordAudit(actor, action string, id domain.NodeID, detail map[string]any) {
	if s.deps.Audit == nil {
		return
	}
	raw, err := json.Marshal(detail)
	if err != nil {
		return
	}
	_ = s.deps.Audit.Append(context.Background(), audit.Event{
		TS: s.deps.Clock.Now().UTC(), Actor: actor, Action: action, NodeID: &id, Detail: raw,
	})
}

func (s *service) ewma(prev, sample float64) float64 {
	return (1-s.latencyAlpha)*prev + s.latencyAlpha*sample
}

// quarantineCooldown returns now + base*2^(failures-threshold), capped at the
// configured maximum. The first quarantine waits one base interval.
func (s *service) quarantineCooldown(now time.Time, failures int) *time.Time {
	exp := failures - s.quarantineThreshold
	if exp < 0 {
		exp = 0
	}
	d := s.quarantineBase
	for i := 0; i < exp; i++ {
		if d >= s.quarantineMax {
			break
		}
		d *= 2
	}
	if d > s.quarantineMax {
		d = s.quarantineMax
	}
	t := now.Add(d)
	return &t
}

func copyMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
