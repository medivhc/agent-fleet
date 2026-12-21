// Package routing is the pure, side-effect-free node selector (§7). It never
// writes to the store and only depends on domain.
package routing

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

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
	// FailureThreshold is the failure count that drives health to zero
	// (§7.3 default 3).
	FailureThreshold float64
}

type weighted struct {
	opts             Options
	latencyCapMS     float64
	failureThreshold float64
}

var _ Router = (*weighted)(nil)

// New returns the weighted router. Missing weights fall back to the defaults
// from §3.1/§7.3 so zero-valued test options stay usable.
func New(opts Options) Router {
	if opts.LatencyCapMS <= 0 {
		opts.LatencyCapMS = 2000
	}
	if opts.FailureThreshold <= 0 {
		opts.FailureThreshold = 3
	}
	if opts.WeightCapacity == 0 && opts.WeightHealth == 0 && opts.WeightLatency == 0 &&
		opts.WeightAffinity == 0 && opts.WeightPreference == 0 {
		opts.WeightCapacity = 0.45
		opts.WeightHealth = 0.20
		opts.WeightLatency = 0.15
		opts.WeightAffinity = 0.10
		opts.WeightPreference = 0.10
	}
	return &weighted{
		opts:             opts,
		latencyCapMS:     opts.LatencyCapMS,
		failureThreshold: opts.FailureThreshold,
	}
}

type candidate struct {
	node       domain.Node
	score      float64
	capacity   float64
	health     float64
	latency    float64
	affinity   float64
	preference float64
	tie        uint32
	reasons    []string
}

// Route applies the hard filters from §7.2, scores the survivors from §7.3 and
// breaks ties deterministically from §7.4.
func (r *weighted) Route(_ context.Context, t domain.Task, nodes []domain.Node, attempt int) (RouteDecision, error) {
	now := time.Now().UTC()
	required := t.Capabilities.Required
	preferred := t.Capabilities.Preferred
	newSession := strings.EqualFold(t.Metadata["new_session"], "true")

	eligible := make([]domain.Node, 0, len(nodes))
	for _, n := range nodes {
		if n.Status != domain.NodeHealthy && n.Status != domain.NodeDegraded {
			continue
		}
		if n.CooldownUntil != nil && n.CooldownUntil.After(now) {
			continue
		}
		if !capabilitiesMatch(required, n.Capabilities) {
			continue
		}
		if n.MaxConcurrent > 0 && n.Running+n.Queued >= n.MaxConcurrent {
			continue
		}
		// §7.2 #5: a node must satisfy the task's min_runtime_version floor.
		if !domain.RuntimeVersionAtLeast(n.Version, t.MinRuntimeVersion) {
			continue
		}
		eligible = append(eligible, n)
	}
	if len(eligible) == 0 {
		return RouteDecision{}, fmt.Errorf("routing.Route: %w", domain.ErrNoCandidate)
	}

	// §9.4: softly avoid the node that just failed this task. It remains a
	// fallback when it is the only eligible candidate.
	if t.LastError != nil && t.LastError.NodeID != "" && len(eligible) > 1 {
		without := make([]domain.Node, 0, len(eligible)-1)
		for _, n := range eligible {
			if n.ID != t.LastError.NodeID {
				without = append(without, n)
			}
		}
		if len(without) > 0 {
			eligible = without
		}
	}

	maxWeight := 0.0
	for _, n := range eligible {
		if n.Weight > maxWeight {
			maxWeight = n.Weight
		}
	}

	tie := hashTieBreak(t.ID, attempt)
	candidates := make([]candidate, 0, len(eligible))
	for _, n := range eligible {
		capacity := 1 - load(n)
		health := 1 - clamp01(float64(n.FailureCount)/r.failureThreshold)
		if n.Status == domain.NodeDegraded {
			health = 0
		}
		latency := 1 - clamp01(n.LatencyMS/r.latencyCapMS)
		affinity := affinityScore(t, n, newSession)
		preference := preferenceScore(preferred, n.Capabilities)

		score := r.opts.WeightCapacity*capacity +
			r.opts.WeightHealth*health +
			r.opts.WeightLatency*latency +
			r.opts.WeightAffinity*affinity +
			r.opts.WeightPreference*preference

		weight := 1.0
		if maxWeight > 0 && n.Weight > 0 {
			weight = n.Weight / maxWeight
		}
		score *= 0.5 + 0.5*weight

		reasons := make([]string, 0, 4)
		if capacity >= 0.5 {
			reasons = append(reasons, "capacity")
		}
		if affinity > 0 {
			reasons = append(reasons, "affinity")
		}
		if preference == 1 && len(preferred) > 0 {
			reasons = append(reasons, "preference")
		}
		if n.Status == domain.NodeDegraded {
			reasons = append(reasons, "degraded")
		}
		if len(reasons) == 0 {
			reasons = append(reasons, "score")
		}

		candidates = append(candidates, candidate{
			node: n, score: score, capacity: capacity, health: health,
			latency: latency, affinity: affinity, preference: preference,
			tie: tie, reasons: reasons,
		})
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].score != candidates[j].score {
			return candidates[i].score > candidates[j].score
		}
		if candidates[i].tie != candidates[j].tie {
			return candidates[i].tie < candidates[j].tie
		}
		return candidates[i].node.ID < candidates[j].node.ID
	})

	best := candidates[0]
	return RouteDecision{NodeID: best.node.ID, Score: best.score, Reasons: best.reasons}, nil
}

func load(n domain.Node) float64 {
	if n.MaxConcurrent <= 0 {
		return 1
	}
	return clamp01(float64(n.Running+n.Queued) / float64(n.MaxConcurrent))
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// capabilitiesMatch implements §6.3: every required key must exist and every
// comma-separated required value must be present in the node value set. "*"
// only requires the key.
func capabilitiesMatch(required, actual map[string]string) bool {
	for key, want := range required {
		got, ok := actual[key]
		if !ok {
			return false
		}
		if want == "*" {
			continue
		}
		gotSet := valueSet(got)
		for _, w := range strings.Split(want, ",") {
			w = strings.TrimSpace(w)
			if w == "" {
				continue
			}
			if !gotSet[w] {
				return false
			}
		}
	}
	return true
}

func preferenceScore(preferred, actual map[string]string) float64 {
	if len(preferred) == 0 {
		return 1
	}
	satisfied := 0
	for key, want := range preferred {
		got, ok := actual[key]
		if !ok {
			continue
		}
		if want == "*" {
			satisfied++
			continue
		}
		gotSet := valueSet(got)
		all := true
		for _, w := range strings.Split(want, ",") {
			w = strings.TrimSpace(w)
			if w == "" {
				continue
			}
			if !gotSet[w] {
				all = false
				break
			}
		}
		if all {
			satisfied++
		}
	}
	return float64(satisfied) / float64(len(preferred))
}

func valueSet(csv string) map[string]bool {
	out := make(map[string]bool)
	for _, part := range strings.Split(csv, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out[p] = true
		}
	}
	return out
}

// affinityScore implements §7.5: session pinning (1.0), same zone (0.5), none.
func affinityScore(t domain.Task, n domain.Node, newSession bool) float64 {
	if newSession {
		return 0
	}
	if t.RuntimeSessionID != "" && t.AssignedNode != nil && *t.AssignedNode == n.ID {
		return 1
	}
	if zone := t.Metadata["zone"]; zone != "" && n.Labels["zone"] == zone {
		return 0.5
	}
	return 0
}

// hashTieBreak is the stable FNV-1a hash from §7.4.
func hashTieBreak(id domain.TaskID, attempt int) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for _, b := range []byte(string(id) + ":" + strconv.Itoa(attempt)) {
		h ^= uint32(b)
		h *= prime32
	}
	return h % 10000
}
