package domain

import "time"

// PlatoonVirtualEndpoint marks a coordinator-side virtual node that routes work
// to the platoon executor instead of being probed as an agent-runtime node.
const PlatoonVirtualEndpoint = "platoon://virtual"

// IsVirtualNodeEndpoint reports whether endpoint belongs to a virtual executor
// node (currently the platoon node) rather than a probed agent-runtime node.
func IsVirtualNodeEndpoint(endpoint string) bool {
	return endpoint == PlatoonVirtualEndpoint
}

// NodeStatus is the lifecycle state of a registered agent-runtime node.
type NodeStatus string

const (
	NodePending     NodeStatus = "pending"
	NodeHealthy     NodeStatus = "healthy"
	NodeDegraded    NodeStatus = "degraded"    // heartbeat ok but recent dispatch failure rate is high
	NodeDraining    NodeStatus = "draining"    // accepts no new work, waits for running attempts
	NodeOffline     NodeStatus = "offline"     // heartbeat timed out
	NodeQuarantined NodeStatus = "quarantined" // repeated failures or operator isolation
)

// Node is the coordinator-side view of one agent-runtime node.
//
// Running/Queued are computed by the coordinator from task_attempts; the node
// itself is not required to expose metrics. TokenRef is a configuration
// reference (never the token value) and is never serialized.
type Node struct {
	ID               NodeID            `json:"id"`
	Endpoint         string            `json:"endpoint"`
	Status           NodeStatus        `json:"status"`
	Version          string            `json:"version,omitempty"`
	Platform         string            `json:"platform,omitempty"` // linux/amd64
	Capabilities     map[string]string `json:"capabilities"`
	Labels           map[string]string `json:"labels"`
	MaxConcurrent    int               `json:"max_concurrent"`
	Weight           float64           `json:"weight"`
	Running          int               `json:"running"`
	Queued           int               `json:"queued"`
	Load             float64           `json:"load"`       // 0..1, computed by the coordinator
	LatencyMS        float64           `json:"latency_ms"` // EWMA
	FailureCount     int               `json:"failure_count"`
	DispatchFailures int               `json:"dispatch_failures"`
	CooldownUntil    *time.Time        `json:"cooldown_until,omitempty"`
	LastHeartbeat    time.Time         `json:"last_heartbeat"`
	RegisteredAt     time.Time         `json:"registered_at"`
	UpdatedAt        time.Time         `json:"updated_at"`
	TokenRef         string            `json:"-"` // configuration reference only
}

// NodeSpec is the static registration input from config or discovery.
type NodeSpec struct {
	ID            NodeID
	Endpoint      string
	TokenRef      string
	Capabilities  map[string]string
	Labels        map[string]string
	MaxConcurrent int
	Weight        float64
}

// NodeAttemptCounts is the active attempt summary persisted for one node.
type NodeAttemptCounts struct {
	Running int
	Queued  int
}

// ApplyAttemptCounts sets Running/Queued and recomputes Load from
// MaxConcurrent (§6.4). Load is clamped to [0, 1].
func (n *Node) ApplyAttemptCounts(c NodeAttemptCounts) {
	n.Running = c.Running
	n.Queued = c.Queued
	if n.MaxConcurrent <= 0 {
		n.Load = 1
		return
	}
	load := float64(n.Running+n.Queued) / float64(n.MaxConcurrent)
	if load < 0 {
		load = 0
	}
	if load > 1 {
		load = 1
	}
	n.Load = load
}

// Heartbeat is the result of one active probe of a node.
type Heartbeat struct {
	NodeID    NodeID
	Status    NodeStatus
	Version   string
	Platform  string
	LatencyMS float64
	At        time.Time
}

// NodeHealth is the persistence-layer projection of a heartbeat.
//
// LastHeartbeat advances only on a successful probe; At is the time the health
// row was written and is used for updated_at. Keeping them separate is what
// lets a run of failed probes age a node out without pretending it was seen.
type NodeHealth struct {
	Status           NodeStatus
	Version          string
	Platform         string
	LatencyMS        float64
	FailureCount     int
	DispatchFailures int
	CooldownUntil    *time.Time
	LastHeartbeat    time.Time
	At               time.Time
}
