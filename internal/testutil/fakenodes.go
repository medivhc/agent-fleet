package testutil

import (
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// Node returns a healthy node with sensible defaults; mutators adjust fields.
func Node(id string, mut ...func(*domain.Node)) domain.Node {
	n := domain.Node{
		ID:            domain.NodeID(id),
		Endpoint:      "http://" + id + ".internal:7419",
		Status:        domain.NodeHealthy,
		Capabilities:  map[string]string{"os": "linux", "arch": "amd64"},
		Labels:        map[string]string{},
		MaxConcurrent: 4,
		Weight:        1,
		LastHeartbeat: time.Unix(0, 0).UTC(),
		RegisteredAt:  time.Unix(0, 0).UTC(),
		UpdatedAt:     time.Unix(0, 0).UTC(),
	}
	for _, f := range mut {
		f(&n)
	}
	return n
}

// Nodes builds a snapshot from ids.
func Nodes(ids ...string) []domain.Node {
	out := make([]domain.Node, 0, len(ids))
	for _, id := range ids {
		out = append(out, Node(id))
	}
	return out
}
