package routing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func baseTask() domain.Task {
	return domain.Task{
		ID:           "tsk_route",
		Capabilities: domain.CapabilityRequest{},
		Metadata:     map[string]string{},
	}
}

func healthy(id domain.NodeID) domain.Node {
	return domain.Node{
		ID:            id,
		Status:        domain.NodeHealthy,
		Capabilities:  map[string]string{"os": "linux", "tools": "read_file,write_file"},
		Labels:        map[string]string{"zone": "lan"},
		MaxConcurrent: 4,
		Weight:        1,
	}
}

func route(t *testing.T, task domain.Task, nodes ...domain.Node) RouteDecision {
	t.Helper()
	d, err := New(Options{}).Route(context.Background(), task, nodes, 1)
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	return d
}

func TestRoutePrefersCapacity(t *testing.T) {
	busy := healthy("node-a")
	busy.Running = 3
	idle := healthy("node-b")

	d := route(t, baseTask(), busy, idle)
	if d.NodeID != "node-b" {
		t.Fatalf("node = %s, want node-b (score %v)", d.NodeID, d.Score)
	}
}

func TestRouteHardFilters(t *testing.T) {
	draining := healthy("node-drain")
	draining.Status = domain.NodeDraining
	offline := healthy("node-off")
	offline.Status = domain.NodeOffline
	cooldown := healthy("node-cool")
	future := time.Now().Add(time.Minute)
	cooldown.CooldownUntil = &future

	task := baseTask()
	task.Capabilities.Required = map[string]string{"tools": "read_file,run_tests"}
	wrongOS := healthy("node-os")
	wrongOS.Capabilities["os"] = "windows"

	if _, err := New(Options{}).Route(context.Background(), task,
		[]domain.Node{draining, offline, cooldown, wrongOS}, 1); !errors.Is(err, domain.ErrNoCandidate) {
		t.Fatalf("err = %v, want ErrNoCandidate", err)
	}

	match := healthy("node-match")
	match.Capabilities["tools"] = "read_file,write_file,run_tests"
	if d := route(t, task, draining, offline, cooldown, wrongOS, match); d.NodeID != "node-match" {
		t.Fatalf("node = %s", d.NodeID)
	}
}

func TestRouteWildcardRequiresKey(t *testing.T) {
	task := baseTask()
	task.Capabilities.Required = map[string]string{"gpu": "*"}
	withGPU := healthy("node-gpu")
	withGPU.Capabilities["gpu"] = ""
	if d := route(t, task, healthy("node-cpu"), withGPU); d.NodeID != "node-gpu" {
		t.Fatalf("node = %s", d.NodeID)
	}
}

func TestRouteExcludesFullNodes(t *testing.T) {
	full := healthy("node-full")
	full.Running = 3
	full.Queued = 1
	open := healthy("node-open")
	if d := route(t, baseTask(), full, open); d.NodeID != "node-open" {
		t.Fatalf("node = %s", d.NodeID)
	}
}

func TestRouteAffinitySessionPin(t *testing.T) {
	task := baseTask()
	pinned := domain.NodeID("node-a")
	task.AssignedNode = &pinned
	task.RuntimeSessionID = "ses_1"

	// Both nodes are idle, so the session pin is the deciding term.
	d := route(t, task, healthy("node-a"), healthy("node-b"))
	if d.NodeID != "node-a" {
		t.Fatalf("node = %s", d.NodeID)
	}
	var affinity bool
	for _, r := range d.Reasons {
		if r == "affinity" {
			affinity = true
		}
	}
	if !affinity {
		t.Fatalf("reasons = %v", d.Reasons)
	}
}

func TestRouteAffinityZone(t *testing.T) {
	task := baseTask()
	task.Metadata["zone"] = "lan"
	near := healthy("node-near")
	far := healthy("node-far")
	far.Labels["zone"] = "wan"
	if d := route(t, task, far, near); d.NodeID != "node-near" {
		t.Fatalf("node = %s", d.NodeID)
	}
}

func TestRouteNewSessionDisablesPin(t *testing.T) {
	task := baseTask()
	pinned := domain.NodeID("node-a")
	task.AssignedNode = &pinned
	task.RuntimeSessionID = "ses_1"
	task.Metadata["new_session"] = "true"

	a := healthy("node-a")
	a.Running = 2
	b := healthy("node-b")
	if d := route(t, task, a, b); d.NodeID != "node-b" {
		t.Fatalf("node = %s", d.NodeID)
	}
}

func TestRouteSoftAvoidsFailedNode(t *testing.T) {
	task := baseTask()
	task.LastError = &domain.TaskError{Code: "node_unreachable", NodeID: "node-a"}

	// node-a would otherwise win on weight; a failed node is avoided when
	// another eligible candidate exists.
	heavy := healthy("node-a")
	heavy.Weight = 10
	if d := route(t, task, heavy, healthy("node-b")); d.NodeID != "node-b" {
		t.Fatalf("node = %s, want node-b", d.NodeID)
	}
	// Soft avoidance falls back to the failed node when it is the only one.
	if d := route(t, task, heavy); d.NodeID != "node-a" {
		t.Fatalf("sole candidate = %s, want node-a", d.NodeID)
	}
	// Avoidance also works when the failed node is degraded but still eligible.
	degraded := healthy("node-a")
	degraded.Status = domain.NodeDegraded
	if d := route(t, task, degraded, healthy("node-c")); d.NodeID != "node-c" {
		t.Fatalf("node = %s, want node-c", d.NodeID)
	}
}

func TestRoutePreferenceAndWeight(t *testing.T) {
	task := baseTask()
	task.Capabilities.Preferred = map[string]string{"model": "terra"}
	preferred := healthy("node-preferred")
	preferred.Capabilities["model"] = "terra,mini"
	plain := healthy("node-plain")
	plain.Capabilities["model"] = "mini"
	if d := route(t, task, plain, preferred); d.NodeID != "node-preferred" {
		t.Fatalf("preference node = %s", d.NodeID)
	}

	heavy := healthy("node-heavy")
	heavy.Weight = 3
	if d := route(t, baseTask(), healthy("node-light"), heavy); d.NodeID != "node-heavy" {
		t.Fatalf("weighted node = %s", d.NodeID)
	}
}

func TestRouteDegradedLosesToHealthy(t *testing.T) {
	degraded := healthy("node-degraded")
	degraded.Status = domain.NodeDegraded
	if d := route(t, baseTask(), degraded, healthy("node-healthy")); d.NodeID != "node-healthy" {
		t.Fatalf("node = %s", d.NodeID)
	}
}

func TestRouteDeterministicTie(t *testing.T) {
	a := healthy("node-a")
	b := healthy("node-b")
	task := baseTask()

	first := route(t, task, a, b)
	second := route(t, task, b, a)
	if first.NodeID != second.NodeID {
		t.Fatalf("input order changed the winner: %s vs %s", first.NodeID, second.NodeID)
	}

	task.ID = "tsk_other"
	third := route(t, task, a, b)
	// Different task ids may pick different nodes, but each id must be stable.
	if again := route(t, task, b, a); again.NodeID != third.NodeID {
		t.Fatalf("task id tie break unstable: %s vs %s", third.NodeID, again.NodeID)
	}
}

func TestRouteMinRuntimeVersionHardFilter(t *testing.T) {
	old := healthy("node-old")
	old.Version = "0.8.9"
	newer := healthy("node-new")
	newer.Version = "0.9.0"

	task := baseTask()
	task.MinRuntimeVersion = "0.9.0"
	if d := route(t, task, old, newer); d.NodeID != "node-new" {
		t.Fatalf("node = %s, want node-new", d.NodeID)
	}
	if _, err := New(Options{}).Route(context.Background(), task, []domain.Node{old}, 1); !errors.Is(err, domain.ErrNoCandidate) {
		t.Fatalf("err = %v, want ErrNoCandidate when no node meets min_runtime_version", err)
	}

	// A v-prefixed/suffixed reported version still compares by its numeric core.
	prefixed := healthy("node-v")
	prefixed.Version = "v0.9.1-rc.1"
	if d := route(t, task, old, prefixed); d.NodeID != "node-v" {
		t.Fatalf("node = %s, want node-v", d.NodeID)
	}

	// Unparseable/empty versions fail a non-empty floor but stay eligible when
	// the task has no floor.
	fake := healthy("node-fake")
	fake.Version = "fake"
	unset := healthy("node-unset")
	unset.Version = ""
	if _, err := New(Options{}).Route(context.Background(), task, []domain.Node{fake, unset}, 1); !errors.Is(err, domain.ErrNoCandidate) {
		t.Fatalf("err = %v, want ErrNoCandidate for unparseable/empty node versions", err)
	}
	if d := route(t, baseTask(), fake, unset); d.NodeID != "node-fake" && d.NodeID != "node-unset" {
		t.Fatalf("unconstrained task routed to unexpected node %s", d.NodeID)
	}
}
