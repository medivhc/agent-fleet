package registry

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

func newTestRegistry(t *testing.T, base time.Time) (Registry, *testutil.FakeClock, *store.DB) {
	t.Helper()
	db := testutil.NewDB(t)
	clk := testutil.NewFakeClock(base)
	reg := New(Deps{
		Store:               db,
		Clock:               clk,
		NodeTTL:             35 * time.Second,
		QuarantineThreshold: 5,
	})
	return reg, clk, db
}

func nodeSpec(id string) NodeSpec {
	return NodeSpec{
		ID:            id,
		Endpoint:      "http://" + id + ".internal:7419",
		MaxConcurrent: 4,
		Capabilities:  map[string]string{"os": "linux", "arch": "amd64"},
		Labels:        map[string]string{"zone": "lan"},
	}
}

func TestRegisterStartsPendingAndPreservesStatus(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	reg, clk, _ := newTestRegistry(t, base)

	n, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if n.Status != domain.NodePending {
		t.Fatalf("status = %s, want pending", n.Status)
	}
	if !n.LastHeartbeat.Equal(base) || !n.RegisteredAt.Equal(base) {
		t.Fatalf("timestamps = %v / %v", n.LastHeartbeat, n.RegisteredAt)
	}
	if n.Capabilities["os"] != "linux" || n.Labels["zone"] != "lan" {
		t.Fatalf("maps not stored: %+v", n)
	}

	clk.Advance(time.Second)
	if err := reg.Heartbeat(ctx, Heartbeat{
		NodeID: n.ID, Status: domain.NodeHealthy, Version: "1.0", LatencyMS: 10, At: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	again, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != domain.NodeHealthy {
		t.Fatalf("re-register status = %s, want stored healthy", again.Status)
	}
	if !again.RegisteredAt.Equal(base) {
		t.Fatalf("registered_at = %v, want %v", again.RegisteredAt, base)
	}
}

func TestHeartbeatStateMachine(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	reg, _, _ := newTestRegistry(t, base)
	n, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatal(err)
	}

	beat := func(status domain.NodeStatus, at time.Time, latency float64) domain.Node {
		t.Helper()
		if err := reg.Heartbeat(ctx, Heartbeat{
			NodeID: n.ID, Status: status, Version: "1.0", Platform: "linux/amd64",
			LatencyMS: latency, At: at,
		}); err != nil {
			t.Fatalf("Heartbeat(%s): %v", status, err)
		}
		got, err := reg.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return got[0]
	}

	// First successful probe: pending -> healthy, EWMA starts at 0.2*sample.
	got := beat(domain.NodeHealthy, base.Add(time.Second), 100)
	if got.Status != domain.NodeHealthy {
		t.Fatalf("status = %s, want healthy", got.Status)
	}
	if math.Abs(got.LatencyMS-20) > 0.001 {
		t.Fatalf("latency = %v, want 20", got.LatencyMS)
	}
	if !got.LastHeartbeat.Equal(base.Add(time.Second)) {
		t.Fatalf("last heartbeat = %v", got.LastHeartbeat)
	}

	// Second sample: 0.8*20 + 0.2*200 = 56.
	got = beat(domain.NodeHealthy, base.Add(2*time.Second), 200)
	if math.Abs(got.LatencyMS-56) > 0.001 {
		t.Fatalf("latency = %v, want 56", got.LatencyMS)
	}

	// A failure inside the TTL keeps the node usable but counts the failure.
	got = beat(domain.NodeOffline, base.Add(10*time.Second), 0)
	if got.Status != domain.NodeHealthy {
		t.Fatalf("status = %s, want healthy inside TTL", got.Status)
	}
	if got.FailureCount != 1 {
		t.Fatalf("failure count = %d, want 1", got.FailureCount)
	}
	if !got.LastHeartbeat.Equal(base.Add(2 * time.Second)) {
		t.Fatalf("last heartbeat advanced on failure: %v", got.LastHeartbeat)
	}

	// Past the TTL the node is offline.
	got = beat(domain.NodeOffline, base.Add(40*time.Second), 0)
	if got.Status != domain.NodeOffline {
		t.Fatalf("status = %s, want offline", got.Status)
	}
	if got.FailureCount != 2 {
		t.Fatalf("failure count = %d, want 2", got.FailureCount)
	}

	// A later success heals it and resets the streak.
	got = beat(domain.NodeHealthy, base.Add(41*time.Second), 50)
	if got.Status != domain.NodeHealthy || got.FailureCount != 0 {
		t.Fatalf("recovered = %+v", got)
	}
}

func TestQuarantineThresholdAndBackoff(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	reg, _, _ := newTestRegistry(t, base)
	n, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatal(err)
	}

	for i := 1; i <= 5; i++ {
		at := base.Add(time.Duration(i) * time.Second)
		if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeOffline, At: at}); err != nil {
			t.Fatal(err)
		}
	}
	nodes, err := reg.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := nodes[0]
	if got.Status != domain.NodeQuarantined {
		t.Fatalf("status = %s, want quarantined", got.Status)
	}
	if got.FailureCount != 5 {
		t.Fatalf("failure count = %d, want 5", got.FailureCount)
	}
	if got.CooldownUntil == nil {
		t.Fatal("quarantined node needs a cooldown")
	}
	wantCooldown := base.Add(5*time.Second + 30*time.Second)
	if !got.CooldownUntil.Equal(wantCooldown) {
		t.Fatalf("cooldown = %v, want %v", got.CooldownUntil, wantCooldown)
	}

	// The next failure doubles the backoff: 30s -> 60s.
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeOffline, At: base.Add(6 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	nodes, _ = reg.Snapshot(ctx)
	got = nodes[0]
	wantCooldown = base.Add(6*time.Second + 60*time.Second)
	if got.CooldownUntil == nil || !got.CooldownUntil.Equal(wantCooldown) {
		t.Fatalf("cooldown = %v, want %v", got.CooldownUntil, wantCooldown)
	}
}

func TestOperatorTransitions(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	reg, clk, _ := newTestRegistry(t, base)
	n, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot := func() domain.Node {
		t.Helper()
		nodes, err := reg.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return nodes[0]
	}

	// Drain survives successful probes until an operator resumes.
	if err := reg.Mark(ctx, n.ID, domain.NodeDraining, "maintenance"); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(); got.Status != domain.NodeDraining {
		t.Fatalf("status = %s, want draining", got.Status)
	}
	clk.Advance(time.Second)
	if err := reg.Heartbeat(ctx, Heartbeat{
		NodeID: n.ID, Status: domain.NodeHealthy, At: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(); got.Status != domain.NodeDraining {
		t.Fatalf("status = %s, want draining after healthy probe", got.Status)
	}

	// Resume goes back to pending and clears the failure streak.
	clk.Advance(time.Second)
	if err := reg.Heartbeat(ctx, Heartbeat{
		NodeID: n.ID, Status: domain.NodeOffline, At: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Mark(ctx, n.ID, domain.NodePending, "operator resume"); err != nil {
		t.Fatal(err)
	}
	got := snapshot()
	if got.Status != domain.NodePending || got.FailureCount != 0 || got.CooldownUntil != nil {
		t.Fatalf("resume = %+v", got)
	}

	// Quarantine is sticky: a healthy probe never auto-resumes it.
	if err := reg.Mark(ctx, n.ID, domain.NodeQuarantined, "manual"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	if err := reg.Heartbeat(ctx, Heartbeat{
		NodeID: n.ID, Status: domain.NodeHealthy, At: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(); got.Status != domain.NodeQuarantined {
		t.Fatalf("status = %s, want sticky quarantined", got.Status)
	}
}

func TestVirtualNodeRegistersHealthyAndIsNotProbed(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	reg, clk, db := newTestRegistry(t, base)
	spec := nodeSpec("platoon")
	spec.Endpoint = domain.PlatoonVirtualEndpoint
	spec.Capabilities = map[string]string{"executor": "platoon"}
	n, err := reg.Register(ctx, spec)
	if err != nil {
		t.Fatalf("Register virtual: %v", err)
	}
	if n.Status != domain.NodeHealthy {
		t.Fatalf("virtual node status = %s, want healthy", n.Status)
	}

	p := NewProber(reg, db, nil, clk, ProberOptions{Interval: time.Second, Timeout: time.Second})
	if err := p.ProbeOnce(ctx); err != nil {
		t.Fatalf("ProbeOnce with only virtual node: %v", err)
	}
	clk.Advance(2 * time.Minute)
	if err := p.ProbeOnce(ctx); err != nil {
		t.Fatalf("second ProbeOnce: %v", err)
	}
	got, err := reg.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Status != domain.NodeHealthy || got[0].FailureCount != 0 {
		t.Fatalf("virtual node after probes = %+v", got)
	}
}

func TestUnknownNode(t *testing.T) {
	ctx := context.Background()
	reg, _, _ := newTestRegistry(t, time.UnixMilli(1_700_000_000_000).UTC())

	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: "missing", Status: domain.NodeHealthy}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Heartbeat err = %v, want ErrNotFound", err)
	}
	if err := reg.Mark(ctx, "missing", domain.NodeDraining, ""); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Mark err = %v, want ErrNotFound", err)
	}
}

func TestSnapshotComputesRunningAndLoad(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	clk := testutil.NewFakeClock(time.Unix(1_700_000_000, 0).UTC())
	reg := New(Deps{Store: db, Clock: clk})
	if _, err := reg.Register(ctx, nodeSpec("node-a")); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Register(ctx, nodeSpec("node-b")); err != nil {
		t.Fatal(err)
	}
	now := clk.Now()
	for i, id := range []domain.TaskID{"tsk_1", "tsk_2", "tsk_3"} {
		task := domain.Task{
			ID: id, RootID: id, Goal: "g", State: domain.TaskQueued,
			MaxAttempts: 3, ResultFormat: "text", Aggregation: "none",
			CreatedAt: now.Add(time.Duration(i) * time.Second),
		}
		if _, _, err := db.CreateTask(ctx, task, domain.IdempotencyRecord{}); err != nil {
			t.Fatal(err)
		}
	}
	attempts := []domain.Attempt{
		{ID: "att_1", TaskID: "tsk_1", Number: 1, NodeID: "node-a", State: domain.AttemptDispatching, IdempotencyKey: "tsk_1:1"},
		{ID: "att_2", TaskID: "tsk_2", Number: 1, NodeID: "node-a", State: domain.AttemptRunning, IdempotencyKey: "tsk_2:1"},
		{ID: "att_3", TaskID: "tsk_3", Number: 1, NodeID: "node-b", State: domain.AttemptSucceeded, IdempotencyKey: "tsk_3:1"},
	}
	for _, a := range attempts {
		a.CreatedAt, a.UpdatedAt = now, now
		if err := db.CreateAttempt(ctx, a); err != nil {
			t.Fatal(err)
		}
	}

	nodes, err := reg.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[domain.NodeID]domain.Node{}
	for _, n := range nodes {
		byID[n.ID] = n
	}
	a := byID["node-a"]
	if a.Running != 2 || a.Queued != 0 || a.Load != 0.5 {
		t.Fatalf("node-a counts = running %d queued %d load %v, want 2/0/0.5", a.Running, a.Queued, a.Load)
	}
	b := byID["node-b"]
	if b.Running != 0 || b.Load != 0 {
		t.Fatalf("node-b counts = running %d load %v, want 0/0", b.Running, b.Load)
	}
}

func TestRegistryMetricsPublishWithoutAudit(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	clk := testutil.NewFakeClock(time.Unix(1_700_000_000, 0).UTC())
	metrics := obs.NewPrometheusMetrics()
	reg := New(Deps{Store: db, Clock: clk, Metrics: metrics})
	n, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeHealthy, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	render := func() string {
		var buf bytes.Buffer
		metrics.Render(&buf)
		return buf.String()
	}
	if out := render(); !strings.Contains(out, `fleet_node_healthy{node="node-a"} 1`) {
		t.Fatalf("healthy gauge missing after heartbeat without audit:\n%s", out)
	}
	if err := reg.Mark(ctx, n.ID, domain.NodeDraining, "maintenance"); err != nil {
		t.Fatal(err)
	}
	if out := render(); !strings.Contains(out, `fleet_node_healthy{node="node-a"} 0`) {
		t.Fatalf("healthy gauge not cleared after drain:\n%s", out)
	}
}

func TestRegistryAuditsLifecycleTransitions(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	clk := testutil.NewFakeClock(time.Unix(1_700_000_000, 0).UTC())
	rec := audit.New(db, clk)
	reg := New(Deps{
		Store: db, Audit: rec, Clock: clk, NodeTTL: 35 * time.Second, QuarantineThreshold: 2,
	})
	n, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Mark(ctx, n.ID, domain.NodeDraining, "maintenance"); err != nil {
		t.Fatal(err)
	}
	if err := reg.Mark(ctx, n.ID, domain.NodePending, "operator resume"); err != nil {
		t.Fatal(err)
	}
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeHealthy, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeOffline, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeOffline, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeOffline, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}

	events, _, err := rec.List(ctx, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"node.registered", "node.drain", "node.resume", "node.healthy", "node.quarantined"}
	if len(events) != len(want) {
		t.Fatalf("audit events = %d (%+v), want %d", len(events), events, len(want))
	}
	for i, action := range want {
		if events[i].Action != action {
			t.Fatalf("event[%d] action = %q, want %q", i, events[i].Action, action)
		}
		if events[i].NodeID == nil || *events[i].NodeID != n.ID {
			t.Fatalf("event[%d] node = %v", i, events[i].NodeID)
		}
	}
	res, err := rec.Verify(ctx)
	if err != nil || !res.OK || res.Events != int64(len(want)) {
		t.Fatalf("verify = %+v err=%v", res, err)
	}
}

func TestDispatchFailureCircuitBreaker(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	db := testutil.NewDB(t)
	clk := testutil.NewFakeClock(base)
	rec := audit.New(db, clk)
	reg := New(Deps{
		Store: db, Audit: rec, Clock: clk,
		DegradeThreshold: 3, QuarantineThreshold: 5,
	})
	recorder, ok := reg.(DispatchRecorder)
	if !ok {
		t.Fatal("registry does not implement DispatchRecorder")
	}
	n, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeHealthy, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	snapshot := func() domain.Node {
		t.Helper()
		nodes, err := reg.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return nodes[0]
	}

	// Business/provider failures never touch the circuit breaker.
	clk.Advance(time.Second)
	if err := recorder.RecordDispatchFailure(ctx, n.ID, "provider_overloaded", "busy"); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(); got.Status != domain.NodeHealthy || got.DispatchFailures != 0 || got.FailureCount != 0 {
		t.Fatalf("business failure counted: %+v", got)
	}

	// Two infra failures keep healthy; third promotes to degraded.
	for i := 1; i <= 2; i++ {
		clk.Advance(time.Second)
		if err := recorder.RecordDispatchFailure(ctx, n.ID, "unavailable", "503"); err != nil {
			t.Fatal(err)
		}
	}
	if got := snapshot(); got.Status != domain.NodeHealthy || got.DispatchFailures != 2 || got.FailureCount != 2 {
		t.Fatalf("after 2 failures = %+v", got)
	}
	clk.Advance(time.Second)
	if err := recorder.RecordDispatchFailure(ctx, n.ID, "unavailable", "503"); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(); got.Status != domain.NodeDegraded || got.DispatchFailures != 3 {
		t.Fatalf("after 3 failures = %+v", got)
	}

	// A successful health probe does not erase dispatch breaker history.
	clk.Advance(time.Second)
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeHealthy, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(); got.Status != domain.NodeDegraded || got.DispatchFailures != 3 || got.FailureCount != 0 {
		t.Fatalf("probe healed dispatch breaker: %+v", got)
	}

	// A successful dispatch resets a degraded node back to healthy.
	if err := recorder.RecordDispatchSuccess(ctx, n.ID); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(); got.Status != domain.NodeHealthy || got.DispatchFailures != 0 || got.FailureCount != 0 {
		t.Fatalf("dispatch success did not recover = %+v", got)
	}

	// Five consecutive failures quarantine and persist a cooldown; a later
	// success cannot auto-resume a quarantined node, but operator resume clears
	// the counters and the next probe restores healthy.
	for i := 1; i <= 5; i++ {
		clk.Advance(time.Second)
		if err := recorder.RecordDispatchFailure(ctx, n.ID, "node_unreachable", "dial"); err != nil {
			t.Fatal(err)
		}
	}
	got := snapshot()
	if got.Status != domain.NodeQuarantined || got.DispatchFailures != 5 || got.CooldownUntil == nil {
		t.Fatalf("after 5 failures = %+v", got)
	}
	if err := recorder.RecordDispatchSuccess(ctx, n.ID); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(); got.Status != domain.NodeQuarantined {
		t.Fatalf("quarantined auto-recovered: %+v", got)
	}
	clk.Advance(time.Second)
	if err := reg.Mark(ctx, n.ID, domain.NodePending, "operator resume"); err != nil {
		t.Fatal(err)
	}
	got = snapshot()
	if got.Status != domain.NodePending || got.DispatchFailures != 0 || got.FailureCount != 0 || got.CooldownUntil != nil {
		t.Fatalf("resume did not clear breaker = %+v", got)
	}
	clk.Advance(time.Second)
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeHealthy, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(); got.Status != domain.NodeHealthy {
		t.Fatalf("after resume probe = %+v", got)
	}

	events, _, err := rec.List(ctx, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	actions := map[string]int{}
	for _, ev := range events {
		actions[ev.Action]++
	}
	if actions["node.quarantined"] == 0 || actions["node.degraded"] == 0 || actions["node.healthy"] == 0 {
		t.Fatalf("audit actions = %+v", actions)
	}
}

func TestDispatchAuthFailureQuarantinesImmediately(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	reg, clk, _ := newTestRegistry(t, base)
	recorder := reg.(DispatchRecorder)
	n, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeHealthy, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := recorder.RecordDispatchFailure(ctx, n.ID, "node_auth", "401 unauthorized"); err != nil {
		t.Fatal(err)
	}
	nodes, err := reg.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := nodes[0]
	if got.Status != domain.NodeQuarantined || got.DispatchFailures != 1 || got.CooldownUntil == nil {
		t.Fatalf("auth failure = %+v", got)
	}
}

func TestDispatchFailureConcurrentIncrement(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	reg, clk, _ := newTestRegistry(t, base)
	recorder := reg.(DispatchRecorder)
	n, err := reg.Register(ctx, nodeSpec("node-a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Heartbeat(ctx, Heartbeat{NodeID: n.ID, Status: domain.NodeHealthy, At: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 5)
	for i := 0; i < 5; i++ {
		go func() { done <- recorder.RecordDispatchFailure(ctx, n.ID, "internal_error", "500") }()
	}
	for i := 0; i < 5; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	nodes, err := reg.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := nodes[0]; got.DispatchFailures != 5 || got.Status != domain.NodeQuarantined {
		t.Fatalf("concurrent failures = %+v", got)
	}
}
