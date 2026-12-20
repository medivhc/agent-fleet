package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestNodeRepositoryRoundTrip(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	base := time.UnixMilli(1_700_000_000_000).UTC()
	cooldown := base.Add(30 * time.Second)
	n := domain.Node{
		ID:               "node-a",
		Endpoint:         "http://node-a.internal:7419",
		Status:           domain.NodePending,
		Version:          "1.2.3",
		Platform:         "linux/amd64",
		Capabilities:     map[string]string{"os": "linux", "arch": "amd64"},
		Labels:           map[string]string{"tier": "fast"},
		MaxConcurrent:    4,
		Weight:           2.5,
		Running:          1,
		Queued:           2,
		Load:             0.75,
		LatencyMS:        12.5,
		FailureCount:     2,
		DispatchFailures: 3,
		CooldownUntil:    &cooldown,
		LastHeartbeat:    base,
		RegisteredAt:     base,
		UpdatedAt:        base,
		TokenRef:         "node-a",
	}
	if err := db.UpsertNode(ctx, n); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	got, err := db.GetNode(ctx, n.ID)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if got.Endpoint != n.Endpoint || got.Status != n.Status || got.Version != n.Version {
		t.Fatalf("node = %+v", got)
	}
	if got.Weight != 2.5 {
		t.Fatalf("weight = %v, want 2.5", got.Weight)
	}
	if !reflect.DeepEqual(got.Capabilities, n.Capabilities) {
		t.Fatalf("capabilities = %v", got.Capabilities)
	}
	if !reflect.DeepEqual(got.Labels, n.Labels) {
		t.Fatalf("labels = %v", got.Labels)
	}
	if got.CooldownUntil == nil || !got.CooldownUntil.Equal(cooldown) {
		t.Fatalf("cooldown = %v, want %v", got.CooldownUntil, cooldown)
	}
	if got.FailureCount != 2 || got.DispatchFailures != 3 {
		t.Fatalf("failure counters = %d/%d, want 2/3", got.FailureCount, got.DispatchFailures)
	}
	if !got.LastHeartbeat.Equal(base) || !got.RegisteredAt.Equal(base) || !got.UpdatedAt.Equal(base) {
		t.Fatalf("timestamps = %v / %v / %v", got.LastHeartbeat, got.RegisteredAt, got.UpdatedAt)
	}

	// Re-registering refreshes static fields but must not erase runtime state.
	upd := n
	upd.Endpoint = "http://node-a2.internal:7419"
	upd.Status = domain.NodeHealthy
	upd.Version = "9.9.9"
	upd.MaxConcurrent = 8
	upd.Weight = 4
	upd.Capabilities = map[string]string{"os": "linux"}
	if err := db.UpsertNode(ctx, upd); err != nil {
		t.Fatalf("second UpsertNode: %v", err)
	}
	got, err = db.GetNode(ctx, n.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Endpoint != upd.Endpoint || got.MaxConcurrent != 8 || got.Weight != 4 {
		t.Fatalf("static fields not refreshed: %+v", got)
	}
	if got.Status != domain.NodePending {
		t.Fatalf("status = %s, want pending preserved", got.Status)
	}
	if got.Version != "1.2.3" {
		t.Fatalf("version = %q, want stored runtime value preserved", got.Version)
	}
	if !reflect.DeepEqual(got.Capabilities, upd.Capabilities) {
		t.Fatalf("capabilities = %v", got.Capabilities)
	}

	// Nil maps round-trip as empty maps, never null.
	n2 := n
	n2.ID = "node-b"
	n2.Capabilities = nil
	n2.Labels = nil
	n2.CooldownUntil = nil
	if err := db.UpsertNode(ctx, n2); err != nil {
		t.Fatal(err)
	}
	list, err := db.ListNodes(ctx)
	if err != nil {
		t.Fatalf("ListNodes: %v", err)
	}
	if len(list) != 2 || list[0].ID != "node-a" || list[1].ID != "node-b" {
		t.Fatalf("list order = %v", []domain.NodeID{list[0].ID, list[1].ID})
	}
	if list[1].Capabilities == nil || list[1].Labels == nil {
		t.Fatalf("nil maps should round-trip as empty: %+v", list[1])
	}
}

func TestListNodeAttemptCounts(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	for _, id := range []domain.NodeID{"node-a", "node-b"} {
		if err := db.UpsertNode(ctx, domain.Node{
			ID: id, Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
			LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range []domain.TaskID{"tsk_1", "tsk_2", "tsk_3"} {
		if _, _, err := db.CreateTask(ctx, sampleTask(id, now.Add(time.Duration(i)*time.Second)), domain.IdempotencyRecord{}); err != nil {
			t.Fatal(err)
		}
	}
	attempts := []domain.Attempt{
		{ID: "att_1", TaskID: "tsk_1", Number: 1, NodeID: "node-a", State: domain.AttemptDispatching, IdempotencyKey: "tsk_1:1"},
		{ID: "att_2", TaskID: "tsk_2", Number: 1, NodeID: "node-a", State: domain.AttemptRunning, IdempotencyKey: "tsk_2:1"},
		{ID: "att_3", TaskID: "tsk_3", Number: 1, NodeID: "node-a", State: domain.AttemptSucceeded, IdempotencyKey: "tsk_3:1"},
		{ID: "att_4", TaskID: "tsk_3", Number: 2, NodeID: "node-b", State: domain.AttemptLost, IdempotencyKey: "tsk_3:2"},
	}
	for _, a := range attempts {
		a.CreatedAt = now
		a.UpdatedAt = now
		if err := db.CreateAttempt(ctx, a); err != nil {
			t.Fatalf("CreateAttempt %s: %v", a.ID, err)
		}
	}

	counts, err := db.ListNodeAttemptCounts(ctx)
	if err != nil {
		t.Fatalf("ListNodeAttemptCounts: %v", err)
	}
	if got := counts["node-a"].Running; got != 2 {
		t.Fatalf("node-a running = %d, want 2 (dispatching+running): %+v", got, counts)
	}
	if _, exists := counts["node-b"]; exists {
		t.Fatalf("node-b has no active attempts, got %+v", counts["node-b"])
	}
}

func TestUpdateNodeHealth(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	base := time.UnixMilli(1_700_000_000_000).UTC()
	cooldown := base.Add(30 * time.Second)
	n := domain.Node{
		ID:            "node-a",
		Endpoint:      "http://node-a.internal:7419",
		Status:        domain.NodePending,
		Capabilities:  map[string]string{},
		Labels:        map[string]string{},
		MaxConcurrent: 4,
		CooldownUntil: &cooldown,
		LastHeartbeat: base,
		RegisteredAt:  base,
		UpdatedAt:     base,
	}
	if err := db.UpsertNode(ctx, n); err != nil {
		t.Fatal(err)
	}

	at := base.Add(time.Minute)
	if err := db.UpdateNodeHealth(ctx, n.ID, domain.NodeHealth{
		Status:           domain.NodeHealthy,
		Version:          "2.0.0",
		Platform:         "linux/arm64",
		LatencyMS:        42.5,
		FailureCount:     2,
		DispatchFailures: 4,
		CooldownUntil:    nil,
		LastHeartbeat:    at,
		At:               at,
	}); err != nil {
		t.Fatalf("UpdateNodeHealth: %v", err)
	}

	got, err := db.GetNode(ctx, n.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.NodeHealthy || got.Version != "2.0.0" || got.Platform != "linux/arm64" {
		t.Fatalf("node = %+v", got)
	}
	if got.LatencyMS != 42.5 || got.FailureCount != 2 || got.DispatchFailures != 4 {
		t.Fatalf("metrics = %v / %d / %d", got.LatencyMS, got.FailureCount, got.DispatchFailures)
	}
	if got.CooldownUntil != nil {
		t.Fatalf("cooldown should be cleared, got %v", got.CooldownUntil)
	}
	if !got.LastHeartbeat.Equal(at) || !got.UpdatedAt.Equal(at) {
		t.Fatalf("timestamps = %v / %v", got.LastHeartbeat, got.UpdatedAt)
	}

	if err := db.UpdateNodeHealth(ctx, "missing", domain.NodeHealth{At: at}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing update err = %v, want ErrNotFound", err)
	}
	if _, err := db.GetNode(ctx, "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing get err = %v, want ErrNotFound", err)
	}
}

func TestListNodeActiveTaskIDs(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_700_000_000_000).UTC()
	for _, id := range []domain.NodeID{"node-a", "node-b"} {
		if err := db.UpsertNode(ctx, domain.Node{
			ID: id, Status: domain.NodeHealthy, MaxConcurrent: 4, Weight: 1,
			LastHeartbeat: now, RegisteredAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range []domain.TaskID{"tsk_1", "tsk_2", "tsk_3"} {
		if _, _, err := db.CreateTask(ctx, sampleTask(id, now.Add(time.Duration(i)*time.Second)), domain.IdempotencyRecord{}); err != nil {
			t.Fatal(err)
		}
	}
	attempts := []domain.Attempt{
		// Two active attempts on node-a for two distinct tasks.
		{ID: "att_1", TaskID: "tsk_1", Number: 1, NodeID: "node-a", State: domain.AttemptDispatching, IdempotencyKey: "tsk_1:1"},
		{ID: "att_2", TaskID: "tsk_2", Number: 1, NodeID: "node-a", State: domain.AttemptRunning, IdempotencyKey: "tsk_2:1"},
		// A second active attempt for tsk_2 on the same node must not duplicate.
		{ID: "att_3", TaskID: "tsk_2", Number: 2, NodeID: "node-a", State: domain.AttemptRunning, IdempotencyKey: "tsk_2:2"},
		// Terminal attempt is not returned.
		{ID: "att_4", TaskID: "tsk_3", Number: 1, NodeID: "node-a", State: domain.AttemptSucceeded, IdempotencyKey: "tsk_3:1"},
		// Active attempt on a different node is not returned.
		{ID: "att_5", TaskID: "tsk_3", Number: 2, NodeID: "node-b", State: domain.AttemptRunning, IdempotencyKey: "tsk_3:2"},
	}
	for _, a := range attempts {
		a.CreatedAt = now
		a.UpdatedAt = now
		if err := db.CreateAttempt(ctx, a); err != nil {
			t.Fatalf("CreateAttempt %s: %v", a.ID, err)
		}
	}

	got, err := db.ListNodeActiveTaskIDs(ctx, "node-a")
	if err != nil {
		t.Fatalf("ListNodeActiveTaskIDs: %v", err)
	}
	if len(got) != 2 || got[0] != "tsk_1" || got[1] != "tsk_2" {
		t.Fatalf("node-a active tasks = %v, want [tsk_1 tsk_2]", got)
	}

	other, err := db.ListNodeActiveTaskIDs(ctx, "node-b")
	if err != nil {
		t.Fatalf("ListNodeActiveTaskIDs node-b: %v", err)
	}
	if len(other) != 1 || other[0] != "tsk_3" {
		t.Fatalf("node-b active tasks = %v, want [tsk_3]", other)
	}

	missing, err := db.ListNodeActiveTaskIDs(ctx, "node-missing")
	if err != nil {
		t.Fatalf("ListNodeActiveTaskIDs missing node: %v", err)
	}
	if len(missing) != 0 {
		t.Fatalf("missing node active tasks = %v, want empty", missing)
	}
}
