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
		ID:            "node-a",
		Endpoint:      "http://node-a.internal:7419",
		Status:        domain.NodePending,
		Version:       "1.2.3",
		Platform:      "linux/amd64",
		Capabilities:  map[string]string{"os": "linux", "arch": "amd64"},
		Labels:        map[string]string{"tier": "fast"},
		MaxConcurrent: 4,
		Weight:        2.5,
		Running:       1,
		Queued:        2,
		Load:          0.75,
		LatencyMS:     12.5,
		FailureCount:  0,
		CooldownUntil: &cooldown,
		LastHeartbeat: base,
		RegisteredAt:  base,
		UpdatedAt:     base,
		TokenRef:      "node-a",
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
		Status:        domain.NodeHealthy,
		Version:       "2.0.0",
		Platform:      "linux/arm64",
		LatencyMS:     42.5,
		FailureCount:  2,
		CooldownUntil: nil,
		LastHeartbeat: at,
		At:            at,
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
	if got.LatencyMS != 42.5 || got.FailureCount != 2 {
		t.Fatalf("metrics = %v / %d", got.LatencyMS, got.FailureCount)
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
