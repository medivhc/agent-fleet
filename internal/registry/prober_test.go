package registry

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/runtime/agentruntime"
)

func runtimeServer(t *testing.T, healthStatus int, version string) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(healthStatus)
	})
	mux.HandleFunc("GET /v1/version", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"version":"` + version + `","goos":"linux","goarch":"amd64"}`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

type staticFactory map[domain.NodeID]runtime.RuntimeClient

func (f staticFactory) ForNode(_ context.Context, n domain.Node) (runtime.RuntimeClient, error) {
	c, ok := f[n.ID]
	if !ok {
		return nil, fmt.Errorf("no client for %s", n.ID)
	}
	return c, nil
}

func TestProberProbesNodes(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	reg, clk, db := newTestRegistry(t, base)

	healthySrv := runtimeServer(t, http.StatusOK, "1.0.0")
	deadSrv := runtimeServer(t, http.StatusInternalServerError, "0.0.0")
	healthyClient, err := agentruntime.New(agentruntime.Options{BaseURL: healthySrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	deadClient, err := agentruntime.New(agentruntime.Options{BaseURL: deadSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	factory := staticFactory{
		domain.NodeID("node-a"): healthyClient,
		domain.NodeID("node-b"): deadClient,
	}

	for _, id := range []string{"node-a", "node-b"} {
		if _, err := reg.Register(ctx, nodeSpec(id)); err != nil {
			t.Fatal(err)
		}
	}

	p := NewProber(reg, db, factory, clk, ProberOptions{
		Interval: time.Second, Timeout: time.Second,
	})
	if err := p.ProbeOnce(ctx); err != nil {
		t.Fatalf("ProbeOnce: %v", err)
	}

	byID := snapshotByID(t, reg)
	a := byID["node-a"]
	if a.Status != domain.NodeHealthy {
		t.Fatalf("node-a status = %s, want healthy", a.Status)
	}
	if a.Version != "1.0.0" || a.Platform != "linux/amd64" {
		t.Fatalf("node-a version/platform = %q/%q", a.Version, a.Platform)
	}
	b := byID["node-b"]
	if b.Status != domain.NodePending || b.FailureCount != 1 {
		t.Fatalf("node-b = %s / failures %d, want pending / 1", b.Status, b.FailureCount)
	}

	// Once the TTL since the last successful heartbeat has passed, the failing
	// node is marked offline by the next sweep.
	clk.Advance(40 * time.Second)
	if err := p.ProbeOnce(ctx); err != nil {
		t.Fatalf("second ProbeOnce: %v", err)
	}
	byID = snapshotByID(t, reg)
	if got := byID["node-b"]; got.Status != domain.NodeOffline {
		t.Fatalf("node-b status = %s, want offline", got.Status)
	}
	if got := byID["node-a"]; got.Status != domain.NodeHealthy {
		t.Fatalf("node-a status = %s, want healthy", got.Status)
	}
}

func TestProberQuarantinesAuthFailure(t *testing.T) {
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000).UTC()
	reg, clk, db := newTestRegistry(t, base)

	srv := runtimeServer(t, http.StatusUnauthorized, "1.0.0")
	client, err := agentruntime.New(agentruntime.Options{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Register(ctx, nodeSpec("node-a")); err != nil {
		t.Fatal(err)
	}

	p := NewProber(reg, db, staticFactory{domain.NodeID("node-a"): client}, clk, ProberOptions{
		Interval: time.Second, Timeout: time.Second,
	})
	if err := p.ProbeOnce(ctx); err != nil {
		t.Fatalf("ProbeOnce: %v", err)
	}
	if got := snapshotByID(t, reg)["node-a"]; got.Status != domain.NodeQuarantined {
		t.Fatalf("status = %s, want quarantined", got.Status)
	}
}

func snapshotByID(t *testing.T, reg Registry) map[domain.NodeID]domain.Node {
	t.Helper()
	nodes, err := reg.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[domain.NodeID]domain.Node, len(nodes))
	for _, n := range nodes {
		out[n.ID] = n
	}
	return out
}
