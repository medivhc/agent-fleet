package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/registry"
)

type fakeRegistry struct {
	nodes map[domain.NodeID]domain.Node
	marks []domain.NodeStatus
}

func newFakeRegistry(nodes ...domain.Node) *fakeRegistry {
	m := make(map[domain.NodeID]domain.Node, len(nodes))
	for _, n := range nodes {
		m[n.ID] = n
	}
	return &fakeRegistry{nodes: m}
}

func (f *fakeRegistry) Register(context.Context, registry.NodeSpec) (domain.Node, error) {
	return domain.Node{}, nil
}

func (f *fakeRegistry) Heartbeat(context.Context, registry.Heartbeat) error { return nil }

func (f *fakeRegistry) Snapshot(context.Context) ([]domain.Node, error) {
	out := make([]domain.Node, 0, len(f.nodes))
	for _, n := range f.nodes {
		out = append(out, n)
	}
	return out, nil
}

func (f *fakeRegistry) Mark(_ context.Context, id domain.NodeID, st domain.NodeStatus, _ string) error {
	n, ok := f.nodes[id]
	if !ok {
		return domain.ErrNotFound
	}
	n.Status = st
	f.nodes[id] = n
	f.marks = append(f.marks, st)
	return nil
}

func TestListNodes(t *testing.T) {
	fr := newFakeRegistry(
		domain.Node{ID: "node-a", Status: domain.NodeHealthy},
		domain.Node{ID: "node-b", Status: domain.NodeOffline},
	)
	srv := New(Deps{Registry: fr})

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/nodes", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Nodes []domain.Node `json:"nodes"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Nodes) != 2 {
		t.Fatalf("nodes = %v", body.Nodes)
	}
}

func TestDrainAndResumeNode(t *testing.T) {
	fr := newFakeRegistry(domain.Node{ID: "node-a", Status: domain.NodeHealthy})
	srv := New(Deps{Registry: fr})

	drain := httptest.NewRecorder()
	srv.Handler().ServeHTTP(drain, httptest.NewRequest(http.MethodPost, "/v1/nodes/node-a/drain", nil))
	if drain.Code != http.StatusAccepted {
		t.Fatalf("drain status = %d: %s", drain.Code, drain.Body.String())
	}
	if got := fr.nodes["node-a"].Status; got != domain.NodeDraining {
		t.Fatalf("stored status = %s, want draining", got)
	}

	resume := httptest.NewRecorder()
	srv.Handler().ServeHTTP(resume, httptest.NewRequest(http.MethodPost, "/v1/nodes/node-a/resume", nil))
	if resume.Code != http.StatusAccepted {
		t.Fatalf("resume status = %d: %s", resume.Code, resume.Body.String())
	}
	if got := fr.nodes["node-a"].Status; got != domain.NodePending {
		t.Fatalf("stored status = %s, want pending", got)
	}
	if len(fr.marks) != 2 || fr.marks[0] != domain.NodeDraining || fr.marks[1] != domain.NodePending {
		t.Fatalf("marks = %v", fr.marks)
	}
}

func TestNodeNotFound(t *testing.T) {
	srv := New(Deps{Registry: newFakeRegistry()})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/nodes/missing/drain", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	var body errorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error.Code != "node_not_found" {
		t.Fatalf("code = %q", body.Error.Code)
	}
}

func TestNodesWithoutRegistry(t *testing.T) {
	srv := New(Deps{})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/nodes", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}
