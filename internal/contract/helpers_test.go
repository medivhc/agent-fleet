// Package contract holds black-box contract tests that exercise documented
// cross-layer behavior through public package APIs: the HTTP control plane,
// the SQLite store, configuration loading and the documented defaults. Tests
// here intentionally avoid unexported helpers from the implementation packages
// so they pin the contract a real coordinator exposes.
package contract

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/medivhc/agent-fleet/internal/api"
	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/id"
	"github.com/medivhc/agent-fleet/internal/migration"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/store"
)

type contractEnv struct {
	srv    *api.Server
	db     *store.DB
	dbPath string
	reg    *stubRegistry
	audit  audit.Recorder
}

func newContractEnv(t *testing.T, token string) *contractEnv {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "contract.db")
	db, err := store.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	reg := newStubRegistry(domain.Node{ID: "node-a", Status: domain.NodeHealthy})
	rec := audit.New(db, clock.System{})
	srv := api.New(api.Deps{
		Store:         db,
		Results:       results.New(results.Deps{Store: db}),
		Registry:      reg,
		Migrator:      stubMigrator{},
		Audit:         rec,
		Clock:         clock.System{},
		IDs:           id.New(),
		CoordinatorID: "fleet-contract",
		Version:       "1.0.0-test",
		Commit:        "abc123",
		BuildDate:     "2026-12-20T00:00:00Z",
		AuthToken:     token,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Metrics:       obs.NewPrometheusMetrics(),
	})
	return &contractEnv{srv: srv, db: db, dbPath: dbPath, reg: reg, audit: rec}
}

type stubRegistry struct {
	nodes map[domain.NodeID]domain.Node
	err   error
}

var _ registry.Registry = (*stubRegistry)(nil)

func newStubRegistry(nodes ...domain.Node) *stubRegistry {
	m := make(map[domain.NodeID]domain.Node, len(nodes))
	for _, n := range nodes {
		m[n.ID] = n
	}
	return &stubRegistry{nodes: m}
}

func (r *stubRegistry) Register(context.Context, registry.NodeSpec) (domain.Node, error) {
	return domain.Node{}, r.err
}

func (r *stubRegistry) Heartbeat(context.Context, registry.Heartbeat) error { return r.err }

func (r *stubRegistry) Snapshot(context.Context) ([]domain.Node, error) {
	if r.err != nil {
		return nil, r.err
	}
	out := make([]domain.Node, 0, len(r.nodes))
	for _, n := range r.nodes {
		out = append(out, n)
	}
	return out, nil
}

func (r *stubRegistry) Mark(_ context.Context, id domain.NodeID, st domain.NodeStatus, _ string) error {
	if r.err != nil {
		return r.err
	}
	n, ok := r.nodes[id]
	if !ok {
		return domain.ErrNotFound
	}
	n.Status = st
	r.nodes[id] = n
	return nil
}

type stubMigrator struct {
	planErr error
	execErr error
}

var _ migration.Migrator = stubMigrator{}

func (m stubMigrator) Plan(context.Context, domain.Task, domain.Node, domain.Node) (migration.Plan, error) {
	if m.planErr != nil {
		return migration.Plan{}, m.planErr
	}
	return migration.Plan{}, nil
}

func (m stubMigrator) Execute(context.Context, migration.Plan) (migration.Result, error) {
	if m.execErr != nil {
		return migration.Result{}, m.execErr
	}
	return migration.Result{}, nil
}

func doReq(srv *api.Server, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

type wireError struct {
	Error struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		Retryable *bool  `json:"retryable"`
	} `json:"error"`
}

// requireErrorEnvelope asserts the §12.1 error shape shared by every error
// path: JSON content type, one top-level error object with code/message and a
// present retryable boolean, plus X-Request-ID on the response.
func requireErrorEnvelope(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantCode string) wireError {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, wantStatus, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Fatalf("X-Request-ID missing on error %d: headers=%v", rec.Code, rec.Header())
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &top); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body.String(), err)
	}
	if _, ok := top["error"]; !ok || len(top) != 1 {
		t.Fatalf("error body top-level keys = %v, want only error: %s", top, rec.Body.String())
	}
	var env wireError
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope %q: %v", rec.Body.String(), err)
	}
	if env.Error.Code == "" || env.Error.Message == "" || env.Error.Retryable == nil {
		t.Fatalf("incomplete error envelope: %s", rec.Body.String())
	}
	if wantCode != "" && env.Error.Code != wantCode {
		t.Fatalf("error code = %q, want %q; body = %s", env.Error.Code, wantCode, rec.Body.String())
	}
	return env
}

func createTask(t *testing.T, srv *api.Server, body string, headers map[string]string) string {
	t.Helper()
	rec := doReq(srv, http.MethodPost, "/v1/tasks", body, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create task status = %d body = %s", rec.Code, rec.Body.String())
	}
	var out struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.ID == "" {
		t.Fatalf("create task body = %s err = %v", rec.Body.String(), err)
	}
	return out.ID
}
