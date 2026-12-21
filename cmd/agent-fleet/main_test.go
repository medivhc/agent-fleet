package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/config"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/runtime/platoon"
	"github.com/medivhc/agent-fleet/internal/scheduler"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
	_ "modernc.org/sqlite"
)

func TestBuildDispatcherWiresConfiguredMode(t *testing.T) {
	db := testutil.NewDB(t)
	res := results.New(results.Deps{Store: db})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := config.Default()
	cfg.Listen = "127.0.0.1:7420"
	cfg.DataDir = t.TempDir()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config: %v", err)
	}
	cfg.Dispatcher.Mode = "agent-runtime"
	d, err := buildDispatcher(cfg, db, res, nil, log)
	if err != nil {
		t.Fatalf("agent-runtime dispatcher: %v", err)
	}
	if _, ok := d.(*scheduler.HTTPDispatcher); !ok {
		t.Fatalf("agent-runtime dispatcher type = %T", d)
	}

	cfg.Dispatcher.Mode = "platoon"
	cfg.Platoon.Endpoint = "http://platoon.internal:7430"
	cfg.Platoon.TokenFile = filepath.Join(t.TempDir(), "missing.token")
	d, err = buildDispatcher(cfg, db, res, nil, log)
	if err != nil {
		t.Fatalf("platoon dispatcher: %v", err)
	}
	if _, ok := d.(*platoon.Dispatcher); !ok {
		t.Fatalf("platoon dispatcher type = %T", d)
	}

	cfg.Dispatcher.Mode = "hybrid"
	cfg.Platoon.Endpoint = "http://platoon.internal:7430"
	d, err = buildDispatcher(cfg, db, res, nil, log)
	if err != nil {
		t.Fatalf("hybrid dispatcher: %v", err)
	}
	nd, ok := d.(*scheduler.NodeDispatcher)
	if !ok {
		t.Fatalf("hybrid dispatcher type = %T", d)
	}
	if got := nd.NodeIDs(); len(got) != 1 || got[0] != "platoon" {
		t.Fatalf("hybrid override nodes = %v, want [platoon]", got)
	}

	cfg.Platoon.Endpoint = "ftp://bad"
	if _, err := buildDispatcher(cfg, db, res, nil, log); err == nil {
		t.Fatal("expected invalid platoon endpoint to fail")
	}
}

func TestNodeSpecsIncludeHybridPlatoonNode(t *testing.T) {
	cfg := config.Default()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Nodes = []config.NodeConfig{{
		ID: "node-a", Endpoint: "http://node-a.internal:7419", MaxConcurrent: 2, Weight: 1,
		Capabilities: map[string]string{"executor": "agent-runtime"},
	}}
	cfg.Dispatcher.Mode = "agent-runtime"
	if got := nodeSpecs(cfg); len(got) != 1 {
		t.Fatalf("agent-runtime node specs = %d, want 1", len(got))
	}

	cfg.Dispatcher.Mode = "hybrid"
	cfg.Platoon.Endpoint = "http://platoon.internal:7430"
	cfg.Platoon.Node.ID = "platoon-v"
	cfg.Platoon.Node.Capabilities = map[string]string{"executor": "platoon"}
	specs := nodeSpecs(cfg)
	if len(specs) != 2 {
		t.Fatalf("hybrid node specs = %+v, want 2", specs)
	}
	var virtual *int
	for i := range specs {
		if specs[i].ID == "platoon-v" {
			virtual = &i
		}
	}
	if virtual == nil {
		t.Fatalf("hybrid specs missing virtual node: %+v", specs)
	}
	v := specs[*virtual]
	if v.Endpoint != domain.PlatoonVirtualEndpoint || v.MaxConcurrent != 4 || v.Weight != 1 ||
		v.Capabilities["executor"] != "platoon" {
		t.Fatalf("virtual node spec = %+v", v)
	}
}

func TestHybridDispatcherAndNodeSpecsWithUpstreams(t *testing.T) {
	db := testutil.NewDB(t)
	res := results.New(results.Deps{Store: db})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := config.Default()
	cfg.Listen = "127.0.0.1:7420"
	cfg.DataDir = t.TempDir()
	cfg.Dispatcher.Mode = "hybrid"
	cfg.Platoon.Endpoint = "http://platoon.internal:7430"
	cfg.Nodes = []config.NodeConfig{{
		ID: "node-a", Endpoint: "http://node-a.internal:7419", MaxConcurrent: 2, Weight: 1,
		Capabilities: map[string]string{"executor": "agent-runtime"},
	}}
	cfg.Platoon.Upstreams = []config.PlatoonUpstreamConfig{
		{
			Node: config.PlatoonNodeConfig{
				ID: "platoon-a", Capabilities: map[string]string{"executor": "platoon", "pool": "alpha"},
				MaxConcurrent: 3, Weight: 2,
			},
			Endpoint: "http://platoon-a.internal:7430",
		},
		{
			Node: config.PlatoonNodeConfig{
				ID: "platoon-b", Capabilities: map[string]string{"executor": "platoon", "pool": "beta"},
				MaxConcurrent: 4, Weight: 1.5,
			},
			Poll: cfg.Platoon.Poll,
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("hybrid upstream config: %v", err)
	}

	d, err := buildDispatcher(cfg, db, res, nil, log)
	if err != nil {
		t.Fatalf("hybrid upstream dispatcher: %v", err)
	}
	nd, ok := d.(*scheduler.NodeDispatcher)
	if !ok {
		t.Fatalf("hybrid upstream dispatcher type = %T", d)
	}
	if got, want := nd.NodeIDs(), []domain.NodeID{"platoon-a", "platoon-b"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("hybrid override nodes = %v, want %v", got, want)
	}

	specs := nodeSpecs(cfg)
	if len(specs) != 3 {
		t.Fatalf("hybrid upstream node specs = %+v, want 3", specs)
	}
	if specs[0].ID != "node-a" {
		t.Fatalf("first spec = %+v", specs[0])
	}
	if specs[1].ID != "platoon-a" || specs[1].Endpoint != domain.PlatoonVirtualEndpoint ||
		specs[1].MaxConcurrent != 3 || specs[1].Weight != 2 || specs[1].Capabilities["pool"] != "alpha" {
		t.Fatalf("platoon-a spec = %+v", specs[1])
	}
	if specs[2].ID != "platoon-b" || specs[2].Endpoint != domain.PlatoonVirtualEndpoint ||
		specs[2].MaxConcurrent != 4 || specs[2].Weight != 1.5 || specs[2].Capabilities["pool"] != "beta" {
		t.Fatalf("platoon-b spec = %+v", specs[2])
	}

	cfg.Platoon.Upstreams[1].Node.ID = "platoon-a"
	if _, err := buildDispatcher(cfg, db, res, nil, log); err == nil {
		t.Fatal("expected duplicate upstream node id to fail")
	}
}

func TestBackupCommandCreatesOnlineSnapshot(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	dbPath := filepath.Join(dir, "agent.db")
	db, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cfgPath := writeMainTestConfig(t, dir)

	out := filepath.Join(dir, "backups", "snapshot.db")
	if err := runBackup([]string{"--config", cfgPath, "--out", out}); err != nil {
		t.Fatalf("runBackup: %v", err)
	}
	info, err := os.Stat(out)
	if err != nil {
		t.Fatalf("backup file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("backup mode = %o, want 600", info.Mode().Perm())
	}
	snap, err := store.Open(ctx, out)
	if err != nil {
		t.Fatalf("open backup: %v", err)
	}
	if err := snap.CheckIntegrity(ctx, true); err != nil {
		t.Fatalf("backup integrity: %v", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := runBackup([]string{"--config", cfgPath, "--out", out}); err == nil {
		t.Fatal("expected backup over existing file to fail")
	}
	if err := runBackup([]string{"--config", cfgPath}); err == nil {
		t.Fatal("expected backup without --out to fail")
	}
}

func TestCoordRefusesCorruptDatabaseWithPath(t *testing.T) {
	dir := t.TempDir()
	corrupt := append([]byte(nil), []byte("this is not a sqlite database file ")...)
	for len(corrupt) < 4096 {
		corrupt = append(corrupt, byte(len(corrupt)))
	}
	dbPath := filepath.Join(dir, "agent.db")
	if err := os.WriteFile(dbPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := writeMainTestConfig(t, dir)
	err := runCoord([]string{"--config", cfgPath})
	if err == nil {
		t.Fatal("expected corrupt database to refuse startup")
	}
	if !strings.Contains(err.Error(), dbPath) && !strings.Contains(err.Error(), "agent.db") {
		t.Fatalf("startup error does not name database path: %v", err)
	}
}

// seedAuditDB creates a migrated database with two hash-chained audit events.
// When tamper is true it drops the update trigger and rewrites seq 2 out of
// band, matching the store-level tamper simulation.
func seedAuditDB(t *testing.T, dir string, tamper bool) string {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(dir, "agent.db")
	db, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	for i, action := range []string{"task.create", "task.cancel"} {
		if _, err := db.AppendAuditEvent(ctx, store.AuditEvent{
			Actor:  "tester",
			Action: action,
			Detail: json.RawMessage(`{"n":` + strconv.Itoa(i+1) + `}`),
		}); err != nil {
			t.Fatalf("AppendAuditEvent %s: %v", action, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close seed db: %v", err)
	}
	if tamper {
		raw, err := sql.Open("sqlite", "file:"+dbPath)
		if err != nil {
			t.Fatal(err)
		}
		for _, stmt := range []string{
			`DROP TRIGGER audit_no_update`,
			`UPDATE audit_events SET detail_json='{"tampered":true}' WHERE seq=2`,
		} {
			if _, err := raw.ExecContext(ctx, stmt); err != nil {
				_ = raw.Close()
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		if err := raw.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return dbPath
}

func TestVerifyAuditChainAtStartup(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := seedAuditDB(t, dir, false)
	db, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rec := audit.New(db, clock.System{})
	metrics := obs.NewPrometheusMetrics()
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := verifyAuditChainAtStartup(ctx, rec, metrics, log, dbPath); err != nil {
		t.Fatalf("healthy chain rejected: %v", err)
	}
	if !strings.Contains(buf.String(), "audit chain verified") || !strings.Contains(buf.String(), "events=2") {
		t.Fatalf("startup log = %q", buf.String())
	}
	var rendered bytes.Buffer
	metrics.Render(&rendered)
	if !strings.Contains(rendered.String(), "fleet_audit_chain_ok 1") {
		t.Fatalf("metrics = %s, want fleet_audit_chain_ok 1", rendered.String())
	}

	// Tamper a fresh copy and confirm the startup guard refuses with the first
	// broken sequence and the database path (but no event payload).
	tamperDir := t.TempDir()
	tamperedPath := seedAuditDB(t, tamperDir, true)
	tdb, err := store.Open(ctx, tamperedPath)
	if err != nil {
		t.Fatal(err)
	}
	defer tdb.Close()
	err = verifyAuditChainAtStartup(ctx, audit.New(tdb, clock.System{}), nil, nil, tamperedPath)
	if err == nil {
		t.Fatal("tampered audit chain accepted at startup")
	}
	for _, want := range []string{"audit chain broken", tamperedPath, "seq 2", "hash mismatch"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("startup error %q missing %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "tampered") {
		t.Fatalf("startup error leaked audit detail: %v", err)
	}
}

func TestCoordRefusesBrokenAuditChain(t *testing.T) {
	dir := t.TempDir()
	seedAuditDB(t, dir, true)
	cfgPath := writeMainTestConfig(t, dir)
	err := runCoord([]string{"--config", cfgPath})
	if err == nil {
		t.Fatal("expected coord to refuse startup on broken audit chain")
	}
	for _, want := range []string{"audit chain broken", "agent.db", "seq 2", "hash mismatch"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("coord startup error %q missing %q", err, want)
		}
	}
}

func TestAuditCommandVerifiesChainOffline(t *testing.T) {
	dir := t.TempDir()
	seedAuditDB(t, dir, false)
	cfgPath := writeMainTestConfig(t, dir)
	if err := runAudit([]string{"--config", cfgPath}); err != nil {
		t.Fatalf("runAudit healthy chain: %v", err)
	}

	tamperDir := t.TempDir()
	seedAuditDB(t, tamperDir, true)
	tamperCfg := writeMainTestConfig(t, tamperDir)
	err := runAudit([]string{"--config", tamperCfg})
	if err == nil {
		t.Fatal("expected audit command to fail on broken chain")
	}
	for _, want := range []string{"chain broken", "seq 2", "hash mismatch"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("audit error %q missing %q", err, want)
		}
	}

	missingDir := t.TempDir()
	missingCfg := writeMainTestConfig(t, missingDir)
	if err := runAudit([]string{"--config", missingCfg}); err == nil || !strings.Contains(err.Error(), "database") {
		t.Fatalf("missing database error = %v", err)
	}
}

func writeMainTestConfig(t *testing.T, dir string) string {
	t.Helper()
	body := `{"coordinator_id":"fleet-test","listen":"127.0.0.1:7420","data_dir":` + strconv.Quote(dir) + `}`
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
