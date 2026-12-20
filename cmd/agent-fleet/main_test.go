package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/medivhc/agent-fleet/internal/config"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/runtime/platoon"
	"github.com/medivhc/agent-fleet/internal/scheduler"
	"github.com/medivhc/agent-fleet/internal/store"
	"github.com/medivhc/agent-fleet/internal/testutil"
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

func writeMainTestConfig(t *testing.T, dir string) string {
	t.Helper()
	body := `{"coordinator_id":"fleet-test","listen":"127.0.0.1:7420","data_dir":` + strconv.Quote(dir) + `}`
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
