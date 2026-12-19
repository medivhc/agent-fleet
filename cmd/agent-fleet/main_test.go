package main

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/medivhc/agent-fleet/internal/config"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/runtime/platoon"
	"github.com/medivhc/agent-fleet/internal/scheduler"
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

	cfg.Platoon.Endpoint = "ftp://bad"
	if _, err := buildDispatcher(cfg, db, res, nil, log); err == nil {
		t.Fatal("expected invalid platoon endpoint to fail")
	}
}
