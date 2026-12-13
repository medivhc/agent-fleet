// Command agent-fleet is the coordinator binary. W-02 wires configuration,
// SQLite migration and a health-only HTTP skeleton; the scheduler and task API
// are filled in by W-10/W-11.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/medivhc/agent-fleet/internal/api"
	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/config"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/store"
)

// Set with -ldflags "-X main.version=... -X main.commit=... -X main.buildDate=...".
var (
	version   = "dev"
	commit    = "unknown"
	buildDate = "unknown"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		usage()
		return 2
	}
	var err error
	switch args[0] {
	case "coord":
		err = runCoord(args[1:])
	case "doctor":
		err = runDoctor(args[1:])
	case "migrate":
		err = runMigrate(args[1:])
	case "version":
		fmt.Printf("agent-fleet %s (commit %s, built %s)\n", version, commit, buildDate)
		return 0
	case "help", "-h", "--help":
		usage()
		return 0
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", args[0])
		usage()
		return 2
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "agent-fleet:", err)
		return 1
	}
	return 0
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: agent-fleet <coord|doctor|migrate|version> [flags]

  coord    start the coordinator (W-02: health/version only)
  doctor   check configuration (W-02 placeholder; W-10 adds probes)
  migrate  apply embedded SQLite migrations and exit
  version  print version/commit/build date
`)
}

func newFlagSet(name string) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	def := os.Getenv("AGENT_FLEET_CONFIG")
	path := fs.String("config", def, "path to config.json (env AGENT_FLEET_CONFIG)")
	return fs, path
}

func runCoord(args []string) error {
	fs, cfgPath := newFlagSet("coord")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := loadConfig(*cfgPath)
	if err != nil {
		return err
	}
	// The HTTP auth layer lands in W-10. Until then, refuse to expose the
	// skeleton unauthenticated on a non-loopback address.
	if !config.IsLoopbackListen(cfg.Listen) {
		return fmt.Errorf("coord: listen %q is not loopback; HTTP auth is not implemented until W-10", cfg.Listen)
	}

	log := obs.NewLogger(os.Stderr, "info")
	if err := ensureDataDir(cfg.DataDir); err != nil {
		return err
	}
	db, err := store.Open(context.Background(), filepath.Join(cfg.DataDir, "agent.db"))
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Migrate(context.Background()); err != nil {
		return err
	}

	// >>> W-10/W-11 TODO: acquire <data_dir>/coordinator.lock, take the
	// coordinator lease, register configured nodes, start the prober,
	// scheduler, dispatcher and reconciler before listening.
	handler := api.New(api.Deps{
		Store:   db,
		Clock:   clock.System{},
		Version: version,
	}).Handler()

	httpSrv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Info("coord listening", "addr", cfg.Listen, "skeleton", true)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return fmt.Errorf("coord: serve: %w", err)
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("coord: shutdown: %w", err)
	}
	log.Info("coord stopped")
	return nil
}

func runDoctor(args []string) error {
	fs, cfgPath := newFlagSet("doctor")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg := config.Default()
	if *cfgPath != "" {
		var err error
		cfg, err = config.Load(*cfgPath)
		if err != nil {
			return err
		}
	}
	fmt.Println("agent-fleet doctor (W-02 placeholder)")
	if *cfgPath == "" {
		fmt.Println("config: defaults (pass --config to validate a real file)")
	} else {
		fmt.Println("config: ok")
	}
	fmt.Printf("coordinator_id: %s\n", cfg.CoordinatorID)
	fmt.Printf("listen: %s\n", cfg.Listen)
	fmt.Printf("data_dir: %s\n", cfg.DataDir)
	fmt.Printf("nodes: %d configured\n", len(cfg.Nodes))
	// >>> W-10 TODO: check DB/migrations, token file permissions, DNS/TCP,
	// /healthz, /version, and capability matching; warn on public endpoints.
	fmt.Println("db: not checked (W-10)")
	fmt.Println("nodes: not probed (W-10)")
	fmt.Println("doctor: ok (placeholder)")
	return nil
}

func runMigrate(args []string) error {
	fs, cfgPath := newFlagSet("migrate")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := loadConfig(*cfgPath)
	if err != nil {
		return err
	}
	if err := ensureDataDir(cfg.DataDir); err != nil {
		return err
	}
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(cfg.DataDir, "agent.db"))
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		return err
	}
	fmt.Printf("migrate: ok (%s)\n", filepath.Join(cfg.DataDir, "agent.db"))
	return nil
}

func loadConfig(path string) (config.Config, error) {
	if path == "" {
		return config.Config{}, errors.New("config: --config is required (or set AGENT_FLEET_CONFIG)")
	}
	return config.Load(path)
}

func ensureDataDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create data_dir %s: %w", dir, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return fmt.Errorf("chmod data_dir %s: %w", dir, err)
	}
	return nil
}
