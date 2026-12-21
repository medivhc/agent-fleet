// Command agent-fleet is the coordinator binary. It loads configuration,
// acquires the process-level coordinator lock, migrates SQLite, registers
// nodes, runs the heartbeat prober and scheduler, and serves the task API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/medivhc/agent-fleet/internal/api"
	"github.com/medivhc/agent-fleet/internal/audit"
	"github.com/medivhc/agent-fleet/internal/clock"
	"github.com/medivhc/agent-fleet/internal/config"
	"github.com/medivhc/agent-fleet/internal/coordlock"
	"github.com/medivhc/agent-fleet/internal/discovery"
	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/id"
	"github.com/medivhc/agent-fleet/internal/maintenance"
	"github.com/medivhc/agent-fleet/internal/migration"
	"github.com/medivhc/agent-fleet/internal/obs"
	"github.com/medivhc/agent-fleet/internal/registry"
	"github.com/medivhc/agent-fleet/internal/results"
	"github.com/medivhc/agent-fleet/internal/routing"
	"github.com/medivhc/agent-fleet/internal/runtime"
	"github.com/medivhc/agent-fleet/internal/runtime/agentruntime"
	"github.com/medivhc/agent-fleet/internal/runtime/platoon"
	"github.com/medivhc/agent-fleet/internal/scheduler"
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
	case "backup":
		err = runBackup(args[1:])
	case "audit":
		err = runAudit(args[1:])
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
		if errors.Is(err, coordlock.ErrLocked) {
			return 3
		}
		return 1
	}
	return 0
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: agent-fleet <coord|doctor|migrate|backup|audit|version> [flags]

  coord    start the coordinator (health/version + node management)
  doctor   validate configuration and probe configured nodes
  migrate  apply embedded SQLite migrations and exit
  backup   create an online SQLite backup with VACUUM INTO (--out required)
  audit    verify the control-plane audit hash chain and exit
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
	log := obs.NewLogger(os.Stderr, "info")
	metrics := obs.NewPrometheusMetrics()
	if err := ensureDataDir(cfg.DataDir); err != nil {
		return err
	}
	// Startup order §3.3: take the process lock before touching SQLite so a
	// second coordinator exits instead of racing migrations or dispatch.
	lock, err := coordlock.Acquire(filepath.Join(cfg.DataDir, "coordinator.lock"))
	if err != nil {
		return err
	}
	defer func() {
		if err := lock.Release(); err != nil {
			log.Warn("coordinator lock release failed", "err", err)
		}
	}()
	apiToken, err := config.LoadOrCreateAPIToken(cfg.APITokenFile)
	if err != nil {
		return fmt.Errorf("coord: API token: %w", err)
	}
	if !config.IsLoopbackListen(cfg.Listen) && apiToken == "" {
		return fmt.Errorf("coord: listen %q is not loopback and API auth is not configured", cfg.Listen)
	}
	dbPath := filepath.Join(cfg.DataDir, "agent.db")
	db, err := store.Open(context.Background(), dbPath)
	if err != nil {
		return fmt.Errorf("coord: open database %s: %w", dbPath, err)
	}
	defer db.Close()
	if cfg.Storage.IntegrityCheck != "off" {
		if err := db.CheckIntegrity(context.Background(), cfg.Storage.IntegrityCheck != "full"); err != nil {
			return fmt.Errorf("coord: refusing to start with database %s: %w", dbPath, err)
		}
	}
	if err := db.Migrate(context.Background()); err != nil {
		return fmt.Errorf("coord: migrate database %s: %w", dbPath, err)
	}
	if res, err := db.CheckpointWAL(context.Background()); err != nil {
		log.Warn("startup wal checkpoint failed", "err", err)
	} else if res.Busy != 0 {
		log.Warn("startup wal checkpoint busy", "log_frames", res.LogFrames, "checkpointed", res.Checkpointed)
	}
	// §13.2 requires the audit hash chain to be verified at startup. Refuse to
	// serve or append to a broken chain so tampering is detected before the
	// coordinator accepts any new control-plane action.
	auditRec := audit.New(db, clock.System{})
	if err := verifyAuditChainAtStartup(context.Background(), auditRec, metrics, log, dbPath); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	leaseOwner := fmt.Sprintf("%s/%d", cfg.CoordinatorID, os.Getpid())
	leaseTTL := cfg.LeaseTTL.Std()
	if _, ok, err := db.AcquireCoordinatorLease(ctx, leaseOwner, leaseTTL, time.Now().UTC()); err != nil {
		return fmt.Errorf("coord: acquire coordinator lease: %w", err)
	} else if !ok {
		return fmt.Errorf("coord: coordinator lease for %s is held by another owner", cfg.CoordinatorID)
	}
	leaseCtx, stopLease := context.WithCancel(context.Background())
	leaseDone := make(chan struct{})
	go func() {
		defer close(leaseDone)
		interval := leaseTTL / 3
		if interval < 50*time.Millisecond {
			interval = 50 * time.Millisecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-leaseCtx.Done():
				return
			case <-ticker.C:
				rctx, cancel := context.WithTimeout(leaseCtx, time.Second)
				_, rerr := db.RenewCoordinatorLease(rctx, leaseOwner, leaseTTL, time.Now().UTC())
				cancel()
				if rerr != nil {
					if leaseCtx.Err() == nil {
						log.Warn("coordinator lease renew failed; stopping coordinator", "err", rerr)
						stop()
					}
					return
				}
			}
		}
	}()
	defer func() {
		stopLease()
		<-leaseDone
		rctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := db.ReleaseCoordinatorLease(rctx, leaseOwner); err != nil {
			log.Warn("coordinator lease release failed", "err", err)
		}
	}()

	// §3.3 startup order: register configured nodes (pending), take one probe
	// sweep, then start the HTTP server and the periodic prober.
	specs := nodeSpecs(cfg)
	rtFactory := buildRuntimeFactory(cfg, log)
	reg := registry.New(registry.Deps{
		Store:     db,
		Discovery: discovery.NewStatic(specs),
		Runtime:   rtFactory,
		Audit:     auditRec,
		Metrics:   metrics,
		Clock:     clock.System{},
		NodeTTL:   cfg.NodeTTL.Std(),
	})
	for _, spec := range specs {
		if _, err := reg.Register(context.Background(), spec); err != nil {
			return fmt.Errorf("coord: register node %s: %w", spec.ID, err)
		}
	}
	prober := registry.NewProber(reg, db, rtFactory, clock.System{}, registry.ProberOptions{
		Interval: cfg.HeartbeatInterval.Std(),
		Timeout:  2 * time.Second,
		Logger:   log,
	})
	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 5*time.Second)
	if err := prober.ProbeOnce(probeCtx); err != nil {
		log.Warn("initial node probe incomplete", "err", err)
	}
	cancelProbe()

	proberDone := make(chan struct{})
	go func() {
		defer close(proberDone)
		prober.Run(ctx)
	}()

	resSvc := results.New(results.Deps{
		Store:       db,
		Clock:       clock.System{},
		Metrics:     metrics,
		BaseBackoff: cfg.Retry.BaseBackoff.Std(),
		MaxBackoff:  cfg.Retry.MaxBackoff.Std(),
		Jitter:      cfg.Retry.Jitter,
	})
	migrator := migration.New(db, rtFactory, migration.Options{
		Clock: clock.System{},
		IDs:   id.New(),
		Mode:  domain.MigrationMode(cfg.Migration.Mode),
	})

	router := routing.New(routing.Options{
		WeightCapacity:   cfg.Routing.WeightCapacity,
		WeightHealth:     cfg.Routing.WeightHealth,
		WeightLatency:    cfg.Routing.WeightLatency,
		WeightAffinity:   cfg.Routing.WeightAffinity,
		WeightPreference: cfg.Routing.WeightPreference,
		LatencyCapMS:     cfg.Routing.LatencyCapMS,
	})
	dispatcher, err := buildDispatcher(cfg, db, resSvc, rtFactory, log)
	if err != nil {
		return fmt.Errorf("coord: %w", err)
	}
	sched := scheduler.New(scheduler.Deps{
		Store:      db,
		Registry:   reg,
		Router:     router,
		Runtime:    rtFactory,
		Dispatcher: dispatcher,
		Results:    resSvc,
		Migrator:   migrator,
		Audit:      auditRec,
		Metrics:    metrics,
		Clock:      clock.System{},
		IDs:        id.New(),
		Logger:     log,
		Options: scheduler.Options{
			MaxRunningTasks:        cfg.MaxRunningTasks,
			MaxQueue:               cfg.MaxQueue,
			IssuerMaxRunning:       cfg.IssuerMaxRunning,
			DispatchWorkers:        cfg.DispatchWorkers,
			DefaultMaxAttempts:     cfg.DefaultMaxAttempts,
			LeaseTTL:               cfg.LeaseTTL.Std(),
			ReconcileInterval:      cfg.ReconcileInterval.Std(),
			AutoMigrateBackoff:     cfg.AutoMigration.Backoff.Std(),
			AutoMigrateMaxFailures: cfg.AutoMigration.MaxFailures,
		},
	})
	if err := sched.Start(ctx); err != nil {
		return fmt.Errorf("coord: start scheduler: %w", err)
	}
	maint := maintenance.New(db, maintenance.Options{
		CleanupInterval:          cfg.Storage.CleanupInterval.Std(),
		IdempotencySweepInterval: cfg.Storage.IdempotencySweepInterval.Std(),
		TaskEventRetention:       cfg.Storage.TaskEventRetention.Std(),
		TerminalTaskRetention:    cfg.Storage.TerminalTaskRetention.Std(),
		BatchSize:                cfg.Storage.CleanupBatchSize,
		WALCheckpointInterval:    cfg.Storage.WALCheckpointInterval.Std(),
		ArchiveDir:               cfg.EffectiveArchiveDir(),
		Logger:                   log,
	})
	maintDone := make(chan struct{})
	go func() {
		defer close(maintDone)
		maint.Run(ctx)
	}()
	defer func() { <-maintDone }()
	stopScheduler := func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace.Std())
		defer cancel()
		if err := sched.Stop(shutdownCtx); err != nil {
			log.Warn("scheduler stop incomplete", "err", err)
		}
	}

	apiServer := api.New(api.Deps{
		Store:         db,
		Scheduler:     sched,
		Registry:      reg,
		Results:       resSvc,
		Migrator:      migrator,
		Audit:         auditRec,
		Clock:         clock.System{},
		IDs:           id.New(),
		Version:       version,
		Commit:        commit,
		BuildDate:     buildDate,
		CoordinatorID: cfg.CoordinatorID,
		AuthToken:     apiToken,
		MaxQueue:      cfg.MaxQueue,
		Logger:        log,
		Metrics:       metrics,
	})
	apiServer.SetHealthState(api.HealthStarting)
	handler := apiServer.Handler()

	httpSrv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		apiServer.SetHealthState(api.HealthReady)
		log.Info("coord listening", "addr", cfg.Listen, "nodes", len(specs), "auth", apiToken != "")
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		stop()
		<-proberDone
		stopScheduler()
		return fmt.Errorf("coord: serve: %w", err)
	case <-ctx.Done():
	}
	apiServer.SetHealthState(api.HealthDraining)
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace.Std())
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		stopScheduler()
		return fmt.Errorf("coord: shutdown: %w", err)
	}
	<-proberDone
	stopScheduler()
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
	fmt.Println("agent-fleet doctor")
	if *cfgPath == "" {
		fmt.Println("config: defaults (pass --config to validate a real file)")
	} else {
		fmt.Println("config: ok")
	}
	fmt.Printf("coordinator_id: %s\n", cfg.CoordinatorID)
	fmt.Printf("listen: %s\n", cfg.Listen)
	fmt.Printf("data_dir: %s\n", cfg.DataDir)
	fmt.Printf("nodes: %d configured\n", len(cfg.Nodes))
	fmt.Printf("backpressure: max_running=%d max_queue=%d issuer_max_running=%d\n",
		cfg.MaxRunningTasks, cfg.MaxQueue, cfg.IssuerMaxRunning)
	fmt.Printf("dispatcher: mode=%s poll=%s sse_silence=%s fallback_poll=%s progress_throttle=%s\n",
		cfg.Dispatcher.Mode, cfg.Dispatcher.PollInterval.Std(), cfg.Dispatcher.SSESilenceTimeout.Std(),
		cfg.Dispatcher.FallbackPollInterval.Std(), cfg.Dispatcher.ProgressThrottle.Std())
	fmt.Printf("auto_migration: backoff=%s max_failures=%d\n",
		cfg.AutoMigration.Backoff.Std(), cfg.AutoMigration.MaxFailures)
	physical := "unsupported"
	if cfg.Migration.Mode == "physical" {
		physical = "requested (runtime export/import required)"
	}
	fmt.Printf("migration: mode=%s physical_migration=%s\n", cfg.Migration.Mode, physical)
	fmt.Printf("storage: cleanup=%s idem_sweep=%s event_retention=%s task_retention=%s batch=%d wal_checkpoint=%s integrity=%s archive_dir=%s\n",
		cfg.Storage.CleanupInterval.Std(), cfg.Storage.IdempotencySweepInterval.Std(),
		cfg.Storage.TaskEventRetention.Std(), cfg.Storage.TerminalTaskRetention.Std(),
		cfg.Storage.CleanupBatchSize, cfg.Storage.WALCheckpointInterval.Std(),
		cfg.Storage.IntegrityCheck, cfg.EffectiveArchiveDir())
	var hybridUpstreams []config.PlatoonUpstreamConfig
	if cfg.Dispatcher.Mode == "hybrid" {
		hybridUpstreams = cfg.EffectivePlatoonUpstreams()
	}
	if cfg.Platoon.Endpoint != "" || cfg.Dispatcher.Mode == "platoon" || cfg.Dispatcher.Mode == "hybrid" {
		fmt.Printf("platoon: endpoint=%s default_to=%s token=%t\n",
			cfg.Platoon.Endpoint, cfg.Platoon.DefaultTo, cfg.Platoon.TokenFile != "")
	}
	if cfg.Dispatcher.Mode == "hybrid" {
		if len(cfg.Platoon.Upstreams) == 0 {
			fmt.Printf("platoon.node: id=%s max_concurrent=%d weight=%.2f capabilities=%v labels=%v\n",
				cfg.Platoon.Node.ID, cfg.Platoon.Node.MaxConcurrent, cfg.Platoon.Node.Weight,
				cfg.Platoon.Node.Capabilities, cfg.Platoon.Node.Labels)
		} else {
			for i, up := range hybridUpstreams {
				fmt.Printf("platoon.upstream[%d]: id=%s endpoint=%s default_to=%s token=%t max_concurrent=%d weight=%.2f capabilities=%v labels=%v\n",
					i, up.Node.ID, up.Endpoint, up.DefaultTo, up.TokenFile != "",
					up.Node.MaxConcurrent, up.Node.Weight, up.Node.Capabilities, up.Node.Labels)
			}
		}
	}

	failures := 0
	switch cfg.Dispatcher.Mode {
	case "platoon":
		if cfg.Platoon.TokenFile != "" {
			if _, err := os.Stat(cfg.Platoon.TokenFile); err != nil {
				fmt.Printf("platoon: token_file: %v\n", err)
				failures++
			}
		}
	case "hybrid":
		if len(cfg.Platoon.Upstreams) == 0 {
			if cfg.Platoon.TokenFile != "" {
				if _, err := os.Stat(cfg.Platoon.TokenFile); err != nil {
					fmt.Printf("platoon: token_file: %v\n", err)
					failures++
				}
			}
		} else {
			for _, up := range hybridUpstreams {
				if up.TokenFile == "" {
					continue
				}
				if _, err := os.Stat(up.TokenFile); err != nil {
					fmt.Printf("platoon upstream %s: token_file: %v\n", up.Node.ID, err)
					failures++
				}
			}
		}
	}
	for _, n := range cfg.Nodes {
		if n.TokenFile != "" {
			if _, err := os.Stat(n.TokenFile); err != nil {
				fmt.Printf("node %s: token_file: %v\n", n.ID, err)
				failures++
				continue
			}
		}
		client, err := agentruntime.New(agentruntime.Options{
			BaseURL:    n.Endpoint,
			Token:      readToken(n.TokenFile),
			HTTPClient: &http.Client{Timeout: 3 * time.Second},
		})
		if err != nil {
			fmt.Printf("node %s: %v\n", n.ID, err)
			failures++
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if herr := client.Health(ctx); herr != nil {
			cancel()
			fmt.Printf("node %s: health: %v\n", n.ID, herr)
			failures++
			continue
		}
		ver, verr := client.Version(ctx)
		cancel()
		if verr != nil {
			fmt.Printf("node %s: version: %v\n", n.ID, verr)
			failures++
			continue
		}
		fmt.Printf("node %s: ok (version %s, %s/%s, %d concurrent)\n",
			n.ID, ver.Version, ver.GOOS, ver.GOARCH, n.MaxConcurrent)
	}
	if failures > 0 {
		return fmt.Errorf("doctor: %d node(s) failed", failures)
	}
	fmt.Println("doctor: ok")
	return nil
}

// verifyAuditChainAtStartup walks the control-plane audit hash chain once
// before the coordinator takes ownership. A broken chain is fatal (errors name
// the database path and first broken sequence without printing event details);
// a store read failure is equally fatal. On success the audit-chain gauge is
// published for Prometheus and the event count/head hash are logged.
func verifyAuditChainAtStartup(ctx context.Context, rec audit.Recorder, metrics obs.Metrics, log *slog.Logger, dbPath string) error {
	res, err := rec.Verify(ctx)
	if err != nil {
		return fmt.Errorf("coord: verify audit chain in %s: %w", dbPath, err)
	}
	if !res.OK {
		return fmt.Errorf("coord: audit chain broken in %s at seq %d: %s", dbPath, res.BrokenSeq, res.Reason)
	}
	if metrics != nil {
		metrics.Gauge("fleet_audit_chain_ok", 1, nil)
	}
	if log != nil {
		log.Info("audit chain verified", "events", res.Events, "head_hash", res.HeadHash)
	}
	return nil
}

// runAudit verifies the control-plane audit hash chain offline and exits
// non-zero on the first break. It is the offline counterpart of coord's
// fail-closed startup check and GET /v1/audit/verify.
func runAudit(args []string) error {
	fs, cfgPath := newFlagSet("audit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := loadConfig(*cfgPath)
	if err != nil {
		return err
	}
	dbPath := filepath.Join(cfg.DataDir, "agent.db")
	if _, err := os.Stat(dbPath); err != nil {
		return fmt.Errorf("audit: database %s: %w", dbPath, err)
	}
	ctx := context.Background()
	db, err := store.Open(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("audit: open database %s: %w", dbPath, err)
	}
	defer db.Close()
	rec := audit.New(db, clock.System{})
	res, err := rec.Verify(ctx)
	if err != nil {
		return fmt.Errorf("audit: verify chain in %s: %w", dbPath, err)
	}
	if !res.OK {
		return fmt.Errorf("audit: chain broken in %s at seq %d: %s", dbPath, res.BrokenSeq, res.Reason)
	}
	fmt.Printf("audit: ok (events=%d head_hash=%s)\n", res.Events, res.HeadHash)
	return nil
}

func runBackup(args []string) error {
	fs, cfgPath := newFlagSet("backup")
	out := fs.String("out", "", "destination path for the SQLite backup file (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := loadConfig(*cfgPath)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*out) == "" {
		return errors.New("backup: --out is required")
	}
	dbPath := filepath.Join(cfg.DataDir, "agent.db")
	if _, err := os.Stat(dbPath); err != nil {
		return fmt.Errorf("backup: source database %s: %w", dbPath, err)
	}
	ctx := context.Background()
	db, err := store.Open(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("backup: open source database %s: %w", dbPath, err)
	}
	defer db.Close()
	if cfg.Storage.IntegrityCheck != "off" {
		if err := db.CheckIntegrity(ctx, cfg.Storage.IntegrityCheck != "full"); err != nil {
			return fmt.Errorf("backup: source database %s: %w", dbPath, err)
		}
	}
	if err := db.Backup(ctx, *out); err != nil {
		return err
	}
	fmt.Printf("backup: ok (%s)\n", *out)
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

// nodeSpecs converts the static config list into the discovery shape. TokenRef
// is the node id, never the token value or a filesystem path (§3.1).
func nodeSpecs(cfg config.Config) []discovery.Spec {
	capacity := len(cfg.Nodes)
	var upstreams []config.PlatoonUpstreamConfig
	if cfg.Dispatcher.Mode == "hybrid" {
		upstreams = cfg.EffectivePlatoonUpstreams()
		capacity += len(upstreams)
	}
	out := make([]discovery.Spec, 0, capacity)
	for _, n := range cfg.Nodes {
		out = append(out, discovery.Spec{
			ID:            n.ID,
			Endpoint:      n.Endpoint,
			TokenRef:      n.ID,
			Capabilities:  n.Capabilities,
			Labels:        n.Labels,
			MaxConcurrent: n.MaxConcurrent,
			Weight:        n.Weight,
		})
	}
	for _, up := range upstreams {
		pn := up.Node
		out = append(out, discovery.Spec{
			ID:            pn.ID,
			Endpoint:      domain.PlatoonVirtualEndpoint,
			TokenRef:      pn.ID,
			Capabilities:  cloneStringMap(pn.Capabilities),
			Labels:        cloneStringMap(pn.Labels),
			MaxConcurrent: pn.MaxConcurrent,
			Weight:        pn.Weight,
		})
	}
	return out
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// buildRuntimeFactory reads each node's bearer token once at startup and keeps
// it in memory. Tokens are never written to the database or logs.
func buildRuntimeFactory(cfg config.Config, log *slog.Logger) runtime.RuntimeFactory {
	opts := make(map[domain.NodeID]agentruntime.Options, len(cfg.Nodes))
	for _, n := range cfg.Nodes {
		token := readToken(n.TokenFile)
		if n.TokenFile != "" && token == "" {
			log.Warn("node token file unreadable or empty", "node", n.ID, "file", n.TokenFile)
		}
		opts[domain.NodeID(n.ID)] = agentruntime.Options{
			BaseURL:    n.Endpoint,
			Token:      token,
			HTTPClient: &http.Client{Timeout: 2 * time.Second},
		}
	}
	return agentruntime.NewFactory(opts)
}

// buildDispatcher selects the execution backend from config. agent-runtime mode
// wires the configured SSE/poll timings into HTTPDispatcher; platoon mode
// builds the outgoing platoon client/adapter and its persisting scheduler
// dispatcher using the same poll backoff settings exposed to operators.
func buildDispatcher(cfg config.Config, db store.Store, resSvc *results.Service, rtFactory runtime.RuntimeFactory, log *slog.Logger) (scheduler.Dispatcher, error) {
	if cfg.Dispatcher.Mode == "platoon" {
		return buildPlatoonDispatcher(cfg, db, resSvc, log)
	}
	httpDisp := buildHTTPDispatcher(cfg, db, resSvc, rtFactory, log)
	if cfg.Dispatcher.Mode == "hybrid" {
		overrides := make(map[domain.NodeID]scheduler.Dispatcher)
		for _, up := range cfg.EffectivePlatoonUpstreams() {
			id := domain.NodeID(up.Node.ID)
			if id == "" {
				return nil, fmt.Errorf("platoon upstream node id must not be empty")
			}
			if _, exists := overrides[id]; exists {
				return nil, fmt.Errorf("platoon upstream node %q is duplicated", id)
			}
			platoonDisp, err := buildPlatoonDispatcherFor(up, db, resSvc, log)
			if err != nil {
				return nil, fmt.Errorf("platoon upstream %s: %w", id, err)
			}
			overrides[id] = platoonDisp
		}
		return scheduler.NewNodeDispatcher(httpDisp, overrides), nil
	}
	return httpDisp, nil
}

func buildHTTPDispatcher(cfg config.Config, db store.Store, resSvc *results.Service, rtFactory runtime.RuntimeFactory, log *slog.Logger) *scheduler.HTTPDispatcher {
	return scheduler.NewHTTPDispatcher(scheduler.DispatcherDeps{
		Store:                db,
		Results:              resSvc,
		Runtime:              rtFactory,
		Clock:                clock.System{},
		IDs:                  id.New(),
		PollInterval:         cfg.Dispatcher.PollInterval.Std(),
		SSESilenceTimeout:    cfg.Dispatcher.SSESilenceTimeout.Std(),
		FallbackPollInterval: cfg.Dispatcher.FallbackPollInterval.Std(),
		ProgressThrottle:     cfg.Dispatcher.ProgressThrottle.Std(),
		Logger:               log,
	})
}

func buildPlatoonDispatcher(cfg config.Config, db store.Store, resSvc *results.Service, log *slog.Logger) (*platoon.Dispatcher, error) {
	return buildPlatoonDispatcherFor(config.PlatoonUpstreamConfig{
		Node:        cfg.Platoon.Node,
		Endpoint:    cfg.Platoon.Endpoint,
		TokenFile:   cfg.Platoon.TokenFile,
		DefaultTo:   cfg.Platoon.DefaultTo,
		HTTPTimeout: cfg.Platoon.HTTPTimeout,
		Poll:        cfg.Platoon.Poll,
	}, db, resSvc, log)
}

func buildPlatoonDispatcherFor(up config.PlatoonUpstreamConfig, db store.Store, resSvc *results.Service, log *slog.Logger) (*platoon.Dispatcher, error) {
	token := readToken(up.TokenFile)
	if up.TokenFile != "" && token == "" {
		log.Warn("platoon token file unreadable or empty", "node", up.Node.ID, "file", up.TokenFile)
	}
	client, err := platoon.New(platoon.Options{
		BaseURL:    up.Endpoint,
		Token:      token,
		HTTPClient: &http.Client{Timeout: up.HTTPTimeout.Std()},
	})
	if err != nil {
		return nil, fmt.Errorf("platoon client: %w", err)
	}
	adapter := platoon.NewAdapter(client, platoon.AdapterOptions{
		DefaultTo: up.DefaultTo,
		Clock:     clock.System{},
		Poll: platoon.PollOptions{
			InitialDelay: up.Poll.InitialDelay.Std(),
			MaxDelay:     up.Poll.MaxDelay.Std(),
			Multiplier:   up.Poll.Multiplier,
			Jitter:       up.Poll.Jitter,
		},
	})
	return platoon.NewDispatcher(adapter, platoon.DispatcherOptions{
		Store: db, Results: resSvc, Clock: clock.System{}, Logger: log,
	}), nil
}

func readToken(path string) string {
	if path == "" {
		return ""
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
