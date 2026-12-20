package contract

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/config"
)

func clearCoordinatorEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"AGENT_FLEET_LISTEN",
		"AGENT_FLEET_DATA_DIR",
		"AGENT_FLEET_API_TOKEN_FILE",
		"AGENT_FLEET_NODES_FILE",
		"AGENT_FLEET_PLATOON_ENDPOINT",
		"AGENT_FLEET_PLATOON_TOKEN_FILE",
	} {
		t.Setenv(key, "")
	}
}

// TestConfigDefaultsMatchDesignSnippet pins the documented §3.1 defaults
// (and the related retry/routing/dispatcher/platoon knobs) against the
// runtime default config.
func TestConfigDefaultsMatchDesignSnippet(t *testing.T) {
	def := config.Default()
	if def.Listen != "127.0.0.1:7420" {
		t.Fatalf("listen = %q", def.Listen)
	}
	if def.DataDir != "~/.agent-fleet" {
		t.Fatalf("default data_dir = %q, want ~/.agent-fleet", def.DataDir)
	}
	// Loopback defaults leave api_token_file empty (development mode); an
	// explicitly configured path is documented in config.example.json.
	if def.MaxRunningTasks != 32 || def.MaxQueue != 1024 || def.IssuerMaxRunning != 8 {
		t.Fatalf("capacity defaults = max_running=%d max_queue=%d issuer_max_running=%d",
			def.MaxRunningTasks, def.MaxQueue, def.IssuerMaxRunning)
	}
	if def.LeaseTTL.Std() != 30*time.Second || def.HeartbeatInterval.Std() != 10*time.Second ||
		def.NodeTTL.Std() != 35*time.Second || def.ReconcileInterval.Std() != 5*time.Second {
		t.Fatalf("timing defaults = lease=%s heartbeat=%s node_ttl=%s reconcile=%s",
			def.LeaseTTL.Std(), def.HeartbeatInterval.Std(), def.NodeTTL.Std(), def.ReconcileInterval.Std())
	}
	if def.DispatchWorkers != 8 || def.DefaultMaxAttempts != 3 {
		t.Fatalf("worker/attempt defaults = %d / %d", def.DispatchWorkers, def.DefaultMaxAttempts)
	}
	if def.Retry.BaseBackoff.Std() != time.Second || def.Retry.MaxBackoff.Std() != 60*time.Second || def.Retry.Jitter != 1.0 {
		t.Fatalf("retry defaults = %+v", def.Retry)
	}
	r := def.Routing
	if r.WeightCapacity != 0.45 || r.WeightHealth != 0.20 || r.WeightLatency != 0.15 ||
		r.WeightAffinity != 0.10 || r.WeightPreference != 0.10 || r.LatencyCapMS != 2000 {
		t.Fatalf("routing defaults = %+v", r)
	}
	d := def.Dispatcher
	if d.Mode != "agent-runtime" || d.PollInterval.Std() != 50*time.Millisecond ||
		d.SSESilenceTimeout.Std() != 90*time.Second || d.FallbackPollInterval.Std() != 15*time.Second ||
		d.ProgressThrottle.Std() != time.Second {
		t.Fatalf("dispatcher defaults = %+v", d)
	}
	if def.AutoMigration.Backoff.Std() != 5*time.Second || def.AutoMigration.MaxFailures != 3 {
		t.Fatalf("auto_migration defaults = %+v", def.AutoMigration)
	}
	if def.Migration.Mode != "logical" {
		t.Fatalf("migration.mode default = %q", def.Migration.Mode)
	}
	p := def.Platoon
	if p.Endpoint != "" || p.DefaultTo != "" || p.TokenFile != "" || p.HTTPTimeout.Std() != 10*time.Second {
		t.Fatalf("platoon defaults = %+v", p)
	}
	if p.Poll.InitialDelay.Std() != 250*time.Millisecond || p.Poll.MaxDelay.Std() != 5*time.Second ||
		p.Poll.Multiplier != 2 || p.Poll.Jitter != 0.2 {
		t.Fatalf("platoon.poll defaults = %+v", p.Poll)
	}
	if p.Node.ID != "platoon" || p.Node.MaxConcurrent != 4 || p.Node.Weight != 1 ||
		p.Node.Capabilities["executor"] != "platoon" {
		t.Fatalf("platoon.node defaults = %+v", p.Node)
	}
}

// TestExampleConfigLoadsExpandsPathsAndHasNoInlineSecrets checks the shipped
// config.example.json against §3.1: it must load and validate, keep defaults
// for operational knobs, expand every path, and never carry inline secrets.
func TestExampleConfigLoadsExpandsPathsAndHasNoInlineSecrets(t *testing.T) {
	clearCoordinatorEnv(t)
	t.Setenv("HOME", t.TempDir())

	path := filepath.Join("..", "..", "config.example.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read example config: %v", err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("config.Load(config.example.json): %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("example config Validate: %v", err)
	}

	if cfg.CoordinatorID != "fleet-a" || cfg.Listen != "127.0.0.1:7420" {
		t.Fatalf("example identity/listen = %q / %q", cfg.CoordinatorID, cfg.Listen)
	}
	if !filepath.IsAbs(cfg.DataDir) || filepath.Base(cfg.DataDir) != ".agent-fleet" {
		t.Fatalf("example data_dir not expanded: %q", cfg.DataDir)
	}
	if !filepath.IsAbs(cfg.APITokenFile) || filepath.Base(cfg.APITokenFile) != "api-token" {
		t.Fatalf("example api_token_file not expanded: %q", cfg.APITokenFile)
	}
	if !filepath.IsAbs(cfg.Platoon.TokenFile) || filepath.Base(cfg.Platoon.TokenFile) != "platoon.token" {
		t.Fatalf("example platoon.token_file not expanded: %q", cfg.Platoon.TokenFile)
	}
	if cfg.Platoon.DefaultTo != "agent-qa" {
		t.Fatalf("example platoon.default_to = %q, want agent-qa", cfg.Platoon.DefaultTo)
	}
	if len(cfg.Nodes) == 0 {
		t.Fatal("example config should document at least one node")
	}
	for i, n := range cfg.Nodes {
		if n.ID == "" || (!strings.HasPrefix(n.Endpoint, "http://") && !strings.HasPrefix(n.Endpoint, "https://")) {
			t.Fatalf("example node[%d] endpoint = %q", i, n.Endpoint)
		}
		if n.MaxConcurrent <= 0 || n.Weight <= 0 {
			t.Fatalf("example node[%d] capacity = %d weight=%v", i, n.MaxConcurrent, n.Weight)
		}
		if !filepath.IsAbs(n.TokenFile) || filepath.Base(n.TokenFile) != n.ID+".token" {
			t.Fatalf("example node[%d] token_file not expanded: %q", i, n.TokenFile)
		}
	}

	// The example mirrors the documented default knobs; only identity, paths,
	// the documented node entry and platoon target are example-specific.
	def := config.Default()
	if cfg.MaxRunningTasks != def.MaxRunningTasks || cfg.MaxQueue != def.MaxQueue ||
		cfg.IssuerMaxRunning != def.IssuerMaxRunning || cfg.DispatchWorkers != def.DispatchWorkers ||
		cfg.DefaultMaxAttempts != def.DefaultMaxAttempts {
		t.Fatalf("example capacity knobs drifted from defaults: %+v", cfg)
	}
	if cfg.Retry != def.Retry || cfg.Routing != def.Routing ||
		cfg.Dispatcher != def.Dispatcher || cfg.AutoMigration != def.AutoMigration ||
		cfg.Migration != def.Migration || cfg.Storage != def.Storage {
		t.Fatalf("example operational knobs drifted from defaults:\nretry=%+v/%+v\nrouting=%+v/%+v\ndispatcher=%+v/%+v\nauto=%+v/%+v\nmigration=%+v/%+v\nstorage=%+v/%+v",
			cfg.Retry, def.Retry, cfg.Routing, def.Routing, cfg.Dispatcher, def.Dispatcher,
			cfg.AutoMigration, def.AutoMigration, cfg.Migration, def.Migration, cfg.Storage, def.Storage)
	}
	if cfg.Platoon.HTTPTimeout != def.Platoon.HTTPTimeout ||
		!reflect.DeepEqual(cfg.Platoon.Poll, def.Platoon.Poll) ||
		!reflect.DeepEqual(cfg.Platoon.Node, def.Platoon.Node) {
		t.Fatalf("example platoon execution defaults drifted: %+v vs %+v", cfg.Platoon, def.Platoon)
	}

	// Walk the raw JSON: any token-ish key must be a *_file reference, never
	// an inline credential, and no password/secret/api_key fields may exist.
	var generic any
	if err := json.Unmarshal(raw, &generic); err != nil {
		t.Fatalf("parse raw example config: %v", err)
	}
	var walk func(where string, v any)
	walk = func(where string, v any) {
		switch node := v.(type) {
		case map[string]any:
			for key, value := range node {
				lower := strings.ToLower(key)
				at := where + "." + key
				if strings.Contains(lower, "token") && !strings.HasSuffix(lower, "_file") {
					t.Errorf("inline token-like key %s in example config", at)
				}
				if strings.Contains(lower, "password") || strings.Contains(lower, "secret") ||
					strings.Contains(lower, "api_key") {
					t.Errorf("secret-like key %s in example config", at)
				}
				if strings.HasSuffix(lower, "_token_file") || lower == "token_file" {
					s, ok := value.(string)
					if !ok || s == "" {
						t.Errorf("%s must be a non-empty path string, got %#v", at, value)
					} else if !strings.HasPrefix(s, "~/") && !filepath.IsAbs(s) {
						t.Errorf("%s must be a home-relative or absolute path, got %q", at, s)
					}
				}
				walk(at, value)
			}
		case []any:
			for _, item := range node {
				walk(where+"[]", item)
			}
		}
	}
	walk("config", generic)
}
