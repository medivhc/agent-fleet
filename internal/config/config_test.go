package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDefaultIsValid(t *testing.T) {
	cfg := Default()
	if err := cfg.normalize(); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config must validate: %v", err)
	}
}

func TestLoadAppliesDefaultsAndDurations(t *testing.T) {
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7421",
		"data_dir": "`+t.TempDir()+`",
		"lease_ttl": "45s",
		"retry": {"base_backoff": "2s"}
	}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.CoordinatorID != "fleet-test" {
		t.Fatalf("coordinator_id = %q", cfg.CoordinatorID)
	}
	if got := cfg.LeaseTTL.Std().String(); got != "45s" {
		t.Fatalf("lease_ttl = %s", got)
	}
	if got := cfg.Retry.BaseBackoff.Std().String(); got != "2s" {
		t.Fatalf("base_backoff = %s", got)
	}
	if got := cfg.Retry.MaxBackoff.Std().String(); got != "1m0s" {
		t.Fatalf("max_backoff should keep default, got %s", got)
	}
	if cfg.DispatchWorkers != 8 {
		t.Fatalf("dispatch_workers should keep default, got %d", cfg.DispatchWorkers)
	}
}

func TestNonLoopbackRequiresTokenFile(t *testing.T) {
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "0.0.0.0:7420",
		"data_dir": "`+t.TempDir()+`"
	}`)
	if _, err := Load(path); err == nil {
		t.Fatal("expected validation error for non-loopback listen without api_token_file")
	}
}

func TestInvalidDurationRejected(t *testing.T) {
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7420",
		"data_dir": "`+t.TempDir()+`",
		"lease_ttl": 30
	}`)
	if _, err := Load(path); err == nil {
		t.Fatal("expected numeric duration to be rejected")
	}
}

func TestNodeValidation(t *testing.T) {
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7420",
		"data_dir": "`+t.TempDir()+`",
		"nodes": [
			{"id": "node-a", "endpoint": "http://node-a.internal:7419", "max_concurrent": 2},
			{"id": "node-a", "endpoint": "ftp://node-a.internal", "max_concurrent": 0}
		]
	}`)
	if _, err := Load(path); err == nil {
		t.Fatal("expected duplicate id / bad endpoint / zero concurrency to be rejected")
	}
}

func TestRuntimeWiringConfigLoadsOverrides(t *testing.T) {
	dir := t.TempDir()
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7421",
		"data_dir": "`+dir+`",
		"dispatcher": {
			"mode": "platoon",
			"poll_interval": "25ms",
			"sse_silence_timeout": "12s",
			"fallback_poll_interval": "3s",
			"progress_throttle": "250ms"
		},
		"auto_migration": {"backoff": "7s", "max_failures": 4},
		"platoon": {
			"endpoint": "http://platoon.internal:7430",
			"token_file": "~/platoon.token",
			"default_to": "agent-qa",
			"http_timeout": "4s",
			"poll": {"initial_delay": "10ms", "max_delay": "100ms", "multiplier": 3, "jitter": 0.5},
			"node": {
				"id": "platoon-v",
				"capabilities": {"executor": "platoon", "tier": "acceptance"},
				"labels": {"zone": "lan"},
				"max_concurrent": 6,
				"weight": 2.5
			}
		}
	}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Dispatcher.Mode != "platoon" || cfg.Dispatcher.PollInterval.Std().String() != "25ms" ||
		cfg.Dispatcher.SSESilenceTimeout.Std().String() != "12s" ||
		cfg.Dispatcher.FallbackPollInterval.Std().String() != "3s" ||
		cfg.Dispatcher.ProgressThrottle.Std().String() != "250ms" {
		t.Fatalf("dispatcher config = %+v", cfg.Dispatcher)
	}
	if cfg.AutoMigration.Backoff.Std().String() != "7s" || cfg.AutoMigration.MaxFailures != 4 {
		t.Fatalf("auto_migration config = %+v", cfg.AutoMigration)
	}
	if cfg.Platoon.Endpoint != "http://platoon.internal:7430" ||
		cfg.Platoon.DefaultTo != "agent-qa" ||
		cfg.Platoon.HTTPTimeout.Std().String() != "4s" ||
		cfg.Platoon.Poll.InitialDelay.Std().String() != "10ms" ||
		cfg.Platoon.Poll.MaxDelay.Std().String() != "100ms" ||
		cfg.Platoon.Poll.Multiplier != 3 || cfg.Platoon.Poll.Jitter != 0.5 {
		t.Fatalf("platoon config = %+v", cfg.Platoon)
	}
	if filepath.Base(cfg.Platoon.TokenFile) != "platoon.token" || !filepath.IsAbs(cfg.Platoon.TokenFile) {
		t.Fatalf("platoon token_file not expanded: %q", cfg.Platoon.TokenFile)
	}
	if cfg.Platoon.Node.ID != "platoon-v" || cfg.Platoon.Node.MaxConcurrent != 6 ||
		cfg.Platoon.Node.Weight != 2.5 || cfg.Platoon.Node.Capabilities["tier"] != "acceptance" ||
		cfg.Platoon.Node.Labels["zone"] != "lan" {
		t.Fatalf("platoon.node config = %+v", cfg.Platoon.Node)
	}
}

func TestHybridModeAndPlatoonNodeDefaults(t *testing.T) {
	def := Default()
	if def.Platoon.Node.ID != "platoon" || def.Platoon.Node.MaxConcurrent != 4 ||
		def.Platoon.Node.Weight != 1 || def.Platoon.Node.Capabilities["executor"] != "platoon" {
		t.Fatalf("default platoon.node = %+v", def.Platoon.Node)
	}
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7421",
		"data_dir": "`+t.TempDir()+`",
		"dispatcher": {"mode": "hybrid"},
		"platoon": {"endpoint": "http://platoon.internal:7430"},
		"nodes": [
			{"id": "node-a", "endpoint": "http://node-a.internal:7419", "max_concurrent": 2, "weight": 1,
			 "capabilities": {"executor": "agent-runtime"}}
		]
	}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Dispatcher.Mode != "hybrid" || cfg.Platoon.Node.ID != "platoon" ||
		cfg.Platoon.Node.Capabilities["executor"] != "platoon" {
		t.Fatalf("hybrid config = mode %s node %+v", cfg.Dispatcher.Mode, cfg.Platoon.Node)
	}
	ups := cfg.EffectivePlatoonUpstreams()
	if len(ups) != 1 || ups[0].Node.ID != "platoon" || ups[0].Endpoint != cfg.Platoon.Endpoint {
		t.Fatalf("single-upstream synthesis = %+v", ups)
	}
}

func TestHybridModeMultipleUpstreams(t *testing.T) {
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7421",
		"data_dir": "`+t.TempDir()+`",
		"dispatcher": {"mode": "hybrid"},
		"platoon": {
			"endpoint": "http://platoon-default.internal:7430",
			"token_file": "~/.agent-fleet/tokens/platoon.token",
			"default_to": "agent-default",
			"http_timeout": "8s",
			"poll": {"initial_delay": "100ms", "max_delay": "2s", "multiplier": 2, "jitter": 0.1},
			"upstreams": [
				{
					"endpoint": "http://platoon-a.internal:7430",
					"token_file": "~/a.token",
					"default_to": "agent-a",
					"http_timeout": "3s",
					"poll": {"initial_delay": "20ms", "max_delay": "400ms", "multiplier": 3, "jitter": 0.25},
					"node": {
						"id": "platoon-a",
						"capabilities": {"executor": "platoon", "pool": "alpha"},
						"labels": {"zone": "lan"},
						"max_concurrent": 5,
						"weight": 2
					}
				},
				{
					"node": {
						"id": "platoon-b",
						"capabilities": {"pool": "beta"},
						"max_concurrent": 2,
						"weight": 1.5
					}
				}
			]
		},
		"nodes": [
			{"id": "node-a", "endpoint": "http://node-a.internal:7419", "max_concurrent": 2, "weight": 1,
			 "capabilities": {"executor": "agent-runtime"}}
		]
	}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	ups := cfg.EffectivePlatoonUpstreams()
	if len(ups) != 2 {
		t.Fatalf("effective upstreams = %+v, want 2", ups)
	}
	a, b := ups[0], ups[1]
	if a.Node.ID != "platoon-a" || a.Endpoint != "http://platoon-a.internal:7430" ||
		a.DefaultTo != "agent-a" || a.HTTPTimeout.Std().String() != "3s" ||
		a.Poll.InitialDelay.Std().String() != "20ms" || a.Poll.MaxDelay.Std().String() != "400ms" ||
		a.Poll.Multiplier != 3 || a.Poll.Jitter != 0.25 {
		t.Fatalf("upstream a transport = %+v", a)
	}
	if filepath.Base(a.TokenFile) != "a.token" || !filepath.IsAbs(a.TokenFile) {
		t.Fatalf("upstream a token_file = %q", a.TokenFile)
	}
	if a.Node.MaxConcurrent != 5 || a.Node.Weight != 2 ||
		a.Node.Capabilities["pool"] != "alpha" || a.Node.Labels["zone"] != "lan" {
		t.Fatalf("upstream a node = %+v", a.Node)
	}

	if b.Node.ID != "platoon-b" || b.Endpoint != "http://platoon-default.internal:7430" ||
		b.DefaultTo != "agent-default" || b.HTTPTimeout.Std().String() != "8s" ||
		b.Poll.InitialDelay.Std().String() != "100ms" || b.Poll.MaxDelay.Std().String() != "2s" ||
		b.Poll.Multiplier != 2 || b.Poll.Jitter != 0.1 {
		t.Fatalf("upstream b inherited transport = %+v", b)
	}
	if filepath.Base(b.TokenFile) != "platoon.token" || !filepath.IsAbs(b.TokenFile) {
		t.Fatalf("upstream b token_file = %q", b.TokenFile)
	}
	if b.Node.MaxConcurrent != 2 || b.Node.Weight != 1.5 ||
		b.Node.Capabilities["executor"] != "platoon" || b.Node.Capabilities["pool"] != "beta" ||
		b.Node.Labels["executor"] != "platoon" {
		t.Fatalf("upstream b node = %+v", b.Node)
	}
}

func TestHybridUpstreamsCanSupplyAllEndpoints(t *testing.T) {
	cfg := Default()
	cfg.Dispatcher.Mode = "hybrid"
	cfg.Platoon.Endpoint = ""
	nodeA := defaultPlatoonNode()
	nodeA.ID = "platoon-a"
	nodeA.Capabilities = map[string]string{"executor": "platoon", "pool": "alpha"}
	nodeB := defaultPlatoonNode()
	nodeB.ID = "platoon-b"
	nodeB.Capabilities = map[string]string{"executor": "platoon", "pool": "beta"}
	cfg.Platoon.Upstreams = []PlatoonUpstreamConfig{
		{Node: nodeA, Endpoint: "http://platoon-a.internal:7430"},
		{Node: nodeB, Endpoint: "http://platoon-b.internal:7430"},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("hybrid with per-upstream endpoints: %v", err)
	}
	ups := cfg.EffectivePlatoonUpstreams()
	if len(ups) != 2 || ups[0].Endpoint != "http://platoon-a.internal:7430" ||
		ups[1].Endpoint != "http://platoon-b.internal:7430" ||
		ups[0].HTTPTimeout.Std().String() != "10s" ||
		ups[0].Poll.InitialDelay.Std().String() != "250ms" {
		t.Fatalf("effective upstreams = %+v", ups)
	}
}

func TestRuntimeWiringConfigValidation(t *testing.T) {
	base := `"coordinator_id":"fleet-test","listen":"127.0.0.1:7420","data_dir":"` + t.TempDir() + `"`
	cases := map[string]string{
		"bad dispatcher mode":         `{` + base + `,"dispatcher":{"mode":"other"}}`,
		"zero sse silence":            `{` + base + `,"dispatcher":{"sse_silence_timeout":"0s"}}`,
		"negative poll":               `{` + base + `,"dispatcher":{"poll_interval":"-1s"}}`,
		"bad auto migration":          `{` + base + `,"auto_migration":{"backoff":"0s","max_failures":0}}`,
		"platoon mode needs endpoint": `{` + base + `,"dispatcher":{"mode":"platoon"}}`,
		"hybrid mode needs endpoint":  `{` + base + `,"dispatcher":{"mode":"hybrid"}}`,
		"bad platoon endpoint":        `{` + base + `,"platoon":{"endpoint":"ftp://platoon"}}`,
		"bad platoon poll":            `{` + base + `,"platoon":{"poll":{"initial_delay":"10s","max_delay":"1s","multiplier":0.5,"jitter":2}}}`,
		"empty platoon node id":       `{` + base + `,"platoon":{"node":{"id":""}}}`,
		"bad platoon node capacity":   `{` + base + `,"platoon":{"node":{"max_concurrent":0}}}`,
		"bad platoon node weight":     `{` + base + `,"platoon":{"node":{"weight":0}}}`,
		"platoon node id conflict": `{` + base + `,"platoon":{"node":{"id":"node-a"}},` +
			`"nodes":[{"id":"node-a","endpoint":"http://node-a.internal:7419","max_concurrent":2,"weight":1}]}`,
		"upstreams outside hybrid": `{` + base + `,"platoon":{"endpoint":"http://platoon.internal:7430",` +
			`"upstreams":[{"endpoint":"http://p.internal:7430","node":{"id":"platoon-a"}}]}}`,
		"duplicate upstream node ids": `{` + base + `,"dispatcher":{"mode":"hybrid"},` +
			`"platoon":{"endpoint":"http://platoon.internal:7430","upstreams":[` +
			`{"node":{"id":"platoon-a"}},{"node":{"id":"platoon-a"}}]}}`,
		"upstream node id conflicts static": `{` + base + `,"dispatcher":{"mode":"hybrid"},` +
			`"platoon":{"endpoint":"http://platoon.internal:7430","upstreams":[{"node":{"id":"node-a"}}]},` +
			`"nodes":[{"id":"node-a","endpoint":"http://node-a.internal:7419","max_concurrent":2,"weight":1}]}`,
		"empty upstream node id": `{` + base + `,"dispatcher":{"mode":"hybrid"},` +
			`"platoon":{"endpoint":"http://platoon.internal:7430","upstreams":[{"node":{"id":""}}]}}`,
		"upstream missing endpoint": `{` + base + `,"dispatcher":{"mode":"hybrid"},` +
			`"platoon":{"upstreams":[{"node":{"id":"platoon-a"}}]}}`,
		"bad upstream endpoint": `{` + base + `,"dispatcher":{"mode":"hybrid"},` +
			`"platoon":{"endpoint":"http://platoon.internal:7430","upstreams":[` +
			`{"endpoint":"ftp://bad","node":{"id":"platoon-a"}}]}}`,
		"bad upstream timeout": `{` + base + `,"dispatcher":{"mode":"hybrid"},` +
			`"platoon":{"endpoint":"http://platoon.internal:7430","upstreams":[` +
			`{"http_timeout":"0s","node":{"id":"platoon-a"}}]}}`,
		"bad upstream poll": `{` + base + `,"dispatcher":{"mode":"hybrid"},` +
			`"platoon":{"endpoint":"http://platoon.internal:7430","upstreams":[` +
			`{"poll":{"initial_delay":"10s","max_delay":"1s","multiplier":0.5,"jitter":2},"node":{"id":"platoon-a"}}]}}`,
		"bad upstream capacity": `{` + base + `,"dispatcher":{"mode":"hybrid"},` +
			`"platoon":{"endpoint":"http://platoon.internal:7430","upstreams":[` +
			`{"node":{"id":"platoon-a","max_concurrent":0}}]}}`,
		"bad upstream weight": `{` + base + `,"dispatcher":{"mode":"hybrid"},` +
			`"platoon":{"endpoint":"http://platoon.internal:7430","upstreams":[` +
			`{"node":{"id":"platoon-a","weight":0}}]}}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Load(writeConfig(t, body)); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestPlatoonEnvOverrides(t *testing.T) {
	t.Setenv("AGENT_FLEET_PLATOON_ENDPOINT", "http://platoon.env:8000")
	t.Setenv("AGENT_FLEET_PLATOON_TOKEN_FILE", "/tmp/platoon.token")
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7420",
		"data_dir": "`+t.TempDir()+`",
		"dispatcher": {"mode": "platoon"}
	}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Platoon.Endpoint != "http://platoon.env:8000" || cfg.Platoon.TokenFile != "/tmp/platoon.token" {
		t.Fatalf("env override not applied: %+v", cfg.Platoon)
	}
}

func TestIssuerMaxRunningConfig(t *testing.T) {
	if got := Default().IssuerMaxRunning; got != 8 {
		t.Fatalf("default issuer_max_running = %d, want 8", got)
	}
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7421",
		"data_dir": "`+t.TempDir()+`",
		"issuer_max_running": 3
	}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IssuerMaxRunning != 3 {
		t.Fatalf("issuer_max_running = %d, want 3", cfg.IssuerMaxRunning)
	}
	bad := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7421",
		"data_dir": "`+t.TempDir()+`",
		"issuer_max_running": 0
	}`)
	if _, err := Load(bad); err == nil {
		t.Fatal("expected issuer_max_running=0 to be rejected")
	}
}

func TestStorageConfigDefaultsOverridesAndValidation(t *testing.T) {
	def := Default()
	if def.Storage.CleanupInterval.Std() != 10*time.Minute ||
		def.Storage.IdempotencySweepInterval.Std() != 10*time.Minute ||
		def.Storage.TaskEventRetention.Std() != 90*24*time.Hour ||
		def.Storage.TerminalTaskRetention.Std() != 180*24*time.Hour ||
		def.Storage.CleanupBatchSize != 1000 ||
		def.Storage.WALCheckpointInterval.Std() != 5*time.Minute ||
		def.Storage.IntegrityCheck != "quick" {
		t.Fatalf("default storage config = %+v", def.Storage)
	}
	dir := t.TempDir()
	path := writeConfig(t, `{
		"coordinator_id": "fleet-test",
		"listen": "127.0.0.1:7421",
		"data_dir": "`+dir+`",
		"storage": {
			"cleanup_interval": "2m",
			"idempotency_sweep_interval": "3m",
			"task_event_retention": "24h",
			"terminal_task_retention": "48h",
			"cleanup_batch_size": 50,
			"wal_checkpoint_interval": "1m",
			"integrity_check": "FULL",
			"archive_dir": "~/fleet-archive"
		}
	}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Storage.CleanupInterval.Std() != 2*time.Minute ||
		cfg.Storage.IdempotencySweepInterval.Std() != 3*time.Minute ||
		cfg.Storage.TaskEventRetention.Std() != 24*time.Hour ||
		cfg.Storage.TerminalTaskRetention.Std() != 48*time.Hour ||
		cfg.Storage.CleanupBatchSize != 50 ||
		cfg.Storage.WALCheckpointInterval.Std() != time.Minute ||
		cfg.Storage.IntegrityCheck != "full" {
		t.Fatalf("storage config = %+v", cfg.Storage)
	}
	if filepath.Base(cfg.Storage.ArchiveDir) != "fleet-archive" || !filepath.IsAbs(cfg.Storage.ArchiveDir) {
		t.Fatalf("archive_dir not expanded: %q", cfg.Storage.ArchiveDir)
	}
	if got := cfg.EffectiveArchiveDir(); got != cfg.Storage.ArchiveDir {
		t.Fatalf("EffectiveArchiveDir = %q, want %q", got, cfg.Storage.ArchiveDir)
	}
	if got, want := Default().EffectiveArchiveDir(), filepath.Join(Default().DataDir, "archive"); got != want {
		t.Fatalf("default EffectiveArchiveDir = %q, want %q", got, want)
	}

	base := `"coordinator_id":"fleet-test","listen":"127.0.0.1:7421","data_dir":"` + t.TempDir() + `"`
	bad := map[string]string{
		"zero cleanup":        `{` + base + `,"storage":{"cleanup_interval":"0s"}}`,
		"zero idem sweep":     `{` + base + `,"storage":{"idempotency_sweep_interval":"0s"}}`,
		"zero event retain":   `{` + base + `,"storage":{"task_event_retention":"0s"}}`,
		"zero task retain":    `{` + base + `,"storage":{"terminal_task_retention":"-1h"}}`,
		"zero batch":          `{` + base + `,"storage":{"cleanup_batch_size":0}}`,
		"batch over 1000":     `{` + base + `,"storage":{"cleanup_batch_size":1001}}`,
		"zero wal checkpoint": `{` + base + `,"storage":{"wal_checkpoint_interval":"0s"}}`,
		"bad integrity":       `{` + base + `,"storage":{"integrity_check":"maybe"}}`,
	}
	for name, body := range bad {
		t.Run(name, func(t *testing.T) {
			if _, err := Load(writeConfig(t, body)); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestMigrationModeConfig(t *testing.T) {
	cfg := Default()
	if cfg.Migration.Mode != "logical" {
		t.Fatalf("default migration mode = %q", cfg.Migration.Mode)
	}
	path := writeConfig(t, `{"migration": {"mode": " Physical "}}`)
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.Migration.Mode != "physical" {
		t.Fatalf("migration mode = %q", loaded.Migration.Mode)
	}
	bad := writeConfig(t, `{"migration": {"mode": "teleport"}}`)
	if _, err := Load(bad); err == nil {
		t.Fatal("expected invalid migration mode to fail")
	}
}
