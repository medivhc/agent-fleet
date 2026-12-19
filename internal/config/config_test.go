package config

import (
	"os"
	"path/filepath"
	"testing"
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
