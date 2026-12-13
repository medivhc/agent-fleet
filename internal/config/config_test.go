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
