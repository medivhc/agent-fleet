// Package config loads and validates the coordinator JSON configuration. It
// follows §3.1: JSON only (stdlib), env overrides, ~ expansion, and no secret
// values in the file itself.
package config

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Duration is a JSON "30s"-style duration.
type Duration time.Duration

// UnmarshalJSON accepts only Go duration strings; bare numbers are rejected so
// the unit is always explicit.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("config: duration must be a string like \"30s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("config: invalid duration %q: %w", s, err)
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON emits the canonical duration string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// Std returns the standard library duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

// Config is the coordinator configuration. Zero values are filled from
// Default() before decoding, so a partial file keeps documented defaults.
type Config struct {
	CoordinatorID string `json:"coordinator_id"`

	Listen       string `json:"listen"`
	DataDir      string `json:"data_dir"`
	APITokenFile string `json:"api_token_file"`

	MaxRunningTasks int `json:"max_running_tasks"`
	MaxQueue        int `json:"max_queue"`

	LeaseTTL          Duration `json:"lease_ttl"`
	HeartbeatInterval Duration `json:"heartbeat_interval"`
	NodeTTL           Duration `json:"node_ttl"`
	ReconcileInterval Duration `json:"reconcile_interval"`
	ShutdownGrace     Duration `json:"shutdown_grace"`

	DispatchWorkers    int `json:"dispatch_workers"`
	DefaultMaxAttempts int `json:"default_max_attempts"`

	Retry   RetryConfig   `json:"retry"`
	Routing RoutingConfig `json:"routing"`
	Nodes   []NodeConfig  `json:"nodes"`
	Nexus   NexusConfig   `json:"nexus"`
}

// RetryConfig controls full-jitter exponential backoff (§9.4).
type RetryConfig struct {
	BaseBackoff Duration `json:"base_backoff"`
	MaxBackoff  Duration `json:"max_backoff"`
	Jitter      float64  `json:"jitter"`
}

// RoutingConfig controls the weighted node score (§7.3).
type RoutingConfig struct {
	WeightCapacity   float64 `json:"weight_capacity"`
	WeightHealth     float64 `json:"weight_health"`
	WeightLatency    float64 `json:"weight_latency"`
	WeightAffinity   float64 `json:"weight_affinity"`
	WeightPreference float64 `json:"weight_preference"`
	LatencyCapMS     float64 `json:"latency_cap_ms"`
}

// NodeConfig is the static node registration entry (§3.1).
type NodeConfig struct {
	ID            string            `json:"id"`
	Endpoint      string            `json:"endpoint"`
	TokenFile     string            `json:"token_file"`
	MaxConcurrent int               `json:"max_concurrent"`
	Weight        float64           `json:"weight"`
	Capabilities  map[string]string `json:"capabilities"`
	Labels        map[string]string `json:"labels"`
}

// NexusConfig controls optional .internal discovery. MVP only supports static.
type NexusConfig struct {
	Home      string `json:"home"`
	Discovery string `json:"discovery"`
	Suffix    string `json:"suffix"`
}

// Default returns the documented default configuration.
func Default() Config {
	return Config{
		CoordinatorID:      "fleet-local",
		Listen:             "127.0.0.1:7420",
		DataDir:            "~/.agent-fleet",
		MaxRunningTasks:    32,
		MaxQueue:           1024,
		LeaseTTL:           Duration(30 * time.Second),
		HeartbeatInterval:  Duration(10 * time.Second),
		NodeTTL:            Duration(35 * time.Second),
		ReconcileInterval:  Duration(5 * time.Second),
		ShutdownGrace:      Duration(15 * time.Second),
		DispatchWorkers:    8,
		DefaultMaxAttempts: 3,
		Retry: RetryConfig{
			BaseBackoff: Duration(time.Second),
			MaxBackoff:  Duration(60 * time.Second),
			Jitter:      1.0,
		},
		Routing: RoutingConfig{
			WeightCapacity:   0.45,
			WeightHealth:     0.20,
			WeightLatency:    0.15,
			WeightAffinity:   0.10,
			WeightPreference: 0.10,
			LatencyCapMS:     2000,
		},
		Nexus: NexusConfig{
			Home:      "~/.nexus",
			Discovery: "static",
			Suffix:    ".internal",
		},
	}
}

// Load reads path over the defaults, applies supported env overrides, expands
// ~ and validates the result.
func Load(path string) (Config, error) {
	cfg := Default()
	if path == "" {
		return cfg, fmt.Errorf("config: path is required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("config: read %s: %w", path, err)
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return Config{}, fmt.Errorf("config: parse %s: %w", path, err)
	}

	if v := os.Getenv("AGENT_FLEET_LISTEN"); v != "" {
		cfg.Listen = v
	}
	if v := os.Getenv("AGENT_FLEET_DATA_DIR"); v != "" {
		cfg.DataDir = v
	}
	if v := os.Getenv("AGENT_FLEET_API_TOKEN_FILE"); v != "" {
		cfg.APITokenFile = v
	}
	if v := os.Getenv("AGENT_FLEET_NODES_FILE"); v != "" {
		nodes, err := loadNodesFile(v)
		if err != nil {
			return Config{}, err
		}
		cfg.Nodes = nodes
	}

	if err := cfg.normalize(); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func loadNodesFile(path string) ([]NodeConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read nodes file %s: %w", path, err)
	}
	var nodes []NodeConfig
	if err := json.Unmarshal(raw, &nodes); err != nil {
		return nil, fmt.Errorf("config: parse nodes file %s: %w", path, err)
	}
	return nodes, nil
}

func (c *Config) normalize() error {
	var err error
	if c.DataDir, err = expandHome(c.DataDir); err != nil {
		return err
	}
	if c.APITokenFile, err = expandHome(c.APITokenFile); err != nil {
		return err
	}
	if c.Nexus.Home, err = expandHome(c.Nexus.Home); err != nil {
		return err
	}
	for i := range c.Nodes {
		if c.Nodes[i].TokenFile, err = expandHome(c.Nodes[i].TokenFile); err != nil {
			return err
		}
		if c.Nodes[i].Weight == 0 {
			c.Nodes[i].Weight = 1
		}
		if c.Nodes[i].MaxConcurrent == 0 {
			c.Nodes[i].MaxConcurrent = 1
		}
	}
	return nil
}

func expandHome(p string) (string, error) {
	if p == "" || p[0] != '~' {
		return p, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("config: expand %q: %w", p, err)
	}
	if p == "~" {
		return home, nil
	}
	if strings.HasPrefix(p, "~/") {
		return filepath.Join(home, p[2:]), nil
	}
	return "", fmt.Errorf("config: unsupported home expansion %q", p)
}

// Validate checks structural invariants. It does not touch the filesystem
// beyond path syntax; doctor owns reachability and permission checks.
func (c Config) Validate() error {
	var problems []string
	add := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
	}

	if strings.TrimSpace(c.CoordinatorID) == "" {
		add("coordinator_id must not be empty")
	}
	if c.Listen == "" {
		add("listen must not be empty")
	} else if _, _, err := net.SplitHostPort(c.Listen); err != nil {
		add("listen %q must be host:port: %v", c.Listen, err)
	}
	if c.DataDir == "" {
		add("data_dir must not be empty")
	}
	if !IsLoopbackListen(c.Listen) && c.APITokenFile == "" {
		add("non-loopback listen %q requires api_token_file", c.Listen)
	}
	if c.MaxRunningTasks <= 0 {
		add("max_running_tasks must be > 0")
	}
	if c.MaxQueue < 0 {
		add("max_queue must be >= 0")
	}
	if c.LeaseTTL.Std() <= 0 {
		add("lease_ttl must be > 0")
	}
	if c.HeartbeatInterval.Std() <= 0 {
		add("heartbeat_interval must be > 0")
	}
	if c.NodeTTL.Std() < c.HeartbeatInterval.Std() {
		add("node_ttl must be >= heartbeat_interval")
	}
	if c.ReconcileInterval.Std() <= 0 {
		add("reconcile_interval must be > 0")
	}
	if c.DispatchWorkers <= 0 {
		add("dispatch_workers must be > 0")
	}
	if c.DefaultMaxAttempts < 1 {
		add("default_max_attempts must be >= 1")
	}
	if c.Retry.BaseBackoff.Std() <= 0 {
		add("retry.base_backoff must be > 0")
	}
	if c.Retry.MaxBackoff.Std() < c.Retry.BaseBackoff.Std() {
		add("retry.max_backoff must be >= retry.base_backoff")
	}
	if c.Retry.Jitter < 0 || c.Retry.Jitter > 1 {
		add("retry.jitter must be within [0,1]")
	}
	if c.Routing.LatencyCapMS <= 0 {
		add("routing.latency_cap_ms must be > 0")
	}
	sum := c.Routing.WeightCapacity + c.Routing.WeightHealth + c.Routing.WeightLatency +
		c.Routing.WeightAffinity + c.Routing.WeightPreference
	if sum <= 0 {
		add("routing weights must sum to > 0")
	}
	if c.Nexus.Discovery == "" {
		add("nexus.discovery must not be empty")
	} else if c.Nexus.Discovery != "static" && c.Nexus.Discovery != "nexus" {
		add("nexus.discovery must be static or nexus")
	}

	seen := make(map[string]bool, len(c.Nodes))
	for i, n := range c.Nodes {
		where := fmt.Sprintf("nodes[%d]", i)
		if strings.TrimSpace(n.ID) == "" {
			add("%s.id must not be empty", where)
		} else if seen[n.ID] {
			add("%s.id %q is duplicated", where, n.ID)
		}
		seen[n.ID] = true
		if n.MaxConcurrent <= 0 {
			add("%s.max_concurrent must be > 0", where)
		}
		if n.Weight <= 0 {
			add("%s.weight must be > 0", where)
		}
		u, err := url.Parse(n.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			add("%s.endpoint %q must be an http(s) URL with a host", where, n.Endpoint)
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("config: invalid: %s", strings.Join(problems, "; "))
	}
	return nil
}

// NodeByID returns the static node entry with id.
func (c Config) NodeByID(id string) (NodeConfig, bool) {
	for _, n := range c.Nodes {
		if n.ID == id {
			return n, true
		}
	}
	return NodeConfig{}, false
}

// IsLoopbackListen reports whether listen binds only to a loopback host.
// An empty host (":7420") means all interfaces and is not loopback.
func IsLoopbackListen(listen string) bool {
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return false
	}
	switch strings.ToLower(host) {
	case "localhost":
		return true
	case "":
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
