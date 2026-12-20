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

	MaxRunningTasks  int `json:"max_running_tasks"`
	MaxQueue         int `json:"max_queue"`
	IssuerMaxRunning int `json:"issuer_max_running"`

	LeaseTTL          Duration `json:"lease_ttl"`
	HeartbeatInterval Duration `json:"heartbeat_interval"`
	NodeTTL           Duration `json:"node_ttl"`
	ReconcileInterval Duration `json:"reconcile_interval"`
	ShutdownGrace     Duration `json:"shutdown_grace"`

	DispatchWorkers    int `json:"dispatch_workers"`
	DefaultMaxAttempts int `json:"default_max_attempts"`

	Retry         RetryConfig         `json:"retry"`
	Routing       RoutingConfig       `json:"routing"`
	Nodes         []NodeConfig        `json:"nodes"`
	Nexus         NexusConfig         `json:"nexus"`
	Dispatcher    DispatcherConfig    `json:"dispatcher"`
	AutoMigration AutoMigrationConfig `json:"auto_migration"`
	Migration     MigrationConfig     `json:"migration"`
	Platoon       PlatoonConfig       `json:"platoon"`
	Storage       StorageConfig       `json:"storage"`
}

// DispatcherConfig selects the execution dispatcher and tunes its runtime
// reconciliation and SSE behavior. Mode is "agent-runtime" (default) or
// "platoon" (submit tasks to a platoon endpoint instead of direct nodes).
type DispatcherConfig struct {
	Mode                 string   `json:"mode"`
	PollInterval         Duration `json:"poll_interval"`
	SSESilenceTimeout    Duration `json:"sse_silence_timeout"`
	FallbackPollInterval Duration `json:"fallback_poll_interval"`
	ProgressThrottle     Duration `json:"progress_throttle"`
}

// AutoMigrationConfig controls automatic logical session handoff retries.
type AutoMigrationConfig struct {
	Backoff     Duration `json:"backoff"`
	MaxFailures int      `json:"max_failures"`
}

// MigrationConfig selects the default session handoff mode. Physical mode
// uses the agent-runtime session export/import contract (§10.3) and falls back
// to logical handoff when a runtime does not implement it.
type MigrationConfig struct {
	Mode string `json:"mode"` // logical|physical
}

// PlatoonConfig configures the outbound platoon executor adapter (§12.8).
// TokenFile points at a bearer token file; token values are read into memory
// only and never written to the database, logs, or API responses.
type PlatoonConfig struct {
	Endpoint    string            `json:"endpoint"`
	TokenFile   string            `json:"token_file"`
	DefaultTo   string            `json:"default_to"`
	HTTPTimeout Duration          `json:"http_timeout"`
	Poll        PlatoonPollConfig `json:"poll"`
	Node        PlatoonNodeConfig `json:"node"`
	// Upstreams configures multiple platoon pools in hybrid mode. Each entry
	// gets its own virtual fleet node and executor client; omitted transport
	// fields inherit the top-level platoon endpoint/token/default_to/timeout/poll.
	Upstreams []PlatoonUpstreamConfig `json:"upstreams"`
}

// PlatoonUpstreamConfig is one platoon upstream with its virtual fleet node.
type PlatoonUpstreamConfig struct {
	Node        PlatoonNodeConfig `json:"node"`
	Endpoint    string            `json:"endpoint"`
	TokenFile   string            `json:"token_file"`
	DefaultTo   string            `json:"default_to"`
	HTTPTimeout Duration          `json:"http_timeout"`
	Poll        PlatoonPollConfig `json:"poll"`

	httpTimeoutSet bool
	pollSet        bool
}

// UnmarshalJSON remembers whether timeout/poll keys were explicitly present so
// omitted values inherit the top-level platoon block while an explicit zero or
// incomplete poll override fails validation instead of silently inheriting.
func (u *PlatoonUpstreamConfig) UnmarshalJSON(b []byte) error {
	type plain PlatoonUpstreamConfig
	var next plain
	if err := json.Unmarshal(b, &next); err != nil {
		return err
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(b, &keys); err != nil {
		return err
	}
	*u = PlatoonUpstreamConfig(next)
	_, u.httpTimeoutSet = keys["http_timeout"]
	_, u.pollSet = keys["poll"]
	return nil
}

// PlatoonNodeConfig describes the virtual fleet node registered in hybrid mode.
// Tasks route to it by matching its capabilities/labels like any other node, but
// its attempts dispatch through the platoon executor rather than agent-runtime.
type PlatoonNodeConfig struct {
	ID            string            `json:"id"`
	Capabilities  map[string]string `json:"capabilities"`
	Labels        map[string]string `json:"labels"`
	MaxConcurrent int               `json:"max_concurrent"`
	Weight        float64           `json:"weight"`
}

func defaultPlatoonNode() PlatoonNodeConfig {
	return PlatoonNodeConfig{
		ID:            "platoon",
		Capabilities:  map[string]string{"executor": "platoon"},
		Labels:        map[string]string{"executor": "platoon"},
		MaxConcurrent: 4,
		Weight:        1,
	}
}

// StorageConfig controls SQLite maintenance, retention and startup integrity
// checks (§11.5, §11.6). ArchiveDir defaults to <data_dir>/archive when empty.
type StorageConfig struct {
	CleanupInterval          Duration `json:"cleanup_interval"`
	IdempotencySweepInterval Duration `json:"idempotency_sweep_interval"`
	TaskEventRetention       Duration `json:"task_event_retention"`
	TerminalTaskRetention    Duration `json:"terminal_task_retention"`
	CleanupBatchSize         int      `json:"cleanup_batch_size"`
	WALCheckpointInterval    Duration `json:"wal_checkpoint_interval"`
	IntegrityCheck           string   `json:"integrity_check"`
	ArchiveDir               string   `json:"archive_dir"`
}

// EffectiveArchiveDir returns the configured archive directory or the default
// <data_dir>/archive beside the SQLite database.
func (c Config) EffectiveArchiveDir() string {
	if strings.TrimSpace(c.Storage.ArchiveDir) != "" {
		return c.Storage.ArchiveDir
	}
	return filepath.Join(c.DataDir, "archive")
}

// UnmarshalJSON keeps per-node defaults for every upstream entry while still
// allowing an explicit zero/empty value to fail validation.
func (n *PlatoonNodeConfig) UnmarshalJSON(b []byte) error {
	type plain PlatoonNodeConfig
	next := defaultPlatoonNode()
	if err := json.Unmarshal(b, (*plain)(&next)); err != nil {
		return err
	}
	*n = next
	return nil
}

// PlatoonPollConfig controls GET /tasks/{id} backoff while fleet waits for
// platoon's internal acceptance chain to reach a terminal state.
type PlatoonPollConfig struct {
	InitialDelay Duration `json:"initial_delay"`
	MaxDelay     Duration `json:"max_delay"`
	Multiplier   float64  `json:"multiplier"`
	Jitter       float64  `json:"jitter"`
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
		IssuerMaxRunning:   8,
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
		Dispatcher: DispatcherConfig{
			Mode:                 "agent-runtime",
			PollInterval:         Duration(50 * time.Millisecond),
			SSESilenceTimeout:    Duration(90 * time.Second),
			FallbackPollInterval: Duration(15 * time.Second),
			ProgressThrottle:     Duration(time.Second),
		},
		AutoMigration: AutoMigrationConfig{
			Backoff:     Duration(5 * time.Second),
			MaxFailures: 3,
		},
		Migration: MigrationConfig{Mode: "logical"},
		Platoon: PlatoonConfig{
			HTTPTimeout: Duration(10 * time.Second),
			Poll: PlatoonPollConfig{
				InitialDelay: Duration(250 * time.Millisecond),
				MaxDelay:     Duration(5 * time.Second),
				Multiplier:   2,
				Jitter:       0.2,
			},
			Node: defaultPlatoonNode(),
		},
		Storage: StorageConfig{
			CleanupInterval:          Duration(10 * time.Minute),
			IdempotencySweepInterval: Duration(10 * time.Minute),
			TaskEventRetention:       Duration(90 * 24 * time.Hour),
			TerminalTaskRetention:    Duration(180 * 24 * time.Hour),
			CleanupBatchSize:         1000,
			WALCheckpointInterval:    Duration(5 * time.Minute),
			IntegrityCheck:           "quick",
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
	if v := os.Getenv("AGENT_FLEET_PLATOON_ENDPOINT"); v != "" {
		cfg.Platoon.Endpoint = v
	}
	if v := os.Getenv("AGENT_FLEET_PLATOON_TOKEN_FILE"); v != "" {
		cfg.Platoon.TokenFile = v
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
	if c.Platoon.TokenFile, err = expandHome(c.Platoon.TokenFile); err != nil {
		return err
	}
	if strings.TrimSpace(c.Dispatcher.Mode) == "" {
		c.Dispatcher.Mode = "agent-runtime"
	}
	c.Dispatcher.Mode = strings.TrimSpace(c.Dispatcher.Mode)
	if c.Storage.ArchiveDir != "" {
		if c.Storage.ArchiveDir, err = expandHome(c.Storage.ArchiveDir); err != nil {
			return err
		}
	}
	c.Storage.IntegrityCheck = strings.ToLower(strings.TrimSpace(c.Storage.IntegrityCheck))
	if c.Storage.IntegrityCheck == "" {
		c.Storage.IntegrityCheck = "quick"
	}
	c.Migration.Mode = strings.ToLower(strings.TrimSpace(c.Migration.Mode))
	if c.Migration.Mode == "" {
		c.Migration.Mode = "logical"
	}
	c.Platoon.Endpoint = strings.TrimSpace(c.Platoon.Endpoint)
	c.Platoon.DefaultTo = strings.TrimSpace(c.Platoon.DefaultTo)
	c.Platoon.Node.ID = strings.TrimSpace(c.Platoon.Node.ID)
	for i := range c.Platoon.Upstreams {
		up := c.effectivePlatoonUpstream(c.Platoon.Upstreams[i])
		if up.TokenFile, err = expandHome(up.TokenFile); err != nil {
			return err
		}
		c.Platoon.Upstreams[i] = up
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

func isZeroPoll(p PlatoonPollConfig) bool {
	return p.InitialDelay == 0 && p.MaxDelay == 0 && p.Multiplier == 0 && p.Jitter == 0
}

// effectivePlatoonUpstream fills omitted transport fields from the top-level
// platoon block. The method is used by both normalize and read-only callers so
// inherited values are validated and wired identically.
func (c Config) effectivePlatoonUpstream(raw PlatoonUpstreamConfig) PlatoonUpstreamConfig {
	up := raw
	up.Endpoint = strings.TrimSpace(up.Endpoint)
	if up.Endpoint == "" {
		up.Endpoint = strings.TrimSpace(c.Platoon.Endpoint)
	}
	up.DefaultTo = strings.TrimSpace(up.DefaultTo)
	if up.DefaultTo == "" {
		up.DefaultTo = strings.TrimSpace(c.Platoon.DefaultTo)
	}
	if up.TokenFile == "" {
		up.TokenFile = c.Platoon.TokenFile
	}
	if up.HTTPTimeout == 0 && !up.httpTimeoutSet {
		up.HTTPTimeout = c.Platoon.HTTPTimeout
	}
	if isZeroPoll(up.Poll) && !up.pollSet {
		up.Poll = c.Platoon.Poll
	}
	up.Node.ID = strings.TrimSpace(up.Node.ID)
	return up
}

// EffectivePlatoonUpstreams returns the configured upstreams, or the legacy
// single upstream synthesized from the top-level platoon fields. Missing
// transport fields on an upstream inherit the top-level values.
func (c Config) EffectivePlatoonUpstreams() []PlatoonUpstreamConfig {
	if len(c.Platoon.Upstreams) == 0 {
		return []PlatoonUpstreamConfig{{
			Node:        c.Platoon.Node,
			Endpoint:    c.Platoon.Endpoint,
			TokenFile:   c.Platoon.TokenFile,
			DefaultTo:   c.Platoon.DefaultTo,
			HTTPTimeout: c.Platoon.HTTPTimeout,
			Poll:        c.Platoon.Poll,
		}}
	}
	out := make([]PlatoonUpstreamConfig, len(c.Platoon.Upstreams))
	for i, raw := range c.Platoon.Upstreams {
		out[i] = c.effectivePlatoonUpstream(raw)
	}
	return out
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
	if c.IssuerMaxRunning <= 0 {
		add("issuer_max_running must be > 0")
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
	if c.Dispatcher.Mode != "agent-runtime" && c.Dispatcher.Mode != "platoon" && c.Dispatcher.Mode != "hybrid" {
		add("dispatcher.mode must be agent-runtime, platoon or hybrid")
	}
	if c.Dispatcher.PollInterval.Std() <= 0 {
		add("dispatcher.poll_interval must be > 0")
	}
	if c.Dispatcher.SSESilenceTimeout.Std() <= 0 {
		add("dispatcher.sse_silence_timeout must be > 0")
	}
	if c.Dispatcher.FallbackPollInterval.Std() <= 0 {
		add("dispatcher.fallback_poll_interval must be > 0")
	}
	if c.Dispatcher.ProgressThrottle.Std() <= 0 {
		add("dispatcher.progress_throttle must be > 0")
	}
	if c.AutoMigration.Backoff.Std() <= 0 {
		add("auto_migration.backoff must be > 0")
	}
	if c.AutoMigration.MaxFailures < 1 {
		add("auto_migration.max_failures must be >= 1")
	}
	switch strings.ToLower(strings.TrimSpace(c.Migration.Mode)) {
	case "logical", "physical":
	default:
		add("migration.mode must be logical or physical")
	}
	if c.Platoon.HTTPTimeout.Std() <= 0 {
		add("platoon.http_timeout must be > 0")
	}
	if c.Platoon.Poll.InitialDelay.Std() <= 0 {
		add("platoon.poll.initial_delay must be > 0")
	}
	if c.Platoon.Poll.MaxDelay.Std() < c.Platoon.Poll.InitialDelay.Std() {
		add("platoon.poll.max_delay must be >= platoon.poll.initial_delay")
	}
	if c.Platoon.Poll.Multiplier < 1 {
		add("platoon.poll.multiplier must be >= 1")
	}
	if c.Platoon.Poll.Jitter < 0 || c.Platoon.Poll.Jitter > 1 {
		add("platoon.poll.jitter must be within [0,1]")
	}
	validHTTPURL := func(raw string) bool {
		u, err := url.Parse(raw)
		return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
	}
	endpoint := strings.TrimSpace(c.Platoon.Endpoint)
	if endpoint != "" {
		if !validHTTPURL(endpoint) {
			add("platoon.endpoint %q must be an http(s) URL with a host", c.Platoon.Endpoint)
		}
	} else if c.Dispatcher.Mode == "platoon" || (c.Dispatcher.Mode == "hybrid" && len(c.Platoon.Upstreams) == 0) {
		add("dispatcher.mode=%s requires platoon.endpoint", c.Dispatcher.Mode)
	}
	topNodeID := strings.TrimSpace(c.Platoon.Node.ID)
	if topNodeID == "" {
		add("platoon.node.id must not be empty")
	}
	if c.Platoon.Node.MaxConcurrent <= 0 {
		add("platoon.node.max_concurrent must be > 0")
	}
	if c.Platoon.Node.Weight <= 0 {
		add("platoon.node.weight must be > 0")
	}

	virtualIDs := make(map[string]bool, len(c.Platoon.Upstreams)+1)
	if topNodeID != "" {
		virtualIDs[topNodeID] = true
	}
	if len(c.Platoon.Upstreams) > 0 {
		if c.Dispatcher.Mode != "hybrid" {
			add("platoon.upstreams requires dispatcher.mode=hybrid")
		}
		seenUpstreams := make(map[string]bool, len(c.Platoon.Upstreams))
		for i, raw := range c.Platoon.Upstreams {
			where := fmt.Sprintf("platoon.upstreams[%d]", i)
			up := c.effectivePlatoonUpstream(raw)
			id := up.Node.ID
			if id == "" {
				add("%s.node.id must not be empty", where)
			} else {
				if seenUpstreams[id] {
					add("%s.node.id %q is duplicated", where, id)
				}
				seenUpstreams[id] = true
				virtualIDs[id] = true
			}
			if up.Node.MaxConcurrent <= 0 {
				add("%s.node.max_concurrent must be > 0", where)
			}
			if up.Node.Weight <= 0 {
				add("%s.node.weight must be > 0", where)
			}
			if up.Endpoint == "" {
				add("%s.endpoint must not be empty (or set platoon.endpoint)", where)
			} else if !validHTTPURL(up.Endpoint) {
				add("%s.endpoint %q must be an http(s) URL with a host", where, up.Endpoint)
			}
			if up.HTTPTimeout.Std() <= 0 {
				add("%s.http_timeout must be > 0", where)
			}
			if up.Poll.InitialDelay.Std() <= 0 {
				add("%s.poll.initial_delay must be > 0", where)
			}
			if up.Poll.MaxDelay.Std() < up.Poll.InitialDelay.Std() {
				add("%s.poll.max_delay must be >= %s.poll.initial_delay", where, where)
			}
			if up.Poll.Multiplier < 1 {
				add("%s.poll.multiplier must be >= 1", where)
			}
			if up.Poll.Jitter < 0 || up.Poll.Jitter > 1 {
				add("%s.poll.jitter must be within [0,1]", where)
			}
		}
	}

	if c.Storage.CleanupInterval.Std() <= 0 {
		add("storage.cleanup_interval must be > 0")
	}
	if c.Storage.IdempotencySweepInterval.Std() <= 0 {
		add("storage.idempotency_sweep_interval must be > 0")
	}
	if c.Storage.TaskEventRetention.Std() <= 0 {
		add("storage.task_event_retention must be > 0")
	}
	if c.Storage.TerminalTaskRetention.Std() <= 0 {
		add("storage.terminal_task_retention must be > 0")
	}
	if c.Storage.CleanupBatchSize < 1 || c.Storage.CleanupBatchSize > 1000 {
		add("storage.cleanup_batch_size must be within [1,1000]")
	}
	if c.Storage.WALCheckpointInterval.Std() <= 0 {
		add("storage.wal_checkpoint_interval must be > 0")
	}
	switch c.Storage.IntegrityCheck {
	case "off", "quick", "full":
	default:
		add("storage.integrity_check must be off, quick or full")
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
		if virtualIDs[n.ID] {
			add("%s.id %q conflicts with a platoon node id", where, n.ID)
		}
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
