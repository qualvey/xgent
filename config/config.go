package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type EndpointConfig struct {
	EndpointID int64  `yaml:"endpoint_id"`
	InboundTag string `yaml:"inbound_tag"`
}

type NoderConfig struct {
	BaseURL         string `yaml:"base_url"`
	Token           string `yaml:"token"`
	SyncIntervalSec int    `yaml:"sync_interval_sec"`
	TimeoutSec      int    `yaml:"timeout_sec"`
}

type XrayConfig struct {
	GrpcAddr         string `yaml:"grpc_addr"`
	HealthCheckSec   int    `yaml:"health_check_sec"`
	AuditIntervalSec int    `yaml:"audit_interval_sec"` // 合规巡检周期秒数，默认 10（钳制 5~300）
	BinPath          string `yaml:"bin_path"`
	ConfigPath       string `yaml:"config_path"`
	Version          string `yaml:"version"`
	AutoInstall      *bool  `yaml:"auto_install"`
}

type TrafficConfig struct {
	Enabled     bool `yaml:"enabled"`
	IntervalSec int  `yaml:"interval_sec"`
}

type LogConfig struct {
	Level  string `yaml:"level"`  // "debug" | "info" | "warn" | "error" (default: "info")
	Format string `yaml:"format"` // "json" | "text" (default: "text")
	Color  *bool  `yaml:"color"`  // true | false (default: auto/true for text)
}

type Config struct {
	AgentID   string           `yaml:"agent_id"`
	Hostname  string           `yaml:"hostname"`
	StateFile string           `yaml:"state_file"`
	Log       LogConfig        `yaml:"log"`
	Noder     NoderConfig      `yaml:"noder"`
	Xray      XrayConfig       `yaml:"xray"`
	Traffic   TrafficConfig    `yaml:"traffic"`
	Endpoints []EndpointConfig `yaml:"endpoints"`
}

func LoadConfig(path string) (*Config, error) {
	cfg, err := ReadConfig(path)
	if err != nil {
		return nil, err
	}

	if cfg.Noder.BaseURL == "" {
		return nil, fmt.Errorf("noder base_url is required")
	}
	if cfg.Noder.Token == "" {
		return nil, fmt.Errorf("noder token is required")
	}

	return cfg, nil
}

// ReadConfig loads config file, applies defaults and env overrides, but skips
// noder credential validation. Use this for query-only CLI modes that don't
// need the control plane. Emits a warning via slog if credentials are missing
// so that -q mode failures are easier to diagnose.
func ReadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file %s: %w", path, err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	// Apply defaults
	if cfg.Noder.SyncIntervalSec <= 0 {
		cfg.Noder.SyncIntervalSec = 15
	}
	if cfg.Noder.TimeoutSec <= 0 {
		cfg.Noder.TimeoutSec = 10
	}
	if cfg.Xray.GrpcAddr == "" {
		cfg.Xray.GrpcAddr = "127.0.0.1:8900"
	}
	if cfg.Xray.BinPath == "" {
		cfg.Xray.BinPath = "/usr/local/bin/xray"
	}
	if cfg.Xray.Version == "" {
		cfg.Xray.Version = "v26.11.9"
	}
	if cfg.Xray.AutoInstall == nil {
		t := true
		cfg.Xray.AutoInstall = &t
	}
	if cfg.Xray.HealthCheckSec <= 0 {
		cfg.Xray.HealthCheckSec = 5
	}
	if cfg.Xray.AuditIntervalSec <= 0 {
		cfg.Xray.AuditIntervalSec = 10
	}
	if cfg.Xray.AuditIntervalSec < 5 {
		cfg.Xray.AuditIntervalSec = 5
	}
	if cfg.Xray.AuditIntervalSec > 300 {
		cfg.Xray.AuditIntervalSec = 300
	}
	if cfg.Traffic.IntervalSec <= 0 {
		cfg.Traffic.IntervalSec = 60
	}
	if cfg.StateFile == "" {
		cfg.StateFile = "./state.json"
	}
	if cfg.Hostname == "" {
		cfg.Hostname, _ = os.Hostname()
	}
	if cfg.Log.Level == "" {
		cfg.Log.Level = "info"
	}
	if cfg.Log.Format == "" {
		cfg.Log.Format = "text"
	}

	// Environment variable overrides
	if token := os.Getenv("XRAY_AGENT_TOKEN"); token != "" {
		cfg.Noder.Token = token
	}
	if baseURL := os.Getenv("NODER_BASE_URL"); baseURL != "" {
		cfg.Noder.BaseURL = baseURL
	}

	if cfg.Noder.BaseURL == "" || cfg.Noder.Token == "" {
		// Only warn; caller (LoadConfig) enforces error for normal mode.
		// This helps -q mode surface misconfiguration early.
		// Use fmt to stderr to avoid circular slog dependency at init.
		fmt.Fprintf(os.Stderr, "warn: ReadConfig loaded with missing noder credentials (base_url=%q token_set=%v) from %s\n", cfg.Noder.BaseURL, cfg.Noder.Token != "", path)
	}

	return &cfg, nil
}

func (c *Config) SyncInterval() time.Duration {
	return time.Duration(c.Noder.SyncIntervalSec) * time.Second
}

func (c *Config) HTTPTimeout() time.Duration {
	return time.Duration(c.Noder.TimeoutSec) * time.Second
}

func (c *Config) AuditInterval() time.Duration {
	return time.Duration(c.Xray.AuditIntervalSec) * time.Second
}

func (x XrayConfig) AutoInstallEnabled() bool {
	if x.AutoInstall == nil {
		return true
	}
	return *x.AutoInstall
}
