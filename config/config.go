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
	GrpcAddr       string `yaml:"grpc_addr"`
	HealthCheckSec int    `yaml:"health_check_sec"`
}

type TrafficConfig struct {
	Enabled         bool `yaml:"enabled"`
	IntervalSec     int  `yaml:"interval_sec"`
}

type Config struct {
	AgentID   string           `yaml:"agent_id"`
	Hostname  string           `yaml:"hostname"`
	StateFile string           `yaml:"state_file"`
	Noder     NoderConfig      `yaml:"noder"`
	Xray      XrayConfig       `yaml:"xray"`
	Traffic   TrafficConfig    `yaml:"traffic"`
	Endpoints []EndpointConfig `yaml:"endpoints"`
}

func LoadConfig(path string) (*Config, error) {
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
		cfg.Xray.GrpcAddr = "127.0.0.1:10085"
	}
	if cfg.Xray.HealthCheckSec <= 0 {
		cfg.Xray.HealthCheckSec = 5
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

	// Environment variable overrides
	if token := os.Getenv("XRAY_AGENT_TOKEN"); token != "" {
		cfg.Noder.Token = token
	}
	if baseURL := os.Getenv("NODER_BASE_URL"); baseURL != "" {
		cfg.Noder.BaseURL = baseURL
	}

	if cfg.Noder.BaseURL == "" {
		return nil, fmt.Errorf("noder base_url is required")
	}
	if cfg.Noder.Token == "" {
		return nil, fmt.Errorf("noder token is required")
	}

	return &cfg, nil
}

func (c *Config) SyncInterval() time.Duration {
	return time.Duration(c.Noder.SyncIntervalSec) * time.Second
}

func (c *Config) HTTPTimeout() time.Duration {
	return time.Duration(c.Noder.TimeoutSec) * time.Second
}
