package config

import (
	"os"
	"testing"
	"time"
)

func TestLoadConfig(t *testing.T) {
	yamlContent := `
agent_id: "ag_test"
hostname: "test-node"
state_file: "./test_state.json"
noder:
  base_url: "https://test.noder.com"
  token: "test-token-123"
  sync_interval_sec: 20
  timeout_sec: 12
xray:
  grpc_addr: "127.0.0.1:10085"
  health_check_sec: 3
traffic:
  enabled: true
  interval_sec: 30
endpoints:
  - endpoint_id: 101
    inbound_tag: "tag-101"
`

	tmpFile, err := os.CreateTemp("", "agent-config-*.yaml")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer os.Remove(tmpFile.Name())

	if _, err := tmpFile.WriteString(yamlContent); err != nil {
		t.Fatalf("failed to write temp file: %v", err)
	}
	_ = tmpFile.Close()

	cfg, err := LoadConfig(tmpFile.Name())
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.AgentID != "ag_test" {
		t.Errorf("expected AgentID ag_test, got %s", cfg.AgentID)
	}
	if cfg.Noder.BaseURL != "https://test.noder.com" {
		t.Errorf("expected BaseURL https://test.noder.com, got %s", cfg.Noder.BaseURL)
	}
	if cfg.Noder.Token != "test-token-123" {
		t.Errorf("expected Token test-token-123, got %s", cfg.Noder.Token)
	}
	if cfg.Noder.SyncIntervalSec != 20 {
		t.Errorf("expected SyncIntervalSec 20, got %d", cfg.Noder.SyncIntervalSec)
	}
	if len(cfg.Endpoints) != 1 || cfg.Endpoints[0].InboundTag != "tag-101" {
		t.Errorf("endpoints parsing failed: %+v", cfg.Endpoints)
	}
}

func TestLoadConfigAuditDefaults(t *testing.T) {
	load := func(body string) *Config {
		t.Helper()
		tmpFile, err := os.CreateTemp("", "agent-audit-*.yaml")
		if err != nil {
			t.Fatalf("failed to create temp file: %v", err)
		}
		defer os.Remove(tmpFile.Name())
		_, _ = tmpFile.WriteString(body)
		_ = tmpFile.Close()
		cfg, err := LoadConfig(tmpFile.Name())
		if err != nil {
			t.Fatalf("LoadConfig failed: %v", err)
		}
		return cfg
	}

	base := "noder:\n  base_url: \"https://initial.com\"\n  token: \"initial-token\"\n"
	if cfg := load(base + "xray:\n  grpc_addr: \"127.0.0.1:10085\"\n"); cfg.Xray.AuditIntervalSec != 10 {
		t.Errorf("expected default audit_interval_sec 10, got %d", cfg.Xray.AuditIntervalSec)
	} else if cfg.AuditInterval() != 10*time.Second {
		t.Errorf("expected AuditInterval 10s, got %v", cfg.AuditInterval())
	}
	if cfg := load(base + "xray:\n  audit_interval_sec: 1\n"); cfg.Xray.AuditIntervalSec != 5 {
		t.Errorf("expected clamp to 5, got %d", cfg.Xray.AuditIntervalSec)
	}
	if cfg := load(base + "xray:\n  audit_interval_sec: 1000\n"); cfg.Xray.AuditIntervalSec != 300 {
		t.Errorf("expected clamp to 300, got %d", cfg.Xray.AuditIntervalSec)
	}
	if cfg := load(base + "xray:\n  audit_interval_sec: 30\n"); cfg.AuditInterval() != 30*time.Second {
		t.Errorf("expected AuditInterval 30s, got %v", cfg.AuditInterval())
	}
}

func TestLoadConfigEnvOverride(t *testing.T) {
	yamlContent := `
noder:
  base_url: "https://initial.com"
  token: "initial-token"
`
	tmpFile, err := os.CreateTemp("", "agent-config-*.yaml")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer os.Remove(tmpFile.Name())
	_, _ = tmpFile.WriteString(yamlContent)
	_ = tmpFile.Close()

	os.Setenv("XRAY_AGENT_TOKEN", "override-token")
	os.Setenv("NODER_BASE_URL", "https://override.com")
	defer func() {
		os.Unsetenv("XRAY_AGENT_TOKEN")
		os.Unsetenv("NODER_BASE_URL")
	}()

	cfg, err := LoadConfig(tmpFile.Name())
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.Noder.Token != "override-token" {
		t.Errorf("expected env override token, got %s", cfg.Noder.Token)
	}
	if cfg.Noder.BaseURL != "https://override.com" {
		t.Errorf("expected env override base_url, got %s", cfg.Noder.BaseURL)
	}
}
