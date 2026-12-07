package xray

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/qualvey/xgent/config"
)

func testSupervisor(cfg config.XrayConfig) *Supervisor {
	return NewSupervisor(cfg)
}

func TestResolveVersionNormalization(t *testing.T) {
	s := testSupervisor(config.XrayConfig{Version: "26.11.9"})
	if got := s.ResolveVersion(); got != "v26.11.9" {
		t.Fatalf("got %s", got)
	}
	s = testSupervisor(config.XrayConfig{Version: "v26.11.9"})
	if got := s.ResolveVersion(); got != "v26.11.9" {
		t.Fatalf("got %s", got)
	}
	s = testSupervisor(config.XrayConfig{})
	if got := s.ResolveVersion(); got != DefaultXrayVersion {
		t.Fatalf("default got %s", got)
	}
}

func TestBaseTemplateHasAPIStatsPolicy(t *testing.T) {
	s := testSupervisor(config.XrayConfig{GrpcAddr: "127.0.0.1:8900"})
	tpl := s.baseTemplate()
	raw, _ := json.Marshal(tpl)
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"api", "stats", "policy", "inbounds", "outbounds", "routing"} {
		if _, ok := m[k]; !ok {
			t.Fatalf("missing %s", k)
		}
	}
	// dokodemo-door api inbound on 8900
	found := false
	for _, ib := range m["inbounds"].([]any) {
		mm := ib.(map[string]any)
		if mm["tag"] == "api" && mm["protocol"] == "dokodemo-door" && numbersEqual(mm["port"], 8900) {
			found = true
		}
	}
	if !found {
		t.Fatal("api dokodemo-door inbound missing")
	}
}

func TestMergePreservesBusinessInbounds(t *testing.T) {
	cfg := map[string]any{
		"inbounds": []any{
			map[string]any{"tag": "reality", "protocol": "vless", "port": float64(443)},
		},
		"outbounds": []any{
			map[string]any{"tag": "direct", "protocol": "freedom"},
		},
	}
	changed := mergeBaseConfig(cfg, 8900)
	if !changed {
		t.Fatal("expected change")
	}
	inbounds := cfg["inbounds"].([]any)
	if len(inbounds) != 2 {
		t.Fatalf("business inbound overwritten, got %d", len(inbounds))
	}
	tags := map[string]bool{}
	for _, ib := range inbounds {
		tags[ib.(map[string]any)["tag"].(string)] = true
	}
	if !tags["reality"] || !tags["api"] {
		t.Fatalf("tags lost: %v", tags)
	}
	// second merge must be idempotent
	if mergeBaseConfig(cfg, 8900) {
		t.Fatal("second merge should be no-op")
	}
}

func TestEnsureBaseConfigWritesAndPatches(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	s := testSupervisor(config.XrayConfig{
		GrpcAddr:   "127.0.0.1:8900",
		ConfigPath: cfgPath,
		BinPath:    filepath.Join(dir, "xray"),
	})
	if err := s.EnsureBaseConfig(); err != nil {
		t.Fatalf("write: %v", err)
	}
	raw, _ := os.ReadFile(cfgPath)
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if _, ok := m["api"]; !ok {
		t.Fatal("missing api after write")
	}
	// Corrupt: drop api + routing rule, keep business inbound → patch must restore without dropping business
	var full map[string]any
	_ = json.Unmarshal(raw, &full)
	inbounds := []any{map[string]any{"tag": "biz", "protocol": "vless", "port": 443}}
	full["inbounds"] = inbounds
	delete(full, "api")
	if rt, ok := full["routing"].(map[string]any); ok {
		rt["rules"] = []any{}
	}
	patched, _ := json.MarshalIndent(full, "", "  ")
	_ = os.WriteFile(cfgPath, patched, 0o640)
	if err := s.EnsureBaseConfig(); err != nil {
		t.Fatalf("patch: %v", err)
	}
	raw2, _ := os.ReadFile(cfgPath)
	var m2 map[string]any
	_ = json.Unmarshal(raw2, &m2)
	ibs := m2["inbounds"].([]any)
	if len(ibs) != 2 {
		t.Fatalf("expected biz+api, got %d", len(ibs))
	}
}
