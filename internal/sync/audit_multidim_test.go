package sync

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/model"
)

type multiDimHealthRecorder struct {
	mu            sync.Mutex
	healthCalls   int
	healthReports []model.HealthReportRequest
}

func (r *multiDimHealthRecorder) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/agent/v1/health/report":
			var body model.HealthReportRequest
			_ = json.NewDecoder(req.Body).Decode(&body)
			r.mu.Lock()
			r.healthCalls++
			r.healthReports = append(r.healthReports, body)
			r.mu.Unlock()
			_ = json.NewEncoder(w).Encode(model.Response[model.HealthReportResponseData]{
				Code: 0,
				Data: model.HealthReportResponseData{Accepted: true},
			})
		case "/api/agent/v1/deployments/report":
			var body model.DeploymentsReportRequest
			_ = json.NewDecoder(req.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code: 0,
				Data: model.DeploymentsReportResponseData{Accepted: len(body.Items)},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func (r *multiDimHealthRecorder) snapshot() (int, []model.HealthReportRequest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.healthCalls, append([]model.HealthReportRequest{}, r.healthReports...)
}

func newMultiDimEngine(t *testing.T, rec *multiDimHealthRecorder, mx *loopMockXray) (*Engine, *Store, func()) {
	t.Helper()
	dir, err := os.MkdirTemp("", "audit-multidim-test-*")
	if err != nil {
		t.Fatalf("mkdir temp failed: %v", err)
	}
	srv := httptest.NewServer(rec.handler())
	cfg := testCfg(srv.URL, filepath.Join(dir, "state.json"))
	store, err := NewStore(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatalf("new store failed: %v", err)
	}
	eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)
	eng.retrySleep = func(ctx context.Context, d time.Duration) bool { return true }
	return eng, store, func() { srv.Close(); os.RemoveAll(dir) }
}

// 1. Inbound 缺失巡检与自愈
func TestAuditInboundMissingHealsAndReports(t *testing.T) {
	rec := &multiDimHealthRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newMultiDimEngine(t, rec, mx)
	defer cleanup()

	// 预设 Store 期望 Inbound
	store.SetInbound(&InboundState{
		Tag:          "in-443",
		Protocol:     "vless",
		Port:         443,
		AppliedState: "active",
	})

	// 首轮巡检：Xray 缺失，触发自愈并上报
	eng.doAudit(context.Background())

	mx.mu.Lock()
	inboundInXray, ok := mx.inbounds["in-443"]
	mx.mu.Unlock()

	if !ok || inboundInXray.Port != 443 {
		t.Fatalf("missing inbound should be rehealed via AddInbound, got ok=%v", ok)
	}

	calls, reports := rec.snapshot()
	if calls != 1 || len(reports) != 1 {
		t.Fatalf("expected 1 health report, got calls=%d", calls)
	}
	if reports[0].OverallStatus != "degraded" {
		t.Errorf("expected degraded status during anomaly, got %s", reports[0].OverallStatus)
	}
	if len(reports[0].Anomalies) != 1 || reports[0].Anomalies[0].Dimension != model.AuditDimInbound {
		t.Errorf("unexpected anomalies: %+v", reports[0].Anomalies)
	}

	// 第二轮巡检：已自愈，状态收敛为 healthy
	eng.doAudit(context.Background())

	calls2, reports2 := rec.snapshot()
	if calls2 != 2 {
		t.Fatalf("expected 2nd report notifying healthy recovery, got calls=%d", calls2)
	}
	if reports2[1].OverallStatus != "healthy" {
		t.Errorf("expected healthy overall status after reheal, got %s", reports2[1].OverallStatus)
	}

	// 第三轮巡检：指纹未变，风暴抑制，不应有新增上报
	eng.doAudit(context.Background())
	calls3, _ := rec.snapshot()
	if calls3 != 2 {
		t.Fatalf("converged audit must not re-report, calls=%d", calls3)
	}
}

// 2. Inbound 端口冲突检测
type portConflictMockXray struct {
	*loopMockXray
}

func (m *portConflictMockXray) AddInbound(ctx context.Context, spec *model.InboundSpec) error {
	return fmt.Errorf("bind: address already in use: port %d", spec.Port)
}

func TestAuditInboundPortConflict(t *testing.T) {
	rec := &multiDimHealthRecorder{}
	baseMx := newLoopMockXray()
	conflictMx := &portConflictMockXray{loopMockXray: baseMx}

	dir, err := os.MkdirTemp("", "audit-conflict-test-*")
	if err != nil {
		t.Fatalf("mkdir temp failed: %v", err)
	}
	defer os.RemoveAll(dir)

	srv := httptest.NewServer(rec.handler())
	defer srv.Close()

	cfg := testCfg(srv.URL, filepath.Join(dir, "state.json"))
	store, _ := NewStore(filepath.Join(dir, "state.json"))
	eng := NewEngine(cfg, client.NewNoderClient(cfg), conflictMx, store)

	store.SetInbound(&InboundState{
		Tag:          "in-443",
		Protocol:     "vless",
		Port:         443,
		AppliedState: "active",
	})

	eng.doAudit(context.Background())

	calls, reports := rec.snapshot()
	if calls != 1 || len(reports) != 1 {
		t.Fatalf("expected 1 health report, got %d", calls)
	}
	if len(reports[0].Anomalies) != 1 {
		t.Fatalf("expected 1 anomaly report, got %d", len(reports[0].Anomalies))
	}
	an := reports[0].Anomalies[0]
	if an.ErrorType != "port_conflict" || an.Dimension != model.AuditDimInbound {
		t.Errorf("expected port_conflict anomaly, got %+v", an)
	}

	storedIb, _ := store.GetInbound("in-443")
	if storedIb.AppliedState != "failed" || storedIb.LastError == "" {
		t.Errorf("store state should be failed with last_error, got %+v", storedIb)
	}
}

// 3. Inbound 参数漂移（端口变更）自愈
func TestAuditInboundMismatchHeals(t *testing.T) {
	rec := &multiDimHealthRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newMultiDimEngine(t, rec, mx)
	defer cleanup()

	// 期望 443
	store.SetInbound(&InboundState{
		Tag:          "in-443",
		Protocol:     "vless",
		Port:         443,
		AppliedState: "active",
	})
	// Xray 底层漂移到了 8443
	mx.inbounds["in-443"] = &model.InboundSpec{
		Tag:      "in-443",
		Protocol: "vless",
		Port:     8443,
	}

	eng.doAudit(context.Background())

	mx.mu.Lock()
	cur := mx.inbounds["in-443"]
	mx.mu.Unlock()

	if cur.Port != 443 {
		t.Fatalf("mismatched inbound port should be rehealed to 443, got %d", cur.Port)
	}

	_, reports := rec.snapshot()
	if len(reports) != 1 || len(reports[0].Anomalies) != 1 {
		t.Fatalf("expected mismatch anomaly report, got %+v", reports)
	}
	if reports[0].Anomalies[0].ErrorType != "mismatch" {
		t.Errorf("expected mismatch, got %s", reports[0].Anomalies[0].ErrorType)
	}
}

// 4. Outbound 缺失巡检与自愈
func TestAuditOutboundMissingHealsAndReports(t *testing.T) {
	rec := &multiDimHealthRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newMultiDimEngine(t, rec, mx)
	defer cleanup()

	store.SetOutbound(&OutboundState{
		Tag:           "landing-us",
		Protocol:      "socks",
		ServerAddress: "1.2.3.4",
		ServerPort:    1080,
		AppliedState:  "active",
	})

	eng.doAudit(context.Background())

	mx.mu.Lock()
	obInXray, ok := mx.outbounds["landing-us"]
	mx.mu.Unlock()

	if !ok || obInXray.Protocol != "socks" {
		t.Fatalf("missing outbound should be rehealed, got ok=%v", ok)
	}

	calls, reports := rec.snapshot()
	if calls != 1 || len(reports[0].Anomalies) != 1 {
		t.Fatalf("expected 1 outbound anomaly report, got %+v", reports)
	}
	if reports[0].Anomalies[0].Dimension != model.AuditDimOutbound || reports[0].Anomalies[0].ErrorType != "missing" {
		t.Errorf("unexpected anomaly: %+v", reports[0].Anomalies[0])
	}
}

// 5. Outbound 协议漂移自愈
func TestAuditOutboundMismatchHeals(t *testing.T) {
	rec := &multiDimHealthRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newMultiDimEngine(t, rec, mx)
	defer cleanup()

	store.SetOutbound(&OutboundState{
		Tag:          "landing-us",
		Protocol:     "socks",
		AppliedState: "active",
	})
	// Xray 侧漂移为 freedom
	mx.outbounds["landing-us"] = &model.OutboundSpec{
		Tag:      "landing-us",
		Protocol: "freedom",
	}

	eng.doAudit(context.Background())

	mx.mu.Lock()
	cur := mx.outbounds["landing-us"]
	mx.mu.Unlock()

	if cur.Protocol != "socks" {
		t.Fatalf("outbound protocol should be rehealed to socks, got %s", cur.Protocol)
	}
}

// 6. Routing 规则缺失巡检与自愈
func TestAuditRoutingRuleMissingHealsAndReports(t *testing.T) {
	rec := &multiDimHealthRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newMultiDimEngine(t, rec, mx)
	defer cleanup()

	store.SetRoutingRule(&RoutingRuleState{
		RuleTag:      "rule-us",
		OutboundTag:  "landing-us",
		InboundTags:  []string{"in-443"},
		AppliedState: "active",
	})

	eng.doAudit(context.Background())

	mx.mu.Lock()
	ruleInXray, ok := mx.rules["rule-us"]
	mx.mu.Unlock()

	if !ok || ruleInXray.OutboundTag != "landing-us" {
		t.Fatalf("missing routing rule should be rehealed, got ok=%v", ok)
	}

	calls, reports := rec.snapshot()
	if calls != 1 || len(reports[0].Anomalies) != 1 {
		t.Fatalf("expected 1 routing anomaly report, got %+v", reports)
	}
	if reports[0].Anomalies[0].Dimension != model.AuditDimRouting || reports[0].Anomalies[0].ErrorType != "missing" {
		t.Errorf("unexpected anomaly: %+v", reports[0].Anomalies[0])
	}
}

// 7. 四维指纹稳定性与顺序无关性
func TestMultiDimFingerprintStable(t *testing.T) {
	now := time.Now()
	a := []model.AuditAnomalyReport{
		{Dimension: model.AuditDimInbound, ResourceKey: "in-443", ErrorType: "missing", Detail: "absent in xray", ObservedAt: now},
		{Dimension: model.AuditDimOutbound, ResourceKey: "landing-01", ErrorType: "mismatch", Detail: "protocol drift", ObservedAt: now},
	}
	b := []model.AuditAnomalyReport{a[1], a[0]}

	if multiDimAuditFingerprint(a) != multiDimAuditFingerprint(b) {
		t.Fatalf("fingerprint must be order-independent")
	}
	if multiDimAuditFingerprint(nil) != "" {
		t.Fatalf("empty anomalies must produce empty fingerprint")
	}
}

// 8. Reality Inbound 自愈时完整保留私钥与 short_ids 等元数据
func TestAuditRealityInboundSelfHealingPreservesKeys(t *testing.T) {
	rec := &multiDimHealthRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newMultiDimEngine(t, rec, mx)
	defer cleanup()

	store.SetInbound(&InboundState{
		Tag:          "in-443",
		Protocol:     "vless",
		Listen:       "0.0.0.0",
		Port:         443,
		Network:      "tcp",
		Security:     "reality",
		ServerNames:  []string{"cdn.jsdelivr.net"},
		PublicKey:    "pub_key_123",
		PrivateKey:   "priv_key_456",
		ShortIDs:     []string{"abcd1234"},
		Dest:         "cdn.jsdelivr.net:443",
		AppliedState: "active",
	})

	// 触发审计与自愈
	eng.doAudit(context.Background())

	mx.mu.Lock()
	inboundInXray, ok := mx.inbounds["in-443"]
	mx.mu.Unlock()

	if !ok {
		t.Fatalf("inbound in-443 should have been rehealed")
	}
	if inboundInXray.PrivateKey != "priv_key_456" {
		t.Errorf("expected private_key to be preserved, got %s", inboundInXray.PrivateKey)
	}
	if len(inboundInXray.ShortIDs) != 1 || inboundInXray.ShortIDs[0] != "abcd1234" {
		t.Errorf("expected short_ids to be preserved, got %v", inboundInXray.ShortIDs)
	}
	if inboundInXray.Dest != "cdn.jsdelivr.net:443" {
		t.Errorf("expected dest to be preserved, got %s", inboundInXray.Dest)
	}
	if len(inboundInXray.ServerNames) != 1 || inboundInXray.ServerNames[0] != "cdn.jsdelivr.net" {
		t.Errorf("expected server_names to be preserved, got %v", inboundInXray.ServerNames)
	}
}

// 9. Xray 侧存在未受管的 Extra Inbound / Outbound / Routing Rule 探测
func TestAuditExtraUnmanagedResources(t *testing.T) {
	rec := &multiDimHealthRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newMultiDimEngine(t, rec, mx)
	defer cleanup()

	// Store 只管理 in-443, direct, rule-default
	store.SetInbound(&InboundState{Tag: "in-443", Protocol: "vless", Port: 443, AppliedState: "active"})
	store.SetOutbound(&OutboundState{Tag: "direct", Protocol: "freedom", AppliedState: "active"})
	store.SetRoutingRule(&RoutingRuleState{RuleTag: "rule-default", OutboundTag: "direct", AppliedState: "active"})

	// Xray 底层存在多余的未受管资源
	mx.inbounds["in-443"] = &model.InboundSpec{Tag: "in-443", Protocol: "vless", Port: 443}
	mx.inbounds["in-999"] = &model.InboundSpec{Tag: "in-999", Protocol: "trojan", Port: 999}

	mx.outbounds["direct"] = &model.OutboundSpec{Tag: "direct", Protocol: "freedom"}
	mx.outbounds["landing-rogue"] = &model.OutboundSpec{Tag: "landing-rogue", Protocol: "socks"}

	mx.rules["rule-default"] = &model.RoutingRuleSpec{RuleTag: "rule-default", OutboundTag: "direct"}
	mx.rules["rule-rogue"] = &model.RoutingRuleSpec{RuleTag: "rule-rogue", OutboundTag: "landing-rogue"}

	eng.doAudit(context.Background())

	_, reports := rec.snapshot()
	if len(reports) == 0 {
		t.Fatalf("expected anomaly reports for unmanaged resources")
	}

	foundInboundExtra := false
	foundOutboundExtra := false
	foundRoutingExtra := false

	for _, an := range reports[0].Anomalies {
		if an.Dimension == model.AuditDimInbound && an.ResourceKey == "in-999" && an.ErrorType == "extra" {
			foundInboundExtra = true
		}
		if an.Dimension == model.AuditDimOutbound && an.ResourceKey == "landing-rogue" && an.ErrorType == "extra" {
			foundOutboundExtra = true
		}
		if an.Dimension == model.AuditDimRouting && an.ResourceKey == "rule-rogue" && an.ErrorType == "extra" {
			foundRoutingExtra = true
		}
	}

	if !foundInboundExtra {
		t.Errorf("expected extra anomaly for in-999, got: %+v", reports[0].Anomalies)
	}
	if !foundOutboundExtra {
		t.Errorf("expected extra anomaly for landing-rogue, got: %+v", reports[0].Anomalies)
	}
	if !foundRoutingExtra {
		t.Errorf("expected extra anomaly for rule-rogue, got: %+v", reports[0].Anomalies)
	}
}

// 10. 活跃落地机出站未被任何路由规则覆盖时，探测到 coverage 异常
func TestAuditRoutingCoverageCheck(t *testing.T) {
	rec := &multiDimHealthRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newMultiDimEngine(t, rec, mx)
	defer cleanup()

	// 活跃落地出站 landing-hk
	store.SetOutbound(&OutboundState{
		Tag:          "landing-hk",
		Protocol:     "socks",
		AppliedState: "active",
	})
	mx.outbounds["landing-hk"] = &model.OutboundSpec{Tag: "landing-hk", Protocol: "socks"}

	// 但路由规则里没有任何规则指向 landing-hk（仅有指向 direct 的规则）
	store.SetRoutingRule(&RoutingRuleState{
		RuleTag:      "rule-direct",
		OutboundTag:  "direct",
		AppliedState: "active",
	})
	mx.rules["rule-direct"] = &model.RoutingRuleSpec{RuleTag: "rule-direct", OutboundTag: "direct"}

	eng.doAudit(context.Background())

	_, reports := rec.snapshot()
	if len(reports) == 0 {
		t.Fatalf("expected coverage anomaly")
	}

	foundCoverageMismatch := false
	for _, an := range reports[0].Anomalies {
		if an.Dimension == model.AuditDimRouting && an.ResourceKey == "landing-hk" && an.ErrorType == "mismatch" {
			foundCoverageMismatch = true
		}
	}
	if !foundCoverageMismatch {
		t.Errorf("expected coverage mismatch for landing-hk, got: %+v", reports[0].Anomalies)
	}

	// 修复：添加指向 landing-hk 的路由规则
	store.SetRoutingRule(&RoutingRuleState{
		RuleTag:      "rule-hk",
		OutboundTag:  "landing-hk",
		AppliedState: "active",
	})
	mx.rules["rule-hk"] = &model.RoutingRuleSpec{RuleTag: "rule-hk", OutboundTag: "landing-hk"}

	// 第二轮审计：coverage 异常消除
	eng.doAudit(context.Background())
	_, reports2 := rec.snapshot()
	if len(reports2) < 2 {
		t.Fatalf("expected second report after coverage fixed")
	}
	if reports2[len(reports2)-1].OverallStatus != "healthy" {
		t.Errorf("expected healthy after coverage fixed, got %s", reports2[len(reports2)-1].OverallStatus)
	}
}

// 11. fetchAndApplyNodeConfig 拓扑动态生效、参数漂移先删后建及废弃资源清理
func TestFetchAndApplyNodeConfigLifecycle(t *testing.T) {
	var currentConfig model.NodeConfigResponseData
	var configMu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		configMu.Lock()
		defer configMu.Unlock()
		if req.URL.Path == "/api/agent/v1/config" {
			_ = json.NewEncoder(w).Encode(model.Response[model.NodeConfigResponseData]{
				Code: 0,
				Data: currentConfig,
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	dir, _ := os.MkdirTemp("", "config-lifecycle-*")
	defer os.RemoveAll(dir)

	cfg := testCfg(srv.URL, filepath.Join(dir, "state.json"))
	store, _ := NewStore(filepath.Join(dir, "state.json"))
	mx := newLoopMockXray()
	eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)

	// Round 1: Noder 下发 initial revision 100
	configMu.Lock()
	currentConfig = model.NodeConfigResponseData{
		Revision: "100",
		Inbounds: []model.InboundSpec{
			{Tag: "in-443", Protocol: "vless", Port: 443},
			{Tag: "in-8443", Protocol: "trojan", Port: 8443},
		},
		Outbounds: []model.OutboundSpec{
			{Tag: "landing-hk", Protocol: "socks", ServerAddress: "10.0.0.1", ServerPort: 1080},
		},
		Routing: model.RoutingConfigSpec{
			Rules: []model.RoutingRuleSpec{
				{RuleTag: "rule-hk", OutboundTag: "landing-hk"},
			},
		},
	}
	configMu.Unlock()

	eng.fetchAndApplyNodeConfig(context.Background())

	if store.GetConfigRevision() != "100" {
		t.Fatalf("expected revision 100, got %s", store.GetConfigRevision())
	}
	if _, ok := mx.inbounds["in-443"]; !ok {
		t.Errorf("in-443 should exist in xray")
	}
	if _, ok := mx.inbounds["in-8443"]; !ok {
		t.Errorf("in-8443 should exist in xray")
	}
	if _, ok := mx.outbounds["landing-hk"]; !ok {
		t.Errorf("landing-hk should exist in xray")
	}

	// Round 2: 相同 revision 100 再次调用，应该 skip，不触发变更
	eng.fetchAndApplyNodeConfig(context.Background())

	// Round 3: Noder 更新 revision 101: 修改 in-8443 端口为 9443，并移除 in-443
	configMu.Lock()
	currentConfig = model.NodeConfigResponseData{
		Revision: "101",
		Inbounds: []model.InboundSpec{
			{Tag: "in-8443", Protocol: "trojan", Port: 9443},
		},
		Outbounds: []model.OutboundSpec{
			{Tag: "landing-hk", Protocol: "socks", ServerAddress: "10.0.0.1", ServerPort: 1080},
		},
		Routing: model.RoutingConfigSpec{
			Rules: []model.RoutingRuleSpec{
				{RuleTag: "rule-hk", OutboundTag: "landing-hk"},
			},
		},
	}
	configMu.Unlock()

	eng.fetchAndApplyNodeConfig(context.Background())

	if store.GetConfigRevision() != "101" {
		t.Fatalf("expected revision 101, got %s", store.GetConfigRevision())
	}
	// in-443 应该被从 Xray 移除，并在 Store 中标记为 removed
	if _, ok := mx.inbounds["in-443"]; ok {
		t.Errorf("in-443 should have been removed from xray")
	}
	ib443, _ := store.GetInbound("in-443")
	if ib443.AppliedState != "removed" {
		t.Errorf("in-443 applied_state should be removed, got %s", ib443.AppliedState)
	}

	// in-8443 端口应该更新为 9443
	ib8443InXray := mx.inbounds["in-8443"]
	if ib8443InXray.Port != 9443 {
		t.Errorf("expected updated port 9443 for in-8443, got %d", ib8443InXray.Port)
	}
}
