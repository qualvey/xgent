package sync

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/model"
)

// loopMockXray: 可注入失败的 mock Xray gRPC
type loopMockXray struct {
	mu          sync.Mutex
	healthy     bool
	users       map[string]*LocalUserState
	inbounds    map[string]*model.InboundSpec
	outbounds   map[string]*model.OutboundSpec
	rules       map[string]*model.RoutingRuleSpec
	upsertCalls int
	removeCalls int
	onReconnect []func()
	failUpsert  int // 接下来 N 次 Upsert 返回错误
	failRemove  int
	upsertErr   error
	listErr     error // ListInboundUsers 固定返回该错误（巡检失败路径用）
}

func newLoopMockXray() *loopMockXray {
	return &loopMockXray{
		healthy:   true,
		users:     make(map[string]*LocalUserState),
		inbounds:  make(map[string]*model.InboundSpec),
		outbounds: make(map[string]*model.OutboundSpec),
		rules:     make(map[string]*model.RoutingRuleSpec),
	}
}

func (m *loopMockXray) IsHealthy() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.healthy }
func (m *loopMockXray) AddUser(ctx context.Context, inboundTag string, u *LocalUserState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failUpsert > 0 {
		m.failUpsert--
		if m.upsertErr != nil {
			return m.upsertErr
		}
		return fmt.Errorf("mock grpc AddUser transient failure")
	}
	m.users[u.Email] = u
	return nil
}
func (m *loopMockXray) RemoveUser(ctx context.Context, inboundTag string, email string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removeCalls++
	if m.failRemove > 0 {
		m.failRemove--
		return fmt.Errorf("mock grpc RemoveUser transient failure")
	}
	delete(m.users, email)
	return nil
}
func (m *loopMockXray) UpsertUser(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.upsertCalls++
	if m.failUpsert > 0 {
		m.failUpsert--
		if m.upsertErr != nil {
			return m.upsertErr
		}
		return fmt.Errorf("mock grpc Upsert transient failure")
	}
	if forceRecreate {
		delete(m.users, u.Email)
	}
	m.users[u.Email] = u
	return nil
}
func (m *loopMockXray) QueryTraffic(ctx context.Context, pattern string, reset bool) (map[string]int64, error) {
	return map[string]int64{}, nil
}
func (m *loopMockXray) ListInboundUsers(ctx context.Context, tag string) ([]model.XrayUserInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.listErr != nil {
		return nil, m.listErr
	}
	var out []model.XrayUserInfo
	for _, u := range m.users {
		if u.InboundTag != tag {
			continue
		}
		out = append(out, model.XrayUserInfo{
			Email: u.Email, Scheme: u.Scheme, UUID: u.UUID,
			Password: u.Password, Flow: u.Flow, Cipher: u.Cipher,
		})
	}
	return out, nil
}
func (m *loopMockXray) RegisterOnReconnect(cb func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onReconnect = append(m.onReconnect, cb)
}

func (m *loopMockXray) AddInbound(ctx context.Context, spec *model.InboundSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inbounds[spec.Tag] = spec
	return nil
}

func (m *loopMockXray) RemoveInbound(ctx context.Context, tag string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.inbounds, tag)
	return nil
}

func (m *loopMockXray) ListInbounds(ctx context.Context) ([]model.XrayInboundInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.XrayInboundInfo
	for _, in := range m.inbounds {
		out = append(out, model.XrayInboundInfo{
			Tag:      in.Tag,
			Protocol: in.Protocol,
			Port:     in.Port,
		})
	}
	return out, nil
}

func (m *loopMockXray) AddOutbound(ctx context.Context, spec *model.OutboundSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.outbounds[spec.Tag] = spec
	return nil
}

func (m *loopMockXray) RemoveOutbound(ctx context.Context, tag string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.outbounds, tag)
	return nil
}

func (m *loopMockXray) ListOutbounds(ctx context.Context) ([]model.XrayOutboundInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.XrayOutboundInfo
	for _, ob := range m.outbounds {
		out = append(out, model.XrayOutboundInfo{
			Tag:      ob.Tag,
			Protocol: ob.Protocol,
		})
	}
	return out, nil
}

func (m *loopMockXray) AddRoutingRule(ctx context.Context, rule *model.RoutingRuleSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rules[rule.RuleTag] = rule
	return nil
}

func (m *loopMockXray) RemoveRoutingRule(ctx context.Context, ruleTag string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.rules, ruleTag)
	return nil
}

func (m *loopMockXray) ListRoutingRules(ctx context.Context) ([]model.XrayRoutingRuleInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.XrayRoutingRuleInfo
	for _, r := range m.rules {
		out = append(out, model.XrayRoutingRuleInfo{
			RuleTag:     r.RuleTag,
			OutboundTag: r.OutboundTag,
		})
	}
	return out, nil
}
func (m *loopMockXray) userCount() int { m.mu.Lock(); defer m.mu.Unlock(); return len(m.users) }

func testCfg(serverURL, statePath string) *config.Config {
	return &config.Config{
		AgentID:   "ag_test",
		Hostname:  "test-host",
		StateFile: statePath,
		Noder: config.NoderConfig{
			BaseURL: serverURL, Token: "test-token", SyncIntervalSec: 15, TimeoutSec: 2,
		},
		Endpoints: []config.EndpointConfig{{EndpointID: 10, InboundTag: "in-443"}},
	}
}

func mkItem(cred, rev, desired string) model.DeploymentItem {
	uuidStr := "uuid-" + cred
	flow := "xtls-rprx-vision"
	return model.DeploymentItem{
		DeploymentKey: model.DeploymentKey{CredentialID: cred, EndpointID: 10, AgentNodeID: "ag_test"},
		DesiredState:  desired,
		Revision:      rev,
		Endpoint:      model.EndpointInfo{EndpointID: 10, InboundTag: "in-443", Protocol: "vless"},
		Credential: model.CredentialInfo{
			CredentialID: cred, Scheme: "vless",
			Email: "c_" + cred + "@exit", UUID: &uuidStr, Flow: &flow,
		},
	}
}

// 1. 增量同步：since_revision 游标分页 + 重启续拉
func TestSyncLoopIncremental(t *testing.T) {
	dir, _ := os.MkdirTemp("", "syncloop-inc-*")
	defer os.RemoveAll(dir)
	statePath := filepath.Join(dir, "state.json")

	all := []model.DeploymentItem{mkItem("c1", "101", "active"), mkItem("c2", "102", "active")}
	var gotSince []string
	var mu sync.Mutex
	reports := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 鉴权头断言
		if r.Header.Get("X-Agent-Token") == "" {
			t.Errorf("missing X-Agent-Token")
		}
		if !strings.HasPrefix(r.Header.Get("X-Request-ID"), "req_") {
			t.Errorf("X-Request-ID must start with req_, got %q", r.Header.Get("X-Request-ID"))
		}
		switch r.URL.Path {
		case "/api/agent/v1/deployments":
			mu.Lock()
			gotSince = append(gotSince, r.URL.Query().Get("since_revision"))
			mu.Unlock()
			since := r.URL.Query().Get("since_revision")
			var items []model.DeploymentItem
			for _, it := range all {
				if since == "" || compareRevision(it.Revision, since) > 0 {
					items = append(items, it)
				}
			}
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
				Code: 0, Data: model.DeploymentsResponseData{AgentID: "ag_test", Items: items},
			})
		case "/api/agent/v1/deployments/report":
			reports++
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code: 0, Data: model.DeploymentsReportResponseData{Accepted: 1},
			})
		}
	}))
	defer srv.Close()

	cfg := testCfg(srv.URL, statePath)
	store, _ := NewStore(statePath)
	mx := newLoopMockXray()
	eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)
	eng.retrySleep = func(ctx context.Context, d time.Duration) bool { return true }

	// 首轮全量
	eng.doSync(context.Background(), true)
	if mx.userCount() != 2 {
		t.Fatalf("expected 2 users after full sync, got %d", mx.userCount())
	}
	if store.GetLastRevision() != "102" {
		t.Fatalf("expected last_revision 102, got %s", store.GetLastRevision())
	}
	if err := store.Save(); err != nil {
		t.Fatal(err)
	}

	// 重启：新 Store 应续拉 since_revision=102，本轮无变更则不上报
	store2, _ := NewStore(statePath)
	if store2.GetLastRevision() != "102" {
		t.Fatalf("persisted revision lost after restart: %s", store2.GetLastRevision())
	}
	reportsBefore := reports
	eng2 := NewEngine(cfg, client.NewNoderClient(cfg), mx, store2)
	eng2.retrySleep = func(ctx context.Context, d time.Duration) bool { return true }
	eng2.doSync(context.Background(), false)
	if reports != reportsBefore {
		t.Fatalf("no-change incremental should not report, got extra report")
	}
	mu.Lock()
	lastSince := gotSince[len(gotSince)-1]
	mu.Unlock()
	if lastSince != "102" {
		t.Fatalf("expected since_revision=102 on resume, got %q (all=%v)", lastSince, gotSince)
	}

	// 新增 c3 rev 103：增量应只拉到 1 条并上报
	all = append(all, mkItem("c3", "103", "active"))
	eng2.doSync(context.Background(), false)
	if mx.userCount() != 3 {
		t.Fatalf("expected 3 users after incremental, got %d", mx.userCount())
	}
	if store2.GetLastRevision() != "103" {
		t.Fatalf("expected revision 103, got %s", store2.GetLastRevision())
	}
	if reports == reportsBefore {
		t.Fatalf("expected report on change")
	}
}

// 2. 漂移纠偏：state/sync 返回 missing + extra
func TestSyncLoopDriftCorrection(t *testing.T) {
	dir, _ := os.MkdirTemp("", "syncloop-drift-*")
	defer os.RemoveAll(dir)
	statePath := filepath.Join(dir, "state.json")

	// Noder 期望：只有 c1(102)；本地还有多余 c-extra
	desired := []model.DeploymentItem{mkItem("c1", "102", "active")}
	var presentSeen atomic.Int32
	driftResp := []model.StateSyncDriftItem{
		{CredentialID: "c-extra", EndpointID: 10, Reason: "extra"},
		{CredentialID: "c1", EndpointID: 10, Reason: "revision_mismatch", CurrentRevision: "102"},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v1/deployments":
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
				Code: 0, Data: model.DeploymentsResponseData{AgentID: "ag_test", Items: desired},
			})
		case "/api/agent/v1/deployments/report":
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code: 0, Data: model.DeploymentsReportResponseData{Accepted: 1},
			})
		case "/api/agent/v1/state/sync":
			presentSeen.Add(1)
			var req model.StateSyncRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if len(req.Present) == 0 {
				t.Errorf("state/sync must carry full present list even with no change intent")
			}
			next := 30
			_ = json.NewEncoder(w).Encode(model.Response[model.StateSyncResponseData]{
				Code: 0, Data: model.StateSyncResponseData{
					ServerTime: time.Now(), NextSyncSec: &next, Drift: driftResp,
				},
			})
		}
	}))
	defer srv.Close()

	cfg := testCfg(srv.URL, statePath)
	store, _ := NewStore(statePath)
	// 预置本地：c1 旧版 + extra
	old := mkItem("c1", "101", "active")
	u1 := ItemToLocalState(&old)
	u1.InboundTag = "in-443"
	u1.AppliedState = "active"
	store.SetUser(u1)
	extra := &LocalUserState{CredentialID: "c-extra", EndpointID: 10, InboundTag: "in-443",
		Email: "c_c-extra@exit", Scheme: "vless", UUID: "uuid-x", DesiredState: "active",
		AppliedState: "active", Revision: "99"}
	store.SetUser(extra)
	store.SetLastRevision("101")

	mx := newLoopMockXray()
	mx.users["c_c-extra@exit"] = extra
	mx.users["c_c1@exit"] = u1
	eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)
	eng.retrySleep = func(ctx context.Context, d time.Duration) bool { return true }

	eng.doStateSync(context.Background())

	if presentSeen.Load() != 1 {
		t.Fatalf("expected 1 state/sync call")
	}
	// extra 应被移除并标记 revoked
	if _, ok := mx.users["c_c-extra@exit"]; ok {
		t.Fatalf("extra user should be removed from xray after drift correction")
	}
	storedExtra, _ := store.GetUser("c_c-extra@exit")
	if storedExtra.AppliedState != "revoked" {
		t.Fatalf("extra applied_state should be revoked, got %s", storedExtra.AppliedState)
	}
	// missing/revision_mismatch 应触发全量重拉纠偏：c1 收敛到 102
	storedC1, _ := store.GetUser("c_c1@exit")
	if storedC1.Revision != "102" || storedC1.AppliedState != "active" {
		t.Fatalf("c1 should converge to rev 102/active, got %+v", storedC1)
	}
	// next_sync_sec 应动态调整 interval
	if eng.currentSyncInterval() != 30*time.Second {
		t.Fatalf("expected interval 30s from next_sync_sec, got %v", eng.currentSyncInterval())
	}
}

// 3. 定期对账无漂移：present 上报 + heartbeat 兜底
func TestSyncLoopPeriodicNoDrift(t *testing.T) {
	dir, _ := os.MkdirTemp("", "syncloop-nodrift-*")
	defer os.RemoveAll(dir)
	statePath := filepath.Join(dir, "state.json")

	var presentLen atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v1/state/sync":
			var req model.StateSyncRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			presentLen.Store(int32(len(req.Present)))
			if req.LastRevision != "102" {
				t.Errorf("expected last_revision 102, got %s", req.LastRevision)
			}
			_ = json.NewEncoder(w).Encode(model.Response[model.StateSyncResponseData]{
				Code: 0, Data: model.StateSyncResponseData{ServerTime: time.Now(), Drift: []model.StateSyncDriftItem{}},
			})
		case "/api/agent/v1/heartbeat":
			_ = json.NewEncoder(w).Encode(model.Response[model.HeartbeatResponseData]{
				Code: 0, Data: model.HeartbeatResponseData{ServerTime: time.Now(), SyncIntervalSec: 15},
			})
		}
	}))
	defer srv.Close()

	cfg := testCfg(srv.URL, statePath)
	store, _ := NewStore(statePath)
	u := ItemToLocalState(&[]model.DeploymentItem{mkItem("c1", "102", "active")}[0])
	u.InboundTag = "in-443"
	u.AppliedState = "active"
	store.SetUser(u)
	store.SetLastRevision("102")

	mx := newLoopMockXray()
	eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)
	eng.doStateSync(context.Background())
	if presentLen.Load() != 1 {
		t.Fatalf("expected present len 1, got %d", presentLen.Load())
	}
	// heartbeat 兜底：interval 应为 15s
	eng.sendHeartbeat(context.Background())
	if eng.currentSyncInterval() != 15*time.Second {
		t.Fatalf("expected heartbeat fallback 15s, got %v", eng.currentSyncInterval())
	}
}

// 4. 断网重连：失败保持状态，恢复后收敛；401 不清空
func TestSyncLoopOfflineReconnect(t *testing.T) {
	dir, _ := os.MkdirTemp("", "syncloop-offline-*")
	defer os.RemoveAll(dir)
	statePath := filepath.Join(dir, "state.json")

	var fail atomic.Bool
	fail.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/agent/v1/deployments" {
			if fail.Load() {
				w.WriteHeader(http.StatusBadGateway)
				_, _ = w.Write([]byte("<html>502 Bad Gateway</html>"))
				return
			}
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
				Code: 0, Data: model.DeploymentsResponseData{AgentID: "ag_test", Items: []model.DeploymentItem{mkItem("c9", "200", "active")}},
			})
		} else if r.URL.Path == "/api/agent/v1/deployments/report" {
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code: 0, Data: model.DeploymentsReportResponseData{Accepted: 1},
			})
		}
	}))
	defer srv.Close()

	cfg := testCfg(srv.URL, statePath)
	store, _ := NewStore(statePath)
	keep := ItemToLocalState(&[]model.DeploymentItem{mkItem("keep", "50", "active")}[0])
	keep.InboundTag = "in-443"
	keep.AppliedState = "active"
	store.SetUser(keep)
	store.SetLastRevision("50")

	mx := newLoopMockXray()
	mx.users[keep.Email] = keep
	eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)
	eng.retrySleep = func(ctx context.Context, d time.Duration) bool { return true }

	eng.doSync(context.Background(), false) // 断网
	if mx.userCount() != 1 {
		t.Fatalf("offline must keep last-known-good xray users, got %d", mx.userCount())
	}
	if store.GetLastRevision() != "50" {
		t.Fatalf("offline must not advance revision, got %s", store.GetLastRevision())
	}

	fail.Store(false) // 恢复
	eng.doSync(context.Background(), false)
	if mx.userCount() != 2 {
		t.Fatalf("after reconnect expected 2 users, got %d", mx.userCount())
	}

	// 401：鉴权失败不清空、不 panic
	srv401 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(model.Response[any]{Code: 401, Message: "invalid agent token", Error: "ERR_UNAUTHORIZED"})
	}))
	defer srv401.Close()
	cfg401 := testCfg(srv401.URL, statePath)
	eng401 := NewEngine(cfg401, client.NewNoderClient(cfg401), mx, store)
	eng401.doSync(context.Background(), false)
	if mx.userCount() != 2 {
		t.Fatalf("401 must not wipe xray users")
	}
}

// 5. gRPC 重试退避 + failed 仍上报 + 3 次 WARN 路径
func TestSyncLoopGRPCRetry(t *testing.T) {
	dir, _ := os.MkdirTemp("", "syncloop-retry-*")
	defer os.RemoveAll(dir)
	statePath := filepath.Join(dir, "state.json")

	var reported []model.DeploymentReportItem
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v1/deployments":
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
				Code: 0, Data: model.DeploymentsResponseData{AgentID: "ag_test", Items: []model.DeploymentItem{mkItem("cr", "300", "active")}},
			})
		case "/api/agent/v1/deployments/report":
			var req model.DeploymentsReportRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			reported = append(reported, req.Items...)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code: 0, Data: model.DeploymentsReportResponseData{Accepted: len(req.Items)},
			})
		}
	}))
	defer srv.Close()

	cfg := testCfg(srv.URL, statePath)
	store, _ := NewStore(statePath)
	mx := newLoopMockXray()
	mx.failUpsert = 2 // 前 2 次失败，第 3 次成功
	eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)
	var slept []time.Duration
	eng.retrySleep = func(ctx context.Context, d time.Duration) bool {
		slept = append(slept, d)
		return true
	}
	eng.doSync(context.Background(), true)
	stored, _ := store.GetUser("c_cr@exit")
	if stored.AppliedState != "active" {
		t.Fatalf("after retries should be active, got %+v", stored)
	}
	if len(slept) != 2 || slept[0] != time.Second || slept[1] != 2*time.Second {
		t.Fatalf("expected backoff [1s 2s], got %v", slept)
	}
	mu.Lock()
	if len(reported) != 1 || reported[0].AppliedState != "active" {
		mu.Unlock()
		t.Fatalf("expected 1 active report, got %+v", reported)
	}
	mu.Unlock()

	// 持续失败：failed 仍上报 last_error
	dir2, _ := os.MkdirTemp("", "syncloop-fail-*")
	defer os.RemoveAll(dir2)
	store2, _ := NewStore(filepath.Join(dir2, "state.json"))
	mx2 := newLoopMockXray()
	mx2.failUpsert = 100
	cfg2 := testCfg(srv.URL, filepath.Join(dir2, "state.json"))
	eng2 := NewEngine(cfg2, client.NewNoderClient(cfg), mx2, store2)
	eng2.retrySleep = func(ctx context.Context, d time.Duration) bool { return true }
	// 3 轮连续失败触发 WARN 路径（不 assert 日志，只 assert 状态机）
	for i := 0; i < 3; i++ {
		eng2.doSync(context.Background(), true)
	}
	st2, _ := store2.GetUser("c_cr@exit")
	if st2.AppliedState != "failed" {
		t.Fatalf("expected failed after persistent grpc errors, got %s", st2.AppliedState)
	}
	if st2.LastError == "" {
		t.Fatalf("failed must carry last_error")
	}
	mu.Lock()
	foundFailed := false
	for _, r := range reported {
		if r.AppliedState == "failed" {
			foundFailed = true
		}
	}
	mu.Unlock()
	if !foundFailed {
		t.Fatalf("failed state must still be reported, got %+v", reported)
	}
	if got := backoffForAttempt(0); got != time.Second {
		t.Fatalf("backoff0=%v", got)
	}
	if got := backoffForAttempt(10); got != 30*time.Second {
		t.Fatalf("backoff cap=%v", got)
	}
}

// 6. stale_revision 冲突 → 重新全量拉取
func TestSyncLoopStaleRevisionRefetch(t *testing.T) {
	dir, _ := os.MkdirTemp("", "syncloop-stale-*")
	defer os.RemoveAll(dir)
	statePath := filepath.Join(dir, "state.json")

	phase := atomic.Int32{}
	phase.Store(0)
	reportN := atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v1/deployments":
			if phase.Load() == 0 {
				_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
					Code: 0, Data: model.DeploymentsResponseData{AgentID: "ag_test", Items: []model.DeploymentItem{mkItem("cs", "10", "active")}},
				})
			} else {
				_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
					Code: 0, Data: model.DeploymentsResponseData{AgentID: "ag_test", Items: []model.DeploymentItem{mkItem("cs", "20", "revoked")}},
				})
			}
		case "/api/agent/v1/deployments/report":
			phase.Store(1)
			if reportN.Add(1) == 1 {
				_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
					Code: 0, Data: model.DeploymentsReportResponseData{Accepted: 0, Conflicts: []model.ConflictItem{
						{CredentialID: "cs", EndpointID: 10, Reason: "stale_revision", CurrentRevision: "20"},
					}},
				})
			} else {
				_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
					Code: 0, Data: model.DeploymentsReportResponseData{Accepted: 1},
				})
			}
		}
	}))
	defer srv.Close()

	cfg := testCfg(srv.URL, statePath)
	store, _ := NewStore(statePath)
	mx := newLoopMockXray()
	eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)
	eng.retrySleep = func(ctx context.Context, d time.Duration) bool { return true }
	eng.doSync(context.Background(), true)
	// 冲突后应同锁内全量重拉，收敛到 revoked/20
	stored, _ := store.GetUser("c_cs@exit")
	if stored.AppliedState != "revoked" || stored.Revision != "20" {
		t.Fatalf("stale conflict should trigger full refetch to revoked/20, got %+v", stored)
	}
}

// 7. 单例防并发：并发 doSync 不会双重应用
func TestSyncLoopSingleflight(t *testing.T) {
	dir, _ := os.MkdirTemp("", "syncloop-once-*")
	defer os.RemoveAll(dir)
	statePath := filepath.Join(dir, "state.json")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v1/deployments":
			time.Sleep(100 * time.Millisecond) // 拉长窗口制造并发
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
				Code: 0, Data: model.DeploymentsResponseData{AgentID: "ag_test", Items: []model.DeploymentItem{mkItem("cc", "500", "active")}},
			})
		case "/api/agent/v1/deployments/report":
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code: 0, Data: model.DeploymentsReportResponseData{Accepted: 1},
			})
		}
	}))
	defer srv.Close()

	cfg := testCfg(srv.URL, statePath)
	store, _ := NewStore(statePath)
	mx := newLoopMockXray()
	eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)
	eng.retrySleep = func(ctx context.Context, d time.Duration) bool { return true }

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); eng.doSync(context.Background(), true) }()
	}
	wg.Wait()
	mx.mu.Lock()
	n := mx.upsertCalls
	mx.mu.Unlock()
	if n > 2 {
		t.Fatalf("singleflight violated: upsertCalls=%d, want <=2 (1 apply + at most 1 refetch)", n)
	}
}

// 8. 鉴权头 + 1k 截断
func TestSyncLoopAuthHeadersAndTruncation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("X-Request-ID"), "req_") {
			t.Errorf("request id prefix wrong: %q", r.Header.Get("X-Request-ID"))
		}
		if r.Header.Get("X-Agent-Token") != "tok" {
			t.Errorf("token not forwarded")
		}
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(strings.Repeat("X", 5000)))
	}))
	defer srv.Close()
	cfg := &config.Config{Noder: config.NoderConfig{BaseURL: srv.URL, Token: "tok", TimeoutSec: 2}}
	c := client.NewNoderClient(cfg)
	_, err := c.GetDeployments(context.Background(), nil, nil, 0, nil)
	if err == nil {
		t.Fatalf("expected error")
	}
	if !strings.Contains(err.Error(), "[truncated]") {
		t.Fatalf("expected truncated body marker, got: %s", err.Error()[:200])
	}
	// body 截断 1k 检查
	idx := strings.Index(err.Error(), strings.Repeat("X", 100))
	if idx < 0 {
		t.Fatalf("expected ~1k body in error")
	}
	var apiErr *client.APIError
	if ok := errorAs(err, &apiErr); !ok {
		t.Fatalf("expected APIError type")
	}
	if apiErr.Status != 502 {
		t.Fatalf("expected status 502, got %d", apiErr.Status)
	}
	if !client.IsConflict(fmt.Errorf("stale_revision 409")) {
		t.Fatalf("IsConflict text fallback broken")
	}
}

func errorAs(err error, target any) bool {
	type causer interface{ As(any) bool }
	// 简单 errors.As 包装避免 import cycle 检查
	for err != nil {
		if ok := tryAssign(err, target); ok {
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

func tryAssign(err error, target any) bool {
	if p, ok := target.(**client.APIError); ok {
		if e, ok := err.(*client.APIError); ok {
			*p = e
			return true
		}
	}
	return false
}
