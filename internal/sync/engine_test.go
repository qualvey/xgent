package sync

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/model"
)

type mockXray struct {
	mu          sync.Mutex
	healthy     bool
	users       map[string]*LocalUserState
	inbounds    map[string]*model.InboundSpec
	outbounds   map[string]*model.OutboundSpec
	rules       map[string]*model.RoutingRuleSpec
	upsertCalls int
	removeCalls int
	onReconnect []func()
}

func newMockXray() *mockXray {
	return &mockXray{
		healthy:   true,
		users:     make(map[string]*LocalUserState),
		inbounds:  make(map[string]*model.InboundSpec),
		outbounds: make(map[string]*model.OutboundSpec),
		rules:     make(map[string]*model.RoutingRuleSpec),
	}
}

func (m *mockXray) IsHealthy() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.healthy
}

func (m *mockXray) AddUser(ctx context.Context, inboundTag string, u *LocalUserState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.users[u.Email] = u
	return nil
}

func (m *mockXray) RemoveUser(ctx context.Context, inboundTag string, email string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removeCalls++
	delete(m.users, email)
	return nil
}

func (m *mockXray) UpsertUser(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.upsertCalls++
	m.users[u.Email] = u
	return nil
}

func (m *mockXray) QueryTraffic(ctx context.Context, pattern string, reset bool) (map[string]int64, error) {
	return map[string]int64{
		"user>>>c_test@exit>>>traffic>>>uplink":   1024,
		"user>>>c_test@exit>>>traffic>>>downlink": 2048,
	}, nil
}

func (m *mockXray) ListInboundUsers(ctx context.Context, tag string) ([]model.XrayUserInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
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

func (m *mockXray) RegisterOnReconnect(cb func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onReconnect = append(m.onReconnect, cb)
}

func (m *mockXray) AddInbound(ctx context.Context, spec *model.InboundSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inbounds[spec.Tag] = spec
	return nil
}

func (m *mockXray) RemoveInbound(ctx context.Context, tag string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.inbounds, tag)
	return nil
}

func (m *mockXray) ListInbounds(ctx context.Context) ([]model.XrayInboundInfo, error) {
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

func (m *mockXray) AddOutbound(ctx context.Context, spec *model.OutboundSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.outbounds[spec.Tag] = spec
	return nil
}

func (m *mockXray) RemoveOutbound(ctx context.Context, tag string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.outbounds, tag)
	return nil
}

func (m *mockXray) ListOutbounds(ctx context.Context) ([]model.XrayOutboundInfo, error) {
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

func (m *mockXray) AddRoutingRule(ctx context.Context, rule *model.RoutingRuleSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rules[rule.RuleTag] = rule
	return nil
}

func (m *mockXray) RemoveRoutingRule(ctx context.Context, ruleTag string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.rules, ruleTag)
	return nil
}

func (m *mockXray) ListRoutingRules(ctx context.Context) ([]model.XrayRoutingRuleInfo, error) {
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

func (m *mockXray) triggerReconnect() {
	m.mu.Lock()
	cbs := append([]func(){}, m.onReconnect...)
	m.mu.Unlock()
	for _, cb := range cbs {
		cb()
	}
}

func TestEngineReconcileFlow(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "engine-test-*")
	if err != nil {
		t.Fatalf("mkdir temp failed: %v", err)
	}
	defer os.RemoveAll(tempDir)

	statePath := filepath.Join(tempDir, "state.json")
	store, err := NewStore(statePath)
	if err != nil {
		t.Fatalf("new store failed: %v", err)
	}

	uuidStr := "uuid-12345"
	itemsToServe := []model.DeploymentItem{
		{
			DeploymentKey: model.DeploymentKey{
				CredentialID: "c1",
				EndpointID:   10,
				AgentNodeID:  "ag1",
			},
			DesiredState: "active",
			Revision:     "100",
			Endpoint: model.EndpointInfo{
				EndpointID: 10,
				InboundTag: "in-443",
				Protocol:   "vless",
			},
			Credential: model.CredentialInfo{
				CredentialID: "c1",
				Scheme:       "vless",
				Email:        "c_c1@exit",
				UUID:         &uuidStr,
			},
		},
	}

	reportCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v1/heartbeat":
			_ = json.NewEncoder(w).Encode(model.Response[model.HeartbeatResponseData]{
				Code: 0,
				Data: model.HeartbeatResponseData{
					ServerTime:      time.Now(),
					SyncIntervalSec: 15,
				},
			})
		case "/api/agent/v1/deployments":
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
				Code: 0,
				Data: model.DeploymentsResponseData{
					AgentID: "ag1",
					HasMore: false,
					Items:   itemsToServe,
				},
			})
		case "/api/agent/v1/deployments/report":
			reportCount++
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code: 0,
				Data: model.DeploymentsReportResponseData{
					Accepted: len(itemsToServe),
				},
			})
		}
	}))
	defer server.Close()

	cfg := &config.Config{
		AgentID:   "ag1",
		Hostname:  "test-host",
		StateFile: statePath,
		Noder: config.NoderConfig{
			BaseURL:         server.URL,
			Token:           "test-token",
			SyncIntervalSec: 15,
			TimeoutSec:      2,
		},
		Endpoints: []config.EndpointConfig{
			{EndpointID: 10, InboundTag: "in-443"},
		},
	}

	noderClient := client.NewNoderClient(cfg)
	mockXrayInst := newMockXray()

	engine := NewEngine(cfg, noderClient, mockXrayInst, store)

	// Step 1: Initial sync (should Add c1)
	engine.doSync(context.Background(), true)

	if mockXrayInst.upsertCalls != 1 {
		t.Errorf("expected 1 upsert call, got %d", mockXrayInst.upsertCalls)
	}
	if len(mockXrayInst.users) != 1 {
		t.Errorf("expected 1 user in xray, got %d", len(mockXrayInst.users))
	}
	if reportCount != 1 {
		t.Errorf("expected 1 report sent, got %d", reportCount)
	}

	// Verify local store state
	storedUser, found := store.GetUser("c_c1@exit")
	if !found || storedUser.AppliedState != "active" {
		t.Errorf("expected user in store to be active, got %+v", storedUser)
	}

	// Step 2: Now test Xray crash & self-healing (§8.1)
	// Wipe mock xray users simulating restart
	mockXrayInst.mu.Lock()
	mockXrayInst.users = make(map[string]*LocalUserState)
	mockXrayInst.mu.Unlock()

	// Trigger reconnect event
	engine.ReapplyAllActiveUsers()

	mockXrayInst.mu.Lock()
	userCountAfterRecovery := len(mockXrayInst.users)
	mockXrayInst.mu.Unlock()

	if userCountAfterRecovery != 1 {
		t.Errorf("expected user to be restored after xray restart, got %d", userCountAfterRecovery)
	}

	// Step 3: Transition to revoked (§6)
	itemsToServe[0].DesiredState = "revoked"
	itemsToServe[0].Revision = "101"

	engine.doSync(context.Background(), false)

	if mockXrayInst.removeCalls != 1 {
		t.Errorf("expected 1 remove call, got %d", mockXrayInst.removeCalls)
	}
	storedUser, _ = store.GetUser("c_c1@exit")
	if storedUser.AppliedState != "revoked" {
		t.Errorf("expected user in store to be revoked, got %s", storedUser.AppliedState)
	}
}

func TestEngineStartGracefulShutdown(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "engine-shutdown-*")
	if err != nil {
		t.Fatalf("mkdir temp failed: %v", err)
	}
	defer os.RemoveAll(tempDir)

	statePath := filepath.Join(tempDir, "state.json")
	store, err := NewStore(statePath)
	if err != nil {
		t.Fatalf("new store failed: %v", err)
	}

	trafficReported := make(chan struct{}, 10)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/agent/v1/heartbeat":
			_ = json.NewEncoder(w).Encode(model.Response[model.HeartbeatResponseData]{
				Code: 0,
				Data: model.HeartbeatResponseData{SyncIntervalSec: 15},
			})
		case "/api/agent/v1/config":
			_ = json.NewEncoder(w).Encode(model.Response[model.NodeConfigResponseData]{
				Code: 0,
				Data: model.NodeConfigResponseData{Revision: "cfg-1"},
			})
		case "/api/agent/v1/deployments":
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
				Code: 0,
				Data: model.DeploymentsResponseData{Items: []model.DeploymentItem{}},
			})
		case "/api/agent/v1/traffic/report":
			select {
			case trafficReported <- struct{}{}:
			default:
			}
			_ = json.NewEncoder(w).Encode(model.Response[model.TrafficReportResponseData]{Code: 0})
		case "/api/agent/v1/health/report":
			_ = json.NewEncoder(w).Encode(model.Response[model.HealthReportResponseData]{Code: 0})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	cfg := &config.Config{
		AgentID:   "agent-graceful",
		Hostname:  "test-host",
		StateFile: statePath,
		Noder: config.NoderConfig{
			BaseURL:         ts.URL,
			Token:           "token-123",
			SyncIntervalSec: 15,
			TimeoutSec:      2,
		},
		Xray: config.XrayConfig{
			GrpcAddr:         "127.0.0.1:10085",
			HealthCheckSec:   1,
			AuditIntervalSec: 10,
		},
		Traffic: config.TrafficConfig{
			Enabled:     true,
			IntervalSec: 60,
		},
		Endpoints: []config.EndpointConfig{
			{EndpointID: 10, InboundTag: "in-443"},
		},
	}

	mockXrayInst := newMockXray()
	// Pre-populate store with user so traffic mapping succeeds
	store.SetUser(&LocalUserState{
		CredentialID: "c_test",
		EndpointID:   10,
		Email:        "c_test@exit",
		AppliedState: "active",
	})

	noderClient := client.NewNoderClient(cfg)
	engine := NewEngine(cfg, noderClient, mockXrayInst, store)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		engine.Start(ctx)
		close(done)
	}()

	// Give Start time to initialize and enter loops
	time.Sleep(50 * time.Millisecond)

	// Trigger graceful shutdown
	cancel()

	select {
	case <-done:
		// Succeeded in cleanly shutting down
	case <-time.After(3 * time.Second):
		t.Fatalf("engine.Start did not terminate within timeout after cancel")
	}

	// Verify that graceful drain window flushed traffic
	select {
	case <-trafficReported:
		// Traffic report successfully flushed on shutdown!
	case <-time.After(1 * time.Second):
		t.Errorf("expected final traffic report to be flushed during graceful shutdown drain")
	}

	// Verify state file was saved to disk
	if _, err := os.Stat(statePath); err != nil {
		t.Errorf("state file was not saved on shutdown: %v", err)
	}

	// Verify loopStarted was cleared so engine can be started again
	ctx2, cancel2 := context.WithCancel(context.Background())
	cancel2()
	engine.Start(ctx2)
}

func TestEngineStartConcurrentCancellation(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "engine-concurrent-*")
	if err != nil {
		t.Fatalf("mkdir temp failed: %v", err)
	}
	defer os.RemoveAll(tempDir)

	statePath := filepath.Join(tempDir, "state.json")
	store, err := NewStore(statePath)
	if err != nil {
		t.Fatalf("new store failed: %v", err)
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		time.Sleep(10 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(model.Response[any]{Code: 0})
	}))
	defer ts.Close()

	cfg := &config.Config{
		AgentID:   "agent-race",
		Hostname:  "test-host",
		StateFile: statePath,
		Noder: config.NoderConfig{
			BaseURL:         ts.URL,
			Token:           "token-123",
			SyncIntervalSec: 15,
			TimeoutSec:      2,
		},
		Xray: config.XrayConfig{
			GrpcAddr:         "127.0.0.1:10085",
			HealthCheckSec:   1,
			AuditIntervalSec: 10,
		},
		Endpoints: []config.EndpointConfig{
			{EndpointID: 10, InboundTag: "in-443"},
		},
	}

	mockXrayInst := newMockXray()
	noderClient := client.NewNoderClient(cfg)
	engine := NewEngine(cfg, noderClient, mockXrayInst, store)

	// Run rapid start and cancel cycles
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(time.Duration(i*2) * time.Millisecond)
			cancel()
		}()
		engine.Start(ctx)
	}
}
