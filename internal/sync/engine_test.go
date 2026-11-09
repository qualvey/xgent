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

	"xray-agent/config"
	"xray-agent/internal/client"
	"xray-agent/internal/model"
)

type mockXray struct {
	mu          sync.Mutex
	healthy     bool
	users       map[string]*LocalUserState
	upsertCalls int
	removeCalls int
	onReconnect []func()
}

func newMockXray() *mockXray {
	return &mockXray{
		healthy: true,
		users:   make(map[string]*LocalUserState),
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

func (m *mockXray) RegisterOnReconnect(cb func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onReconnect = append(m.onReconnect, cb)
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
