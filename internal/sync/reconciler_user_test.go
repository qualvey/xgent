package sync

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/model"
)

func TestComputeUserDiff_TableDriven(t *testing.T) {
	uuid1 := "uuid-1111"
	uuid2 := "uuid-2222"
	pwd1 := "pwd-1111"
	flowVision := "xtls-rprx-vision"

	endpointMap := map[int64]string{
		10: "in-443",
		20: "in-8443",
	}

	tests := []struct {
		name               string
		items              []model.DeploymentItem
		existingUsers      map[string]*LocalUserState
		currentMaxRevision string
		fullSnapshot       bool
		expectedActions    int
		checkActions       func(t *testing.T, res UserDiffResult)
	}{
		{
			name: "Brand new active user",
			items: []model.DeploymentItem{
				{
					DeploymentKey: model.DeploymentKey{CredentialID: "c1", EndpointID: 10},
					DesiredState:  "active",
					Revision:      "100",
					Endpoint:      model.EndpointInfo{EndpointID: 10, InboundTag: "in-443"},
					Credential:    model.CredentialInfo{CredentialID: "c1", Scheme: "vless", Email: "c_c1@in-443", UUID: &uuid1},
				},
			},
			existingUsers:      map[string]*LocalUserState{},
			currentMaxRevision: "0",
			fullSnapshot:       false,
			expectedActions:    1,
			checkActions: func(t *testing.T, res UserDiffResult) {
				if res.MaxRevision != "100" {
					t.Fatalf("expected maxRevision 100, got %s", res.MaxRevision)
				}
				act := res.Actions[0]
				if act.ForceRecreate {
					t.Errorf("new user should not force recreate")
				}
				if act.User.Email != "c_c1@in-443" || act.InboundTag != "in-443" {
					t.Errorf("unexpected user: %+v", act.User)
				}
			},
		},
		{
			name: "Existing user unchanged produces no actions",
			items: []model.DeploymentItem{
				{
					DeploymentKey: model.DeploymentKey{CredentialID: "c1", EndpointID: 10},
					DesiredState:  "active",
					Revision:      "100",
					Endpoint:      model.EndpointInfo{EndpointID: 10, InboundTag: "in-443"},
					Credential:    model.CredentialInfo{CredentialID: "c1", Scheme: "vless", Email: "c_c1@in-443", UUID: &uuid1},
				},
			},
			existingUsers: map[string]*LocalUserState{
				"c_c1@in-443": {
					CredentialID: "c1",
					EndpointID:   10,
					InboundTag:   "in-443",
					Scheme:       "vless",
					Email:        "c_c1@in-443",
					UUID:         uuid1,
					DesiredState: "active",
					AppliedState: "active",
					Revision:     "100",
				},
			},
			currentMaxRevision: "100",
			fullSnapshot:       false,
			expectedActions:    0,
			checkActions:       nil,
		},
		{
			name: "Credential modification triggers forceRecreate",
			items: []model.DeploymentItem{
				{
					DeploymentKey: model.DeploymentKey{CredentialID: "c1", EndpointID: 10},
					DesiredState:  "active",
					Revision:      "101",
					Endpoint:      model.EndpointInfo{EndpointID: 10, InboundTag: "in-443"},
					Credential:    model.CredentialInfo{CredentialID: "c1", Scheme: "vless", Email: "c_c1@in-443", UUID: &uuid2, Flow: &flowVision},
				},
			},
			existingUsers: map[string]*LocalUserState{
				"c_c1@in-443": {
					CredentialID: "c1",
					EndpointID:   10,
					InboundTag:   "in-443",
					Scheme:       "vless",
					Email:        "c_c1@in-443",
					UUID:         uuid1,
					DesiredState: "active",
					AppliedState: "active",
					Revision:     "100",
				},
			},
			currentMaxRevision: "100",
			fullSnapshot:       false,
			expectedActions:    1,
			checkActions: func(t *testing.T, res UserDiffResult) {
				act := res.Actions[0]
				if !act.ForceRecreate {
					t.Errorf("credential change must set ForceRecreate = true")
				}
				if act.User.UUID != uuid2 || act.User.Flow != flowVision {
					t.Errorf("updated fields not captured: %+v", act.User)
				}
			},
		},
		{
			name: "Transition from active to revoked",
			items: []model.DeploymentItem{
				{
					DeploymentKey: model.DeploymentKey{CredentialID: "c1", EndpointID: 10},
					DesiredState:  "revoked",
					Revision:      "102",
					Endpoint:      model.EndpointInfo{EndpointID: 10, InboundTag: "in-443"},
					Credential:    model.CredentialInfo{CredentialID: "c1", Scheme: "vless", Email: "c_c1@in-443", UUID: &uuid1},
				},
			},
			existingUsers: map[string]*LocalUserState{
				"c_c1@in-443": {
					CredentialID: "c1",
					EndpointID:   10,
					InboundTag:   "in-443",
					Scheme:       "vless",
					Email:        "c_c1@in-443",
					UUID:         uuid1,
					DesiredState: "active",
					AppliedState: "active",
					Revision:     "100",
				},
			},
			currentMaxRevision: "100",
			fullSnapshot:       false,
			expectedActions:    1,
			checkActions: func(t *testing.T, res UserDiffResult) {
				act := res.Actions[0]
				if act.ForceRecreate {
					t.Errorf("revocation must not force recreate")
				}
				if act.User.DesiredState != "revoked" {
					t.Errorf("expected desiredState revoked, got %s", act.User.DesiredState)
				}
			},
		},
		{
			name:  "Full snapshot orphan cleanup",
			items: []model.DeploymentItem{}, // Server returns empty list for full snapshot
			existingUsers: map[string]*LocalUserState{
				"c_orphan@in-443": {
					CredentialID: "c_orphan",
					EndpointID:   10,
					InboundTag:   "in-443",
					Scheme:       "vless",
					Email:        "c_orphan@in-443",
					UUID:         uuid1,
					DesiredState: "active",
					AppliedState: "active",
					Revision:     "50",
				},
				"c_already_revoked@in-443": {
					CredentialID: "c_already_revoked",
					EndpointID:   10,
					InboundTag:   "in-443",
					Scheme:       "trojan",
					Email:        "c_already_revoked@in-443",
					Password:     pwd1,
					DesiredState: "revoked",
					AppliedState: "revoked",
					Revision:     "40",
				},
			},
			currentMaxRevision: "50",
			fullSnapshot:       true,
			expectedActions:    1, // Only active orphan should be removed; already revoked is skipped
			checkActions: func(t *testing.T, res UserDiffResult) {
				act := res.Actions[0]
				if !act.IsOrphan {
					t.Errorf("expected IsOrphan = true")
				}
				if act.User.Email != "c_orphan@in-443" {
					t.Errorf("expected c_orphan@in-443, got %s", act.User.Email)
				}
				if act.User.DesiredState != "revoked" {
					t.Errorf("orphan desired state must be revoked")
				}
			},
		},
		{
			name: "Fallback email generation when email is empty",
			items: []model.DeploymentItem{
				{
					DeploymentKey: model.DeploymentKey{CredentialID: "cred-xyz", EndpointID: 20},
					DesiredState:  "active",
					Revision:      "200",
					Endpoint:      model.EndpointInfo{EndpointID: 20, InboundTag: "in-8443"},
					Credential:    model.CredentialInfo{CredentialID: "cred-xyz", Scheme: "trojan", Email: "", Password: &pwd1},
				},
			},
			existingUsers:      map[string]*LocalUserState{},
			currentMaxRevision: "100",
			fullSnapshot:       false,
			expectedActions:    1,
			checkActions: func(t *testing.T, res UserDiffResult) {
				act := res.Actions[0]
				expectedEmail := "c_cred-xyz@in-8443"
				if act.User.Email != expectedEmail {
					t.Errorf("expected generated email %q, got %q", expectedEmail, act.User.Email)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res := ComputeUserDiff(tc.items, tc.existingUsers, endpointMap, tc.currentMaxRevision, tc.fullSnapshot)
			if len(res.Actions) != tc.expectedActions {
				t.Fatalf("expected %d actions, got %d", tc.expectedActions, len(res.Actions))
			}
			if tc.checkActions != nil {
				tc.checkActions(t, res)
			}
		})
	}
}

type mockUserOp struct {
	upsertFunc func(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) error
}

func (m *mockUserOp) AddUser(ctx context.Context, inboundTag string, u *LocalUserState) error {
	return nil
}

func (m *mockUserOp) RemoveUser(ctx context.Context, inboundTag string, email string) error {
	return nil
}

func (m *mockUserOp) UpsertUser(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) error {
	if m.upsertFunc != nil {
		return m.upsertFunc(ctx, inboundTag, u, forceRecreate)
	}
	return nil
}

func (m *mockUserOp) ListInboundUsers(ctx context.Context, tag string) ([]model.XrayUserInfo, error) {
	return nil, nil
}

func TestUserReconcilerSyncDeploymentsMidwayCancellation(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "reconciler-cancel-*")
	if err != nil {
		t.Fatalf("mkdir temp failed: %v", err)
	}
	defer os.RemoveAll(tempDir)

	stateFile := filepath.Join(tempDir, "state.json")
	store, err := NewStore(stateFile)
	if err != nil {
		t.Fatalf("new store failed: %v", err)
	}
	store.SetLastRevision("5")

	uuidVal := "550e8400-e29b-41d4-a716-446655440000"
	items := []model.DeploymentItem{
		{
			DeploymentKey: model.DeploymentKey{CredentialID: "c1", EndpointID: 10},
			DesiredState:  "active",
			Revision:      "10",
			Endpoint:      model.EndpointInfo{EndpointID: 10, InboundTag: "in-443"},
			Credential:    model.CredentialInfo{CredentialID: "c1", Scheme: "vless", Email: "c_c1@in-443", UUID: &uuidVal},
		},
		{
			DeploymentKey: model.DeploymentKey{CredentialID: "c2", EndpointID: 10},
			DesiredState:  "active",
			Revision:      "20",
			Endpoint:      model.EndpointInfo{EndpointID: 10, InboundTag: "in-443"},
			Credential:    model.CredentialInfo{CredentialID: "c2", Scheme: "vless", Email: "c_c2@in-443", UUID: &uuidVal},
		},
		{
			DeploymentKey: model.DeploymentKey{CredentialID: "c3", EndpointID: 10},
			DesiredState:  "active",
			Revision:      "30",
			Endpoint:      model.EndpointInfo{EndpointID: 10, InboundTag: "in-443"},
			Credential:    model.CredentialInfo{CredentialID: "c3", Scheme: "vless", Email: "c_c3@in-443", UUID: &uuidVal},
		},
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/agent/v1/deployments" {
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
				Code: 0,
				Data: model.DeploymentsResponseData{
					Items:   items,
					HasMore: false,
				},
			})
			return
		}
		if r.URL.Path == "/api/agent/v1/deployments/report" {
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code: 0,
				Data: model.DeploymentsReportResponseData{Accepted: 1},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer ts.Close()

	cfg := &config.Config{
		AgentID:  "agent-1",
		Hostname: "test",
		Noder: config.NoderConfig{
			BaseURL:         ts.URL,
			Token:           "test-token",
			SyncIntervalSec: 15,
			TimeoutSec:      5,
		},
		Endpoints: []config.EndpointConfig{
			{EndpointID: 10, InboundTag: "in-443"},
		},
	}

	noderClient := client.NewNoderClient(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	upsertCount := 0
	op := &mockUserOp{
		upsertFunc: func(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) error {
			upsertCount++
			if upsertCount == 2 {
				// Cancel context on 2nd item
				cancel()
				return context.Canceled
			}
			return nil
		},
	}

	epMap := map[int64]string{10: "in-443"}
	rec := NewUserReconciler(cfg, noderClient, op, store, epMap, nil)

	_, syncErr := rec.SyncDeployments(ctx, false, 0)
	if syncErr == nil {
		t.Fatalf("expected error from cancelled SyncDeployments, got nil")
	}

	// Credential 1 should be active
	u1, ok := store.GetUser("c_c1@in-443")
	if !ok || u1.AppliedState != "active" {
		t.Errorf("expected c1 to be applied and active, got %+v", u1)
	}

	// Credential 2 should NOT be in store as "failed"
	u2, ok := store.GetUser("c_c2@in-443")
	if ok && u2.AppliedState == "failed" {
		t.Errorf("c2 should not be marked as failed due to cancellation: %+v", u2)
	}

	// Credential 3 should NOT have been touched
	if _, ok := store.GetUser("c_c3@in-443"); ok {
		t.Errorf("c3 should not have been touched")
	}

	// Store's LastRevision should NOT be 30
	if store.GetLastRevision() == "30" {
		t.Errorf("store last revision should not advance to 30 after cancellation, got %s", store.GetLastRevision())
	}
}
