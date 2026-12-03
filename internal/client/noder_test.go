package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/model"
)

func TestNoderClientHeartbeat(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agent/v1/heartbeat" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("X-Agent-Token") != "valid-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(model.Response[any]{
				Code:    401,
				Message: "invalid agent token",
				Error:   "ERR_UNAUTHORIZED",
			})
			return
		}

		var req model.HeartbeatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode error: %v", err)
		}

		if req.AgentVersion != "1.0.0" {
			t.Errorf("unexpected version: %s", req.AgentVersion)
		}

		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(model.Response[model.HeartbeatResponseData]{
			Code:    0,
			Message: "success",
			Data: model.HeartbeatResponseData{
				ServerTime:      time.Now(),
				SyncIntervalSec: 25,
			},
		})
	}))
	defer server.Close()

	cfg := &config.Config{
		Noder: config.NoderConfig{
			BaseURL:         server.URL,
			Token:           "valid-token",
			SyncIntervalSec: 15,
			TimeoutSec:      2,
		},
	}
	c := NewNoderClient(cfg)

	data, err := c.Heartbeat(context.Background(), &model.HeartbeatRequest{
		AgentVersion: "1.0.0",
		Capabilities: []string{"xray.vless"},
	})
	if err != nil {
		t.Fatalf("Heartbeat failed: %v", err)
	}
	if data.SyncIntervalSec != 25 {
		t.Errorf("expected SyncIntervalSec 25, got %d", data.SyncIntervalSec)
	}

	// Test 401 Unauthorized
	cfg.Noder.Token = "bad-token"
	cBad := NewNoderClient(cfg)
	_, err = cBad.Heartbeat(context.Background(), &model.HeartbeatRequest{})
	if err == nil {
		t.Fatalf("expected error for bad token")
	}
}

func TestNoderClientGetDeploymentsAndReport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v1/deployments":
			sinceRev := r.URL.Query().Get("since_revision")
			if sinceRev != "100" {
				t.Errorf("expected since_revision 100, got %s", sinceRev)
			}

			uuidStr := "uuid-abc-123"
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsResponseData]{
				Code:    0,
				Message: "success",
				Data: model.DeploymentsResponseData{
					AgentID:     "ag_test",
					GeneratedAt: time.Now(),
					HasMore:     false,
					Items: []model.DeploymentItem{
						{
							DeploymentKey: model.DeploymentKey{
								CredentialID: "cred-01",
								EndpointID:   123,
								AgentNodeID:  "ag_test",
							},
							DesiredState: "active",
							Revision:     "101",
							Endpoint: model.EndpointInfo{
								EndpointID: 123,
								InboundTag: "in-443",
								Protocol:   "vless",
							},
							Credential: model.CredentialInfo{
								CredentialID: "cred-01",
								Scheme:       "vless",
								Email:        "c_cred-01@line-01",
								UUID:         &uuidStr,
							},
						},
					},
				},
			})

		case "/api/agent/v1/deployments/report":
			var req model.DeploymentsReportRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("report decode failed: %v", err)
			}
			if len(req.Items) != 1 || req.Items[0].AppliedState != "active" {
				t.Errorf("unexpected report items: %+v", req.Items)
			}

			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code:    0,
				Message: "success",
				Data: model.DeploymentsReportResponseData{
					Accepted: 1,
					Conflicts: []model.ConflictItem{
						{
							CredentialID:    "cred-old",
							Reason:          "stale_revision",
							CurrentRevision: "105",
						},
					},
				},
			})

		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	cfg := &config.Config{
		Noder: config.NoderConfig{
			BaseURL:    server.URL,
			Token:      "valid-token",
			TimeoutSec: 2,
		},
	}
	c := NewNoderClient(cfg)

	since := "100"
	deployments, err := c.GetDeployments(context.Background(), nil, &since, 500, nil)
	if err != nil {
		t.Fatalf("GetDeployments failed: %v", err)
	}
	if len(deployments.Items) != 1 || deployments.Items[0].DesiredState != "active" {
		t.Fatalf("unexpected deployments data: %+v", deployments)
	}

	reportResp, err := c.ReportDeployments(context.Background(), []model.DeploymentReportItem{
		{
			CredentialID: "cred-01",
			EndpointID:   123,
			AppliedState: "active",
			Revision:     "101",
			AppliedAt:    time.Now(),
			XrayUserKey:  "c_cred-01@line-01",
		},
	})
	if err != nil {
		t.Fatalf("ReportDeployments failed: %v", err)
	}
	if reportResp.Accepted != 1 || len(reportResp.Conflicts) != 1 {
		t.Errorf("unexpected report response: %+v", reportResp)
	}
}

func TestNoderClientSyncState(t *testing.T) {
	var gotReqID, gotToken string
	var gotReq model.StateSyncRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agent/v1/state/sync" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		gotReqID = r.Header.Get("X-Request-ID")
		gotToken = r.Header.Get("X-Agent-Token")
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode failed: %v", err)
		}
		next := 30
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(model.Response[model.StateSyncResponseData]{
			Code: 0, Message: "success",
			Data: model.StateSyncResponseData{
				ServerTime:  time.Now(),
				NextSyncSec: &next,
				Drift: []model.StateSyncDriftItem{
					{CredentialID: "c1", EndpointID: 10, Reason: "missing", CurrentRevision: "102"},
				},
			},
		})
	}))
	defer server.Close()

	cfg := &config.Config{Noder: config.NoderConfig{BaseURL: server.URL, Token: "tok123", TimeoutSec: 2}}
	c := NewNoderClient(cfg)
	resp, err := c.SyncState(context.Background(), &model.StateSyncRequest{
		LastRevision: "101",
		Present: []model.StateSyncPresentItem{
			{CredentialID: "c0", EndpointID: 10, Revision: "100", AppliedState: "active", XrayUserKey: "c_c0@exit"},
		},
	})
	if err != nil {
		t.Fatalf("SyncState failed: %v", err)
	}
	if len(gotReq.Present) != 1 || gotReq.LastRevision != "101" {
		t.Fatalf("bad request echoed: %+v", gotReq)
	}
	if len(gotReqID) < 4 || gotReqID[:4] != "req_" {
		t.Fatalf("X-Request-ID must start with req_, got %q", gotReqID)
	}
	if gotToken != "tok123" {
		t.Fatalf("token not forwarded")
	}
	if len(resp.Drift) != 1 || resp.Drift[0].Reason != "missing" {
		t.Fatalf("bad drift: %+v", resp)
	}
	if resp.NextSyncSec == nil || *resp.NextSyncSec != 30 {
		t.Fatalf("bad next_sync_sec: %+v", resp)
	}

	// 401 映射为 APIError
	srv401 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(model.Response[any]{Code: 401, Message: "invalid agent token", Error: "ERR_UNAUTHORIZED"})
	}))
	defer srv401.Close()
	cfg401 := &config.Config{Noder: config.NoderConfig{BaseURL: srv401.URL, Token: "bad", TimeoutSec: 2}}
	_, err = NewNoderClient(cfg401).SyncState(context.Background(), &model.StateSyncRequest{})
	if !IsUnauthorized(err) {
		t.Fatalf("expected unauthorized, got %v", err)
	}
}

func TestNoderClientFetchNodeConfigAndReportHealth(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agent/v1/config":
			if r.Header.Get("X-Agent-Token") != "valid-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(model.Response[model.NodeConfigResponseData]{
				Code:    0,
				Message: "success",
				Data: model.NodeConfigResponseData{
					Revision: "2001",
					Inbounds: []model.InboundSpec{
						{Tag: "in-443", Protocol: "vless", Port: 443},
					},
					Outbounds: []model.OutboundSpec{
						{Tag: "direct", Protocol: "freedom"},
					},
					Routing: model.RoutingConfigSpec{
						DomainStrategy: "AsIs",
						Rules: []model.RoutingRuleSpec{
							{RuleTag: "direct-all", OutboundTag: "direct"},
						},
					},
				},
			})

		case "/api/agent/v1/health/report":
			if r.Header.Get("X-Agent-Token") != "valid-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var req model.HealthReportRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("health report decode failed: %v", err)
			}
			if req.OverallStatus != "healthy" {
				t.Errorf("expected overall_status healthy, got %s", req.OverallStatus)
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(model.Response[model.HealthReportResponseData]{
				Code:    0,
				Message: "success",
				Data: model.HealthReportResponseData{
					Accepted: true,
				},
			})

		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	cfg := &config.Config{
		Noder: config.NoderConfig{
			BaseURL:    server.URL,
			Token:      "valid-token",
			TimeoutSec: 2,
		},
	}
	c := NewNoderClient(cfg)

	nodeCfg, err := c.FetchNodeConfig(context.Background())
	if err != nil {
		t.Fatalf("FetchNodeConfig failed: %v", err)
	}
	if nodeCfg.Revision != "2001" || len(nodeCfg.Inbounds) != 1 || len(nodeCfg.Outbounds) != 1 {
		t.Errorf("unexpected nodeCfg data: %+v", nodeCfg)
	}

	healthResp, err := c.ReportHealth(context.Background(), &model.HealthReportRequest{
		AgentVersion:  "1.0.0",
		OverallStatus: "healthy",
		Dimensions: map[string]string{
			"inbound":  "healthy",
			"user":     "healthy",
			"outbound": "healthy",
			"routing":  "healthy",
		},
	})
	if err != nil {
		t.Fatalf("ReportHealth failed: %v", err)
	}
	if !healthResp.Accepted {
		t.Errorf("expected Accepted true, got false")
	}
}
