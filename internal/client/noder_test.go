package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"xray-agent/config"
	"xray-agent/internal/model"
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
