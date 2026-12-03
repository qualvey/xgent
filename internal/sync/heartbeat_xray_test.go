package sync

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/model"
)

var errProbeFail = errors.New("mock xray api probe failure")

// probeMockXray 支持注入 Probe 错误，验证心跳存活字段逻辑。
type probeMockXray struct {
	*loopMockXray
	probeErr error
}

func (m *probeMockXray) Probe(ctx context.Context) error { return m.probeErr }

func TestHeartbeatIncludesXrayRunning(t *testing.T) {
	cases := []struct {
		name       string
		healthy    bool
		probeErr   error
		wantRun    bool
		wantStatus string
	}{
		{name: "healthy+probe ok", healthy: true, probeErr: nil, wantRun: true, wantStatus: "healthy"},
		{name: "unhealthy short-circuit", healthy: false, probeErr: nil, wantRun: false, wantStatus: "down"},
		{name: "healthy but probe fails", healthy: true, probeErr: errProbeFail, wantRun: false, wantStatus: "down"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, _ := os.MkdirTemp("", "hb-xray-*")
			defer os.RemoveAll(dir)
			statePath := filepath.Join(dir, "state.json")

			var got model.HeartbeatRequest
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/agent/v1/heartbeat" {
					http.NotFound(w, r)
					return
				}
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
					t.Errorf("decode heartbeat failed: %v", err)
				}
				_ = json.NewEncoder(w).Encode(model.Response[model.HeartbeatResponseData]{
					Code: 0, Data: model.HeartbeatResponseData{ServerTime: time.Now(), SyncIntervalSec: 15},
				})
			}))
			defer srv.Close()

			cfg := &config.Config{
				AgentID: "ag_test", Hostname: "line-hk-01", StateFile: statePath,
				Noder:     config.NoderConfig{BaseURL: srv.URL, Token: "tok", SyncIntervalSec: 15, TimeoutSec: 2},
				Endpoints: []config.EndpointConfig{{EndpointID: 2, InboundTag: "in-443"}},
			}
			store, _ := NewStore(statePath)
			base := newLoopMockXray()
			base.healthy = tc.healthy
			mx := &probeMockXray{loopMockXray: base, probeErr: tc.probeErr}
			eng := NewEngine(cfg, client.NewNoderClient(cfg), mx, store)

			eng.sendHeartbeat(context.Background())

			if got.XrayRunning != tc.wantRun {
				t.Fatalf("xray_running = %v, want %v (payload %+v)", got.XrayRunning, tc.wantRun, got)
			}
			if got.XrayStatus != tc.wantStatus {
				t.Fatalf("xray_status = %q, want %q", got.XrayStatus, tc.wantStatus)
			}
			if len(got.Endpoints) != 1 || got.Endpoints[0].Ready != tc.wantRun {
				t.Fatalf("endpoints ready must follow xray_running, got %+v", got.Endpoints)
			}
		})
	}
}
