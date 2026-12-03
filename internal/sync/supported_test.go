package sync

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/model"
)

func TestIsSupportedUserScheme(t *testing.T) {
	supported := []string{"vless", "VLESS", "vmess", "trojan", "shadowsocks"}
	for _, s := range supported {
		if !IsSupportedUserScheme(s) {
			t.Errorf("expected scheme %q to be supported", s)
		}
	}
	for _, s := range []string{"tuic", "hysteria", "hysteria2", "wireguard", "", "unknown"} {
		if IsSupportedUserScheme(s) {
			t.Errorf("expected scheme %q to be unsupported", s)
		}
	}
}

func TestIsSupportedInboundProtocol(t *testing.T) {
	for _, p := range []string{"vless", "vmess", "trojan", "shadowsocks"} {
		if !IsSupportedInboundProtocol(p) {
			t.Errorf("expected protocol %q to be supported", p)
		}
	}
	for _, p := range []string{"tuic", "hysteria", "", "dokodemo-door"} {
		if IsSupportedInboundProtocol(p) {
			t.Errorf("expected protocol %q to be unsupported", p)
		}
	}
}

// Unsupported schemes must be rejected locally without any Xray RPC,
// reporting failed with a 400-style rejected error for Noder.
func TestApplyStateRejectsTuicWithoutRPC(t *testing.T) {
	cfg := &config.Config{Noder: config.NoderConfig{BaseURL: "http://127.0.0.1:1", Token: "x", TimeoutSec: 2}}
	store, err := NewStore(t.TempDir() + "/state.json")
	if err != nil {
		t.Fatalf("new store failed: %v", err)
	}
	rpcCalls := 0
	op := &mockUserOp{
		upsertFunc: func(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) error {
			rpcCalls++
			return errors.New("must not be called for tuic")
		},
	}
	r := NewUserReconciler(cfg, client.NewNoderClient(cfg), op, store, map[int64]string{99: "tuic-01"}, nil)

	active := &LocalUserState{
		CredentialID: "tuic-cred", EndpointID: 99, InboundTag: "tuic-01",
		Scheme: "tuic", Email: "c_tuic-cred@tuic-01",
		DesiredState: "active", Revision: "1",
	}
	applied, applyErr := r.applyState(context.Background(), "tuic-01", active, false)
	if applied != "failed" || applyErr == nil {
		t.Fatalf("expected failed+error for tuic active, got %q %v", applied, applyErr)
	}
	if !strings.Contains(applyErr.Error(), "400") || !strings.Contains(strings.ToLower(applyErr.Error()), "unsupported protocol") {
		t.Fatalf("error must carry 400 reject semantics, got %v", applyErr)
	}
	if rpcCalls != 0 {
		t.Fatalf("tuic must not reach Xray RPC, calls=%d", rpcCalls)
	}

	revoked := &LocalUserState{
		CredentialID: "tuic-cred", EndpointID: 99, InboundTag: "tuic-01",
		Scheme: "tuic", Email: "c_tuic-cred@tuic-01",
		DesiredState: "revoked", Revision: "2",
	}
	applied, applyErr = r.applyState(context.Background(), "tuic-01", revoked, false)
	if applied != "revoked" || applyErr != nil {
		t.Fatalf("expected direct revoked without RPC, got %q %v", applied, applyErr)
	}
	if rpcCalls != 0 {
		t.Fatalf("tuic revoke must not reach Xray RPC, calls=%d", rpcCalls)
	}
}

type countingListMock struct {
	*loopMockXray
	listCalls []string
}

func (m *countingListMock) ListInboundUsers(ctx context.Context, tag string) ([]model.XrayUserInfo, error) {
	m.listCalls = append(m.listCalls, tag)
	return nil, errors.New("handler not found: " + tag)
}

// Audit must never query Xray for tuic-only tags: no RPC, no anomaly, healthy.
func TestAuditIgnoresTuicOnlyTag(t *testing.T) {
	dir := t.TempDir()
	cfg := testCfg("http://127.0.0.1:1", dir+"/state.json")
	store, err := NewStore(dir + "/state.json")
	if err != nil {
		t.Fatalf("new store failed: %v", err)
	}
	store.SetInbound(&InboundState{Tag: "tuic-01", Protocol: "tuic", Port: 443, AppliedState: "active"})
	store.SetUser(&LocalUserState{
		CredentialID: "tuic-cred", EndpointID: 99, InboundTag: "tuic-01",
		Scheme: "tuic", Email: "c_tuic-cred@tuic-01",
		DesiredState: "active", AppliedState: "active", Revision: "1",
	})

	mx := &countingListMock{loopMockXray: newLoopMockXray()}
	aw := NewAuditWorker(cfg, client.NewNoderClient(cfg), mx, store,
		map[int64]string{99: "tuic-01"}, nil, nil, nil)

	aw.DoAudit(context.Background())

	if len(mx.listCalls) != 0 {
		t.Fatalf("audit must not query Xray for tuic tags, calls=%v", mx.listCalls)
	}
	statuses := store.GetAllAuditStatus()
	if st, ok := statuses[string(model.AuditDimUser)]; ok && st.Status != "healthy" {
		t.Fatalf("user dimension must stay healthy when only tuic present, got %+v", st)
	}
}
