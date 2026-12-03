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

// auditReportRecorder 记录 deployments/report 上报
type auditReportRecorder struct {
	mu    sync.Mutex
	calls int
	items []model.DeploymentReportItem
}

func (r *auditReportRecorder) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/agent/v1/health/report":
			_ = json.NewEncoder(w).Encode(model.Response[model.HealthReportResponseData]{
				Code: 0, Data: model.HealthReportResponseData{Accepted: true},
			})
		case "/api/agent/v1/deployments/report":
			var body model.DeploymentsReportRequest
			_ = json.NewDecoder(req.Body).Decode(&body)
			r.mu.Lock()
			r.calls++
			r.items = append(r.items, body.Items...)
			r.mu.Unlock()
			_ = json.NewEncoder(w).Encode(model.Response[model.DeploymentsReportResponseData]{
				Code: 0, Data: model.DeploymentsReportResponseData{Accepted: len(body.Items)},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func (r *auditReportRecorder) snapshot() (int, []model.DeploymentReportItem) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls, append([]model.DeploymentReportItem{}, r.items...)
}

func newAuditEngine(t *testing.T, rec *auditReportRecorder, mx *loopMockXray) (*Engine, *Store, func()) {
	t.Helper()
	dir, err := os.MkdirTemp("", "audit-test-*")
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

func putActiveUser(store *Store, cred, rev string) *LocalUserState {
	item := mkItem(cred, rev, "active")
	u := ItemToLocalState(&item)
	u.InboundTag = "in-443"
	u.AppliedState = "active"
	store.SetUser(u)
	return u
}

// 缺失用户：自愈重建 + 上报 active；恢复后第二轮不再上报
func TestAuditMissingUserHealsAndReports(t *testing.T) {
	rec := &auditReportRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newAuditEngine(t, rec, mx)
	defer cleanup()

	putActiveUser(store, "c1", "100")

	eng.doAudit(context.Background())

	mx.mu.Lock()
	_, ok := mx.users["c_c1@exit"]
	n := mx.upsertCalls
	mx.mu.Unlock()
	if !ok || n != 1 {
		t.Fatalf("missing user should be rehealed via upsert, ok=%v calls=%d", ok, n)
	}
	calls, items := rec.snapshot()
	if calls != 1 || len(items) != 1 || items[0].AppliedState != "active" {
		t.Fatalf("expected 1 active report, got calls=%d items=%+v", calls, items)
	}

	// 第二轮已收敛：无新增上报
	eng.doAudit(context.Background())
	if calls2, _ := rec.snapshot(); calls2 != 1 {
		t.Fatalf("converged audit must not re-report, calls=%d", calls2)
	}
}

// 失配用户（uuid 变更）：强制重建 + 上报
func TestAuditMismatchTriggersRecreate(t *testing.T) {
	rec := &auditReportRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newAuditEngine(t, rec, mx)
	defer cleanup()

	putActiveUser(store, "c1", "100")
	// Xray 侧残留旧 uuid
	mx.users["c_c1@exit"] = &LocalUserState{
		CredentialID: "c1", EndpointID: 10, InboundTag: "in-443",
		Scheme: "vless", Email: "c_c1@exit", UUID: "uuid-stale",
		Flow: "xtls-rprx-vision", AppliedState: "active", Revision: "100",
	}

	eng.doAudit(context.Background())

	mx.mu.Lock()
	cur := mx.users["c_c1@exit"]
	mx.mu.Unlock()
	if cur.UUID != "uuid-c1" {
		t.Fatalf("mismatch user should be recreated with expected uuid, got %s", cur.UUID)
	}
	_, items := rec.snapshot()
	if len(items) != 1 || items[0].AppliedState != "active" {
		t.Fatalf("expected 1 active report after recreate, got %+v", items)
	}
}

// 多余用户（本地 revoked 但 Xray 仍在）：移除 + 按原语义上报
func TestAuditExtraKnownUserRemovedAndReported(t *testing.T) {
	rec := &auditReportRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newAuditEngine(t, rec, mx)
	defer cleanup()

	item := mkItem("c2", "90", "revoked")
	u := ItemToLocalState(&item)
	u.InboundTag = "in-443"
	u.AppliedState = "revoked"
	store.SetUser(u)
	mx.users["c_c2@exit"] = &LocalUserState{
		CredentialID: "c2", EndpointID: 10, InboundTag: "in-443",
		Scheme: "vless", Email: "c_c2@exit", UUID: "uuid-c2", AppliedState: "active",
	}

	eng.doAudit(context.Background())

	mx.mu.Lock()
	_, stillThere := mx.users["c_c2@exit"]
	removes := mx.removeCalls
	mx.mu.Unlock()
	if stillThere || removes != 1 {
		t.Fatalf("extra user should be removed, stillThere=%v removes=%d", stillThere, removes)
	}
	_, items := rec.snapshot()
	if len(items) != 1 || items[0].AppliedState != "revoked" {
		t.Fatalf("expected 1 revoked report, got %+v", items)
	}
}

// 本地未知的 c_ 用户：直接移除但不上报（无 credential 映射）；非 c_ 静态用户不碰
func TestAuditExtraUnknownAndForeign(t *testing.T) {
	rec := &auditReportRecorder{}
	mx := newLoopMockXray()
	eng, _, cleanup := newAuditEngine(t, rec, mx)
	defer cleanup()

	mx.users["c_ghost@exit"] = &LocalUserState{
		CredentialID: "ghost", EndpointID: 10, InboundTag: "in-443",
		Scheme: "vless", Email: "c_ghost@exit", UUID: "uuid-g", AppliedState: "active",
	}
	mx.users["admin@corp.com"] = &LocalUserState{
		CredentialID: "admin", EndpointID: 10, InboundTag: "in-443",
		Scheme: "vless", Email: "admin@corp.com", UUID: "uuid-a", AppliedState: "active",
	}

	eng.doAudit(context.Background())

	mx.mu.Lock()
	_, ghostGone := mx.users["c_ghost@exit"]
	_, foreignKept := mx.users["admin@corp.com"]
	mx.mu.Unlock()
	if ghostGone {
		t.Fatalf("unknown c_ user should be removed from xray")
	}
	if !foreignKept {
		t.Fatalf("foreign static user must not be touched")
	}
	if calls, _ := rec.snapshot(); calls != 0 {
		t.Fatalf("unknown extra has no credential mapping, must not report, calls=%d", calls)
	}
}

// 自愈持续失败：上报一次 failed，后续同指纹不再重复上报（风暴抑制）
func TestAuditPersistentFailureReportsOnce(t *testing.T) {
	rec := &auditReportRecorder{}
	mx := newLoopMockXray()
	mx.failUpsert = 100
	eng, store, cleanup := newAuditEngine(t, rec, mx)
	defer cleanup()

	putActiveUser(store, "c1", "100")

	eng.doAudit(context.Background())
	calls, items := rec.snapshot()
	if calls != 1 || len(items) != 1 || items[0].AppliedState != "failed" || items[0].Error == nil {
		t.Fatalf("expected 1 failed report with error, got calls=%d items=%+v", calls, items)
	}
	stored, _ := store.GetUser("c_c1@exit")
	if stored.AppliedState != "failed" || stored.LastError == "" {
		t.Fatalf("failed reheal must mark store failed with last_error, got %+v", stored)
	}

	// 第二轮：failed 用户跳过巡检，不再上报
	eng.doAudit(context.Background())
	if calls2, _ := rec.snapshot(); calls2 != 1 {
		t.Fatalf("persistent failure must not re-report every round, calls=%d", calls2)
	}
}

// Xray 不健康或拉取失败：跳过，不改 store、不上报
func TestAuditSkipsWhenUnhealthyOrListFails(t *testing.T) {
	rec := &auditReportRecorder{}
	mx := newLoopMockXray()
	eng, store, cleanup := newAuditEngine(t, rec, mx)
	defer cleanup()

	putActiveUser(store, "c1", "100")

	mx.mu.Lock()
	mx.healthy = false
	mx.mu.Unlock()
	eng.doAudit(context.Background())
	if calls, _ := rec.snapshot(); calls != 0 {
		t.Fatalf("unhealthy xray must skip audit without reporting")
	}

	mx.mu.Lock()
	mx.healthy = true
	mx.mu.Unlock()
	mx.listErr = fmt.Errorf("grpc unavailable")
	eng.doAudit(context.Background())
	if calls, _ := rec.snapshot(); calls != 0 {
		t.Fatalf("list failure must skip without reporting")
	}
	stored, _ := store.GetUser("c_c1@exit")
	if stored.AppliedState != "active" {
		t.Fatalf("list failure must not mutate store, got %s", stored.AppliedState)
	}
}

func TestCredentialMismatchFields(t *testing.T) {
	exp := &LocalUserState{Scheme: "vless", UUID: "u1", Flow: "xtls-rprx-vision"}
	cases := []struct {
		name   string
		actual model.XrayUserInfo
		want   bool
		field  string
	}{
		{"equal", model.XrayUserInfo{Scheme: "vless", UUID: "u1", Flow: "xtls-rprx-vision"}, false, ""},
		{"uuid", model.XrayUserInfo{Scheme: "vless", UUID: "u2", Flow: "xtls-rprx-vision"}, true, "uuid"},
		{"flow", model.XrayUserInfo{Scheme: "vless", UUID: "u1", Flow: ""}, true, "flow"},
		{"scheme", model.XrayUserInfo{Scheme: "trojan", Password: "u1"}, true, "scheme"},
		{"unknown", model.XrayUserInfo{Scheme: "unknown"}, true, "scheme"},
	}
	for _, tc := range cases {
		if got, field := credentialMismatch(exp, &tc.actual); got != tc.want || field != tc.field {
			t.Errorf("%s: got (%v,%q) want (%v,%q)", tc.name, got, field, tc.want, tc.field)
		}
	}

	// SS cipher 回退：空 == 默认 CHACHA20；大小写/连字符归一
	ssExp := &LocalUserState{Scheme: "shadowsocks", Password: "p", Cipher: ""}
	if got, _ := credentialMismatch(ssExp, &model.XrayUserInfo{Scheme: "shadowsocks", Password: "p", Cipher: "CHACHA20_POLY1305"}); got {
		t.Errorf("empty cipher must equal default CHACHA20_POLY1305")
	}
	ssExp2 := &LocalUserState{Scheme: "shadowsocks", Password: "p", Cipher: "aes-256-gcm"}
	if got, _ := credentialMismatch(ssExp2, &model.XrayUserInfo{Scheme: "shadowsocks", Password: "p", Cipher: "AES_256_GCM"}); got {
		t.Errorf("cipher normalization broken")
	}
	if got, field := credentialMismatch(ssExp2, &model.XrayUserInfo{Scheme: "shadowsocks", Password: "p", Cipher: "CHACHA20_POLY1305"}); !got || field != "cipher" {
		t.Errorf("cipher mismatch should be detected, got (%v,%q)", got, field)
	}
}

func TestAuditFingerprintStable(t *testing.T) {
	a := []auditAnomaly{
		{kind: auditMissing, tag: "in-443", expected: &LocalUserState{Email: "c_b@x"}, detail: "absent in xray"},
		{kind: auditExtra, tag: "in-443", actual: &model.XrayUserInfo{Email: "c_a@x"}, detail: "unknown to agent"},
	}
	b := []auditAnomaly{a[1], a[0]}
	if auditFingerprint(a) != auditFingerprint(b) {
		t.Fatalf("fingerprint must be order-independent")
	}
	if auditFingerprint(nil) != "" {
		t.Fatalf("empty anomalies must fingerprint to empty string")
	}
}
