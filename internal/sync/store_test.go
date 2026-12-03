package sync

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStorePersistenceAndPermissions(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "store-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	stateFile := filepath.Join(tempDir, "state.json")
	store, err := NewStore(stateFile)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	u := &LocalUserState{
		CredentialID: "cred-1",
		EndpointID:   123,
		InboundTag:   "in-443",
		Scheme:       "vless",
		Email:        "c_cred_1@line-01",
		UUID:         "uuid-1234",
		DesiredState: "active",
		AppliedState: "active",
		Revision:     "1001",
	}

	store.SetUser(u)
	store.SetLastRevision("1001")

	if err := store.Save(); err != nil {
		t.Fatalf("store.Save() failed: %v", err)
	}

	// Hard requirement §4.4: 0600 file permissions
	info, err := os.Stat(stateFile)
	if err != nil {
		t.Fatalf("stat failed: %v", err)
	}
	perm := info.Mode().Perm()
	if perm != 0600 {
		t.Errorf("expected state file permissions 0600, got %o", perm)
	}

	// Reload from disk
	reloadedStore, err := NewStore(stateFile)
	if err != nil {
		t.Fatalf("failed to reload store: %v", err)
	}

	if reloadedStore.GetLastRevision() != "1001" {
		t.Errorf("expected revision 1001, got %s", reloadedStore.GetLastRevision())
	}

	loadedUser, ok := reloadedStore.GetUser("c_cred_1@line-01")
	if !ok {
		t.Fatalf("expected user c_cred_1@line-01 to exist")
	}

	if loadedUser.UUID != "uuid-1234" || loadedUser.AppliedState != "active" {
		t.Errorf("loaded user mismatch: %+v", loadedUser)
	}

	activeUsers := reloadedStore.GetAllActiveUsers()
	if len(activeUsers) != 1 {
		t.Errorf("expected 1 active user, got %d", len(activeUsers))
	}
}

func TestStoreMultiDimPersistence(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "store-multidim-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	stateFile := filepath.Join(tempDir, "state.json")
	store, err := NewStore(stateFile)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	// 1. Inbound state (with Reality & TLS metadata)
	ib := &InboundState{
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
	}
	store.SetInbound(ib)

	// 2. Outbound state (with auth & extra spec)
	ob := &OutboundState{
		Tag:           "landing-hk",
		Protocol:      "socks",
		ServerAddress: "10.0.0.2",
		ServerPort:    1080,
		Username:      "user1",
		Password:      "pass1",
		AppliedState:  "active",
	}
	store.SetOutbound(ob)

	// 3. Routing state (with domains & IPs)
	rr := &RoutingRuleState{
		RuleTag:      "rule-hk",
		OutboundTag:  "landing-hk",
		InboundTags:  []string{"in-443"},
		UserEmail:    []string{"regexp:@landing-hk$"},
		Domain:       []string{"geosite:cn"},
		IP:           []string{"1.1.1.1/32"},
		AppliedState: "active",
	}
	store.SetRoutingRule(rr)
	store.SetConfigRevision("rev-cfg-999")

	// 4. Audit status
	store.SetAuditStatus("inbound", &AuditStatusRecord{
		Dimension: "inbound",
		Status:    "healthy",
	})
	store.SetAuditStatus("outbound", &AuditStatusRecord{
		Dimension: "outbound",
		Status:    "healthy",
	})

	if err := store.Save(); err != nil {
		t.Fatalf("save failed: %v", err)
	}

	// Reload from disk
	reloaded, err := NewStore(stateFile)
	if err != nil {
		t.Fatalf("reload failed: %v", err)
	}

	loadedIb, ok := reloaded.GetInbound("in-443")
	if !ok || loadedIb.Port != 443 || loadedIb.Protocol != "vless" || loadedIb.PrivateKey != "priv_key_456" || loadedIb.Dest != "cdn.jsdelivr.net:443" {
		t.Fatalf("loaded inbound mismatch: %+v", loadedIb)
	}

	loadedOb, ok := reloaded.GetOutbound("landing-hk")
	if !ok || loadedOb.ServerPort != 1080 || loadedOb.Protocol != "socks" || loadedOb.Username != "user1" || loadedOb.Password != "pass1" {
		t.Fatalf("loaded outbound mismatch: %+v", loadedOb)
	}

	loadedRr, ok := reloaded.GetRoutingRule("rule-hk")
	if !ok || loadedRr.OutboundTag != "landing-hk" || len(loadedRr.Domain) != 1 || len(loadedRr.IP) != 1 {
		t.Fatalf("loaded routing rule mismatch: %+v", loadedRr)
	}

	if reloaded.GetConfigRevision() != "rev-cfg-999" {
		t.Fatalf("expected config revision rev-cfg-999, got %s", reloaded.GetConfigRevision())
	}

	loadedAudit, ok := reloaded.GetAuditStatus("inbound")
	if !ok || loadedAudit.Status != "healthy" {
		t.Fatalf("loaded audit status mismatch: %+v", loadedAudit)
	}

	// Test removal
	reloaded.RemoveInbound("in-443")
	if _, ok := reloaded.GetInbound("in-443"); ok {
		t.Fatalf("inbound should have been removed")
	}

	reloaded.RemoveOutbound("landing-hk")
	if _, ok := reloaded.GetOutbound("landing-hk"); ok {
		t.Fatalf("outbound should have been removed")
	}

	reloaded.RemoveRoutingRule("rule-hk")
	if _, ok := reloaded.GetRoutingRule("rule-hk"); ok {
		t.Fatalf("routing rule should have been removed")
	}
}

func TestStoreDefensiveCopying(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "store-copy-*")
	if err != nil {
		t.Fatalf("mkdir temp failed: %v", err)
	}
	defer os.RemoveAll(tempDir)

	stateFile := filepath.Join(tempDir, "state.json")
	store, err := NewStore(stateFile)
	if err != nil {
		t.Fatalf("new store failed: %v", err)
	}

	u := &LocalUserState{
		CredentialID: "c1",
		EndpointID:   1,
		Email:        "user@test",
		AppliedState: "active",
	}
	store.SetUser(u)
	u.AppliedState = "tampered"

	storedUser, ok := store.GetUser("user@test")
	if !ok || storedUser.AppliedState != "active" {
		t.Errorf("expected stored user AppliedState 'active', got %q", storedUser.AppliedState)
	}

	ib := &InboundState{
		Tag:          "in-1",
		Port:         80,
		AppliedState: "active",
	}
	store.SetInbound(ib)
	ib.Port = 9999

	storedIb, ok := store.GetInbound("in-1")
	if !ok || storedIb.Port != 80 {
		t.Errorf("expected stored inbound Port 80, got %d", storedIb.Port)
	}

	ob := &OutboundState{
		Tag:          "out-1",
		ServerPort:   1080,
		AppliedState: "active",
	}
	store.SetOutbound(ob)
	ob.ServerPort = 9999

	storedOb, ok := store.GetOutbound("out-1")
	if !ok || storedOb.ServerPort != 1080 {
		t.Errorf("expected stored outbound ServerPort 1080, got %d", storedOb.ServerPort)
	}

	r := &RoutingRuleState{
		RuleTag:      "r-1",
		OutboundTag:  "out-1",
		AppliedState: "active",
	}
	store.SetRoutingRule(r)
	r.OutboundTag = "tampered"

	storedR, ok := store.GetRoutingRule("r-1")
	if !ok || storedR.OutboundTag != "out-1" {
		t.Errorf("expected stored routing rule OutboundTag 'out-1', got %q", storedR.OutboundTag)
	}

	rec := &AuditStatusRecord{
		Dimension: "user",
		Status:    "healthy",
	}
	store.SetAuditStatus("user", rec)
	rec.Status = "tampered"

	storedRec, ok := store.GetAuditStatus("user")
	if !ok || storedRec.Status != "healthy" {
		t.Errorf("expected stored audit status 'healthy', got %q", storedRec.Status)
	}
}
