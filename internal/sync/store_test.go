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
