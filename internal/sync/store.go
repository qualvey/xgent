package sync

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"xray-agent/internal/model"
)

type LocalUserState struct {
	CredentialID string    `json:"credential_id"`
	EndpointID   int64     `json:"endpoint_id"`
	InboundTag   string    `json:"inbound_tag"`
	Scheme       string    `json:"scheme"`
	Email        string    `json:"email"`
	UUID         string    `json:"uuid,omitempty"`
	Password     string    `json:"password,omitempty"`
	Flow         string    `json:"flow,omitempty"`
	Cipher       string    `json:"cipher,omitempty"`
	DesiredState string    `json:"desired_state"`
	AppliedState string    `json:"applied_state"`
	Revision     string    `json:"revision"`
	AppliedAt    time.Time `json:"applied_at"`
	LastError    string    `json:"last_error,omitempty"`
}

type StateSnapshot struct {
	AgentID      string                     `json:"agent_id"`
	LastSyncTime time.Time                  `json:"last_sync_time"`
	LastRevision string                     `json:"last_revision"`
	Users        map[string]*LocalUserState `json:"users"` // key: email
}

type Store struct {
	filePath string
	mu       sync.RWMutex
	state    StateSnapshot
}

func NewStore(filePath string) (*Store, error) {
	s := &Store{
		filePath: filePath,
		state: StateSnapshot{
			Users: make(map[string]*LocalUserState),
		},
	}

	if err := s.load(); err != nil {
		// If file doesn't exist, ignore error and start empty
		if !os.IsNotExist(err) {
			return nil, fmt.Errorf("failed to load state from %s: %w", filePath, err)
		}
	}

	return s, nil
}

func (s *Store) load() error {
	data, err := os.ReadFile(s.filePath)
	if err != nil {
		return err
	}

	var state StateSnapshot
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("corrupt state file: %w", err)
	}

	if state.Users == nil {
		state.Users = make(map[string]*LocalUserState)
	}

	s.state = state
	return nil
}

func (s *Store) Save() error {
	s.mu.RLock()
	data, err := json.MarshalIndent(s.state, "", "  ")
	s.mu.RUnlock()

	if err != nil {
		return fmt.Errorf("failed to serialize state: %w", err)
	}

	dir := filepath.Dir(s.filePath)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("failed to create state dir: %w", err)
	}

	tmpFile := fmt.Sprintf("%s.tmp.%d", s.filePath, time.Now().UnixNano())
	// Hard requirement §4.4: 0600 permissions
	if err := os.WriteFile(tmpFile, data, 0600); err != nil {
		return fmt.Errorf("failed to write tmp state file: %w", err)
	}

	if err := os.Rename(tmpFile, s.filePath); err != nil {
		_ = os.Remove(tmpFile)
		return fmt.Errorf("failed to atomic replace state file: %w", err)
	}

	return nil
}

func (s *Store) GetUser(email string) (*LocalUserState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u, ok := s.state.Users[email]
	if !ok {
		return nil, false
	}
	copyUser := *u
	return &copyUser, true
}

func (s *Store) SetUser(u *LocalUserState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.Users[u.Email] = u
}

func (s *Store) RemoveUser(email string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.state.Users, email)
}

func (s *Store) GetAllActiveUsers() []*LocalUserState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var res []*LocalUserState
	for _, u := range s.state.Users {
		if u.AppliedState == "active" {
			copyUser := *u
			res = append(res, &copyUser)
		}
	}
	return res
}

func (s *Store) GetAllUsers() []*LocalUserState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var res []*LocalUserState
	for _, u := range s.state.Users {
		copyUser := *u
		res = append(res, &copyUser)
	}
	return res
}

func (s *Store) GetLastRevision() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state.LastRevision
}

func (s *Store) SetLastRevision(rev string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.LastRevision = rev
	s.state.LastSyncTime = time.Now()
}

// Convert model.DeploymentItem to LocalUserState
func ItemToLocalState(item *model.DeploymentItem) *LocalUserState {
	u := &LocalUserState{
		CredentialID: item.DeploymentKey.CredentialID,
		EndpointID:   item.DeploymentKey.EndpointID,
		InboundTag:   item.Endpoint.InboundTag,
		Scheme:       item.Credential.Scheme,
		Email:        item.Credential.Email,
		DesiredState: item.DesiredState,
		Revision:     item.Revision,
	}

	if item.Credential.UUID != nil {
		u.UUID = *item.Credential.UUID
	}
	if item.Credential.Password != nil {
		u.Password = *item.Credential.Password
	}
	if item.Credential.Flow != nil {
		u.Flow = *item.Credential.Flow
	}
	if item.Credential.Cipher != nil {
		u.Cipher = *item.Credential.Cipher
	}

	return u
}
