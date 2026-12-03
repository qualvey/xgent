package sync

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/qualvey/xgent/internal/model"
)

type LocalUserState = model.LocalUserState

type InboundState struct {
	Tag          string    `json:"tag"`
	Protocol     string    `json:"protocol"`
	Listen       string    `json:"listen,omitempty"`
	Port         int       `json:"port"`
	Network      string    `json:"network,omitempty"`
	Security     string    `json:"security,omitempty"`
	ServerNames  []string  `json:"server_names,omitempty"`
	CertFile     string    `json:"cert_file,omitempty"`
	KeyFile      string    `json:"key_file,omitempty"`
	PublicKey    string    `json:"public_key,omitempty"`
	PrivateKey   string    `json:"private_key,omitempty"`
	ShortIDs     []string  `json:"short_ids,omitempty"`
	Dest         string    `json:"dest,omitempty"`
	AppliedState string    `json:"applied_state"` // active, failed, removed
	AppliedAt    time.Time `json:"applied_at"`
	LastError    string    `json:"last_error,omitempty"`
}

func (s *InboundState) ToSpec() *model.InboundSpec {
	return &model.InboundSpec{
		Tag:         s.Tag,
		Protocol:    s.Protocol,
		Listen:      s.Listen,
		Port:        s.Port,
		Network:     s.Network,
		Security:    s.Security,
		ServerNames: cloneStringSlice(s.ServerNames),
		CertFile:    s.CertFile,
		KeyFile:     s.KeyFile,
		PublicKey:   s.PublicKey,
		PrivateKey:  s.PrivateKey,
		ShortIDs:    cloneStringSlice(s.ShortIDs),
		Dest:        s.Dest,
	}
}

func InboundSpecToState(spec *model.InboundSpec, appliedState, lastError string) *InboundState {
	return &InboundState{
		Tag:          spec.Tag,
		Protocol:     spec.Protocol,
		Listen:       spec.Listen,
		Port:         spec.Port,
		Network:      spec.Network,
		Security:     spec.Security,
		ServerNames:  cloneStringSlice(spec.ServerNames),
		CertFile:     spec.CertFile,
		KeyFile:      spec.KeyFile,
		PublicKey:    spec.PublicKey,
		PrivateKey:   spec.PrivateKey,
		ShortIDs:     cloneStringSlice(spec.ShortIDs),
		Dest:         spec.Dest,
		AppliedState: appliedState,
		AppliedAt:    time.Now(),
		LastError:    lastError,
	}
}

type OutboundState struct {
	Tag           string    `json:"tag"`
	Protocol      string    `json:"protocol"`
	SendThrough   string    `json:"send_through,omitempty"`
	ServerAddress string    `json:"server_address,omitempty"`
	ServerPort    int       `json:"server_port,omitempty"`
	Network       string    `json:"network,omitempty"`
	Security      string    `json:"security,omitempty"`
	Username      string    `json:"username,omitempty"`
	Password      string    `json:"password,omitempty"`
	Cipher        string    `json:"cipher,omitempty"`
	UUID          string    `json:"uuid,omitempty"`
	AppliedState  string    `json:"applied_state"` // active, failed, removed
	AppliedAt     time.Time `json:"applied_at"`
	LastError     string    `json:"last_error,omitempty"`
}

func (s *OutboundState) ToSpec() *model.OutboundSpec {
	return &model.OutboundSpec{
		Tag:           s.Tag,
		Protocol:      s.Protocol,
		SendThrough:   s.SendThrough,
		ServerAddress: s.ServerAddress,
		ServerPort:    s.ServerPort,
		Network:       s.Network,
		Security:      s.Security,
		Username:      s.Username,
		Password:      s.Password,
		Cipher:        s.Cipher,
		UUID:          s.UUID,
	}
}

func OutboundSpecToState(spec *model.OutboundSpec, appliedState, lastError string) *OutboundState {
	return &OutboundState{
		Tag:           spec.Tag,
		Protocol:      spec.Protocol,
		SendThrough:   spec.SendThrough,
		ServerAddress: spec.ServerAddress,
		ServerPort:    spec.ServerPort,
		Network:       spec.Network,
		Security:      spec.Security,
		Username:      spec.Username,
		Password:      spec.Password,
		Cipher:        spec.Cipher,
		UUID:          spec.UUID,
		AppliedState:  appliedState,
		AppliedAt:     time.Now(),
		LastError:     lastError,
	}
}

type RoutingRuleState struct {
	RuleTag      string    `json:"rule_tag"`
	OutboundTag  string    `json:"outbound_tag"`
	InboundTags  []string  `json:"inbound_tags,omitempty"`
	UserEmail    []string  `json:"user_email,omitempty"`
	Domain       []string  `json:"domain,omitempty"`
	IP           []string  `json:"ip,omitempty"`
	Port         string    `json:"port,omitempty"`
	Network      string    `json:"network,omitempty"`
	Protocol     []string  `json:"protocol,omitempty"`
	AppliedState string    `json:"applied_state"` // active, failed, removed
	AppliedAt    time.Time `json:"applied_at"`
	LastError    string    `json:"last_error,omitempty"`
}

func (s *RoutingRuleState) ToSpec() *model.RoutingRuleSpec {
	return &model.RoutingRuleSpec{
		RuleTag:     s.RuleTag,
		OutboundTag: s.OutboundTag,
		InboundTags: cloneStringSlice(s.InboundTags),
		User:        cloneStringSlice(s.UserEmail),
		Domain:      cloneStringSlice(s.Domain),
		IP:          cloneStringSlice(s.IP),
		Port:        s.Port,
		Network:     s.Network,
		Protocol:    cloneStringSlice(s.Protocol),
	}
}

func RoutingRuleSpecToState(spec *model.RoutingRuleSpec, appliedState, lastError string) *RoutingRuleState {
	return &RoutingRuleState{
		RuleTag:      spec.RuleTag,
		OutboundTag:  spec.OutboundTag,
		InboundTags:  cloneStringSlice(spec.InboundTags),
		UserEmail:    cloneStringSlice(spec.User),
		Domain:       cloneStringSlice(spec.Domain),
		IP:           cloneStringSlice(spec.IP),
		Port:         spec.Port,
		Network:      spec.Network,
		Protocol:     cloneStringSlice(spec.Protocol),
		AppliedState: appliedState,
		AppliedAt:    time.Now(),
		LastError:    lastError,
	}
}

type AuditStatusRecord struct {
	Dimension     string    `json:"dimension"`
	Status        string    `json:"status"` // healthy, degraded, critical
	LastAuditTime time.Time `json:"last_audit_time"`
	AnomalyCount  int       `json:"anomaly_count"`
	Detail        string    `json:"detail,omitempty"`
}

type StateSnapshot struct {
	AgentID            string                        `json:"agent_id"`
	LastSyncTime       time.Time                     `json:"last_sync_time"`
	LastRevision       string                        `json:"last_revision"`
	LastConfigRevision string                        `json:"last_config_revision,omitempty"`
	Users              map[string]*LocalUserState    `json:"users"`                       // key: email
	ManagedInbounds    map[string]*InboundState      `json:"managed_inbounds,omitempty"`  // key: tag
	ManagedOutbounds   map[string]*OutboundState     `json:"managed_outbounds,omitempty"` // key: tag
	ManagedRouting     map[string]*RoutingRuleState  `json:"managed_routing,omitempty"`   // key: rule_tag
	AuditStatus        map[string]*AuditStatusRecord `json:"audit_status,omitempty"`      // key: dimension
}

// StateStore abstracts local persistence for state snapshots and configuration.
type StateStore interface {
	Save() error
	GetUser(email string) (*LocalUserState, bool)
	SetUser(u *LocalUserState)
	RemoveUser(email string)
	GetAllActiveUsers() []*LocalUserState
	GetAllUsers() []*LocalUserState
	GetLastRevision() string
	SetLastRevision(rev string)
	GetConfigRevision() string
	SetConfigRevision(rev string)

	GetInbound(tag string) (*InboundState, bool)
	SetInbound(ib *InboundState)
	RemoveInbound(tag string)
	GetAllInbounds() []*InboundState

	GetOutbound(tag string) (*OutboundState, bool)
	SetOutbound(ob *OutboundState)
	RemoveOutbound(tag string)
	GetAllOutbounds() []*OutboundState

	GetRoutingRule(ruleTag string) (*RoutingRuleState, bool)
	SetRoutingRule(r *RoutingRuleState)
	RemoveRoutingRule(ruleTag string)
	GetAllRoutingRules() []*RoutingRuleState

	GetAuditStatus(dim string) (*AuditStatusRecord, bool)
	SetAuditStatus(dim string, rec *AuditStatusRecord)
	GetAllAuditStatus() map[string]*AuditStatusRecord
}

var _ StateStore = (*Store)(nil)

type Store struct {
	filePath string
	mu       sync.RWMutex
	saveMu   sync.Mutex
	state    StateSnapshot
}

func cloneStringSlice(s []string) []string {
	if s == nil {
		return nil
	}
	out := make([]string, len(s))
	copy(out, s)
	return out
}

func cloneInboundState(src *InboundState) *InboundState {
	if src == nil {
		return nil
	}
	cp := *src
	cp.ServerNames = cloneStringSlice(src.ServerNames)
	cp.ShortIDs = cloneStringSlice(src.ShortIDs)
	return &cp
}

func cloneOutboundState(src *OutboundState) *OutboundState {
	if src == nil {
		return nil
	}
	cp := *src
	return &cp
}

func cloneRoutingRuleState(src *RoutingRuleState) *RoutingRuleState {
	if src == nil {
		return nil
	}
	cp := *src
	cp.InboundTags = cloneStringSlice(src.InboundTags)
	cp.UserEmail = cloneStringSlice(src.UserEmail)
	cp.Domain = cloneStringSlice(src.Domain)
	cp.IP = cloneStringSlice(src.IP)
	cp.Protocol = cloneStringSlice(src.Protocol)
	return &cp
}

func NewStore(filePath string) (*Store, error) {
	// Security requirement §4.4: Enforce 0600 permissions if file exists
	if fi, err := os.Stat(filePath); err == nil {
		if fi.Mode().Perm() != 0600 {
			if err := os.Chmod(filePath, 0600); err != nil {
				// Log a warning if filesystem does not support POSIX permission bits (e.g. FAT32/CIFS)
				slog.Warn("failed to enforce 0600 permissions on state file",
					slog.String("path", filePath), slog.Any("error", err))
			}
		}
	}

	s := &Store{
		filePath: filePath,
		state: StateSnapshot{
			Users:            make(map[string]*LocalUserState),
			ManagedInbounds:  make(map[string]*InboundState),
			ManagedOutbounds: make(map[string]*OutboundState),
			ManagedRouting:   make(map[string]*RoutingRuleState),
			AuditStatus:      make(map[string]*AuditStatusRecord),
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
	if state.ManagedInbounds == nil {
		state.ManagedInbounds = make(map[string]*InboundState)
	}
	if state.ManagedOutbounds == nil {
		state.ManagedOutbounds = make(map[string]*OutboundState)
	}
	if state.ManagedRouting == nil {
		state.ManagedRouting = make(map[string]*RoutingRuleState)
	}
	if state.AuditStatus == nil {
		state.AuditStatus = make(map[string]*AuditStatusRecord)
	}

	s.state = state
	return nil
}

func (s *Store) Save() error {
	s.saveMu.Lock()
	defer s.saveMu.Unlock()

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

	tmpFileObj, err := os.CreateTemp(dir, ".state-*.tmp")
	if err != nil {
		return fmt.Errorf("failed to create tmp state file: %w", err)
	}
	tmpFile := tmpFileObj.Name()
	if _, err := tmpFileObj.Write(data); err != nil {
		_ = tmpFileObj.Close()
		_ = os.Remove(tmpFile)
		return fmt.Errorf("failed to write tmp state file: %w", err)
	}
	if err := tmpFileObj.Close(); err != nil {
		_ = os.Remove(tmpFile)
		return fmt.Errorf("failed to close tmp state file: %w", err)
	}
	if err := os.Chmod(tmpFile, 0600); err != nil {
		slog.Warn("failed to chmod tmp state file", slog.String("path", tmpFile), slog.Any("error", err))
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
	if u == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	copyUser := *u
	s.state.Users[u.Email] = &copyUser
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

func (s *Store) GetConfigRevision() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state.LastConfigRevision
}

func (s *Store) SetConfigRevision(rev string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.LastConfigRevision = rev
}

// ==========================================
// Inbound 状态管理
// ==========================================

func (s *Store) GetInbound(tag string) (*InboundState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ib, ok := s.state.ManagedInbounds[tag]
	if !ok {
		return nil, false
	}
	cp := cloneInboundState(ib)
	return cp, true
}

func (s *Store) SetInbound(ib *InboundState) {
	if ib == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := cloneInboundState(ib)
	s.state.ManagedInbounds[ib.Tag] = cp
}

func (s *Store) RemoveInbound(tag string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.state.ManagedInbounds, tag)
}

func (s *Store) GetAllInbounds() []*InboundState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var res []*InboundState
	for _, ib := range s.state.ManagedInbounds {
		cp := cloneInboundState(ib)
		res = append(res, cp)
	}
	return res
}

// ==========================================
// Outbound 状态管理
// ==========================================

func (s *Store) GetOutbound(tag string) (*OutboundState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ob, ok := s.state.ManagedOutbounds[tag]
	if !ok {
		return nil, false
	}
	cp := cloneOutboundState(ob)
	return cp, true
}

func (s *Store) SetOutbound(ob *OutboundState) {
	if ob == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := cloneOutboundState(ob)
	s.state.ManagedOutbounds[ob.Tag] = cp
}

func (s *Store) RemoveOutbound(tag string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.state.ManagedOutbounds, tag)
}

func (s *Store) GetAllOutbounds() []*OutboundState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var res []*OutboundState
	for _, ob := range s.state.ManagedOutbounds {
		cp := cloneOutboundState(ob)
		res = append(res, cp)
	}
	return res
}

// ==========================================
// Routing 路由规则状态管理
// ==========================================

func (s *Store) GetRoutingRule(ruleTag string) (*RoutingRuleState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.state.ManagedRouting[ruleTag]
	if !ok {
		return nil, false
	}
	cp := cloneRoutingRuleState(r)
	return cp, true
}

func (s *Store) SetRoutingRule(r *RoutingRuleState) {
	if r == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := cloneRoutingRuleState(r)
	s.state.ManagedRouting[r.RuleTag] = cp
}

func (s *Store) RemoveRoutingRule(ruleTag string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.state.ManagedRouting, ruleTag)
}

func (s *Store) GetAllRoutingRules() []*RoutingRuleState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var res []*RoutingRuleState
	for _, r := range s.state.ManagedRouting {
		cp := cloneRoutingRuleState(r)
		res = append(res, cp)
	}
	return res
}

// ==========================================
// AuditStatus 巡检状态记录
// ==========================================

func (s *Store) GetAuditStatus(dim string) (*AuditStatusRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.state.AuditStatus[dim]
	if !ok {
		return nil, false
	}
	copyRec := *rec
	return &copyRec, true
}

func (s *Store) SetAuditStatus(dim string, rec *AuditStatusRecord) {
	if rec == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	copyRec := *rec
	s.state.AuditStatus[dim] = &copyRec
}

func (s *Store) GetAllAuditStatus() map[string]*AuditStatusRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	res := make(map[string]*AuditStatusRecord, len(s.state.AuditStatus))
	for k, v := range s.state.AuditStatus {
		copyRec := *v
		res[k] = &copyRec
	}
	return res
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
