package model

import "time"

// API standard response wrapper
type Response[T any] struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    T      `json:"data,omitempty"`
	Error   string `json:"error,omitempty"`
}

// 5.1 Heartbeat
type HeartbeatEndpoint struct {
	EndpointID int64  `json:"endpoint_id"`
	InboundTag string `json:"inbound_tag"`
	Ready      bool   `json:"ready"`
}

// Xray 存活状态字符串（兼容字段，与 XrayRunning 并存时以后者为准）。
const (
	XrayStatusHealthy = "healthy"
	XrayStatusDown    = "down"
)

// XrayStatusString 将布尔存活态映射为兼容字符串。
func XrayStatusString(running bool) string {
	if running {
		return XrayStatusHealthy
	}
	return XrayStatusDown
}

type HeartbeatRequest struct {
	AgentVersion string              `json:"agent_version"`
	XrayVersion  string              `json:"xray_version"`
	Hostname     string              `json:"hostname,omitempty"`
	Capabilities []string            `json:"capabilities"`
	Endpoints    []HeartbeatEndpoint `json:"endpoints"`
	// xray_running: true = xray 在线，false = xray 离线；每次心跳必带。
	XrayRunning bool `json:"xray_running"`
	// xray_status: 兼容字符串（healthy|down|...），新老 Noder 兼容；与 xray_running 并存时以后者为准。
	XrayStatus string `json:"xray_status,omitempty"`
}

type HeartbeatResponseData struct {
	ServerTime      time.Time `json:"server_time"`
	SyncIntervalSec int       `json:"sync_interval_sec"`
}

// 5.2 Deployments
type DeploymentKey struct {
	CredentialID string `json:"credential_id"`
	EndpointID   int64  `json:"endpoint_id"`
	AgentNodeID  string `json:"agent_node_id"`
}

type GrantInfo struct {
	GrantID           string     `json:"grant_id"`
	Status            string     `json:"status"`
	Format            string     `json:"format"`
	ExpiresAt         *time.Time `json:"expires_at,omitempty"`
	TrafficQuotaBytes int64      `json:"traffic_quota_bytes"`
	TrafficUsedBytes  int64      `json:"traffic_used_bytes"`
}

type EndpointInfo struct {
	EndpointID    int64  `json:"endpoint_id"`
	InboundTag    string `json:"inbound_tag"`
	ServerAddress string `json:"server_address"`
	ServerPort    int    `json:"server_port"`
	Protocol      string `json:"protocol"`
}

type CredentialInfo struct {
	CredentialID string  `json:"credential_id"`
	Scheme       string  `json:"scheme"` // vless, vmess, trojan, shadowsocks
	Email        string  `json:"email"`  // c_<cred>@<exit>
	UUID         *string `json:"uuid,omitempty"`
	Username     *string `json:"username,omitempty"`
	Password     *string `json:"password,omitempty"`
	Flow         *string `json:"flow,omitempty"`   // e.g. xtls-rprx-vision
	Cipher       *string `json:"cipher,omitempty"` // shadowsocks cipher
}

type DeploymentItem struct {
	DeploymentKey DeploymentKey  `json:"deployment_key"`
	DesiredState  string         `json:"desired_state"` // active, disabled, revoked
	Revision      string         `json:"revision"`
	Grant         GrantInfo      `json:"grant"`
	Endpoint      EndpointInfo   `json:"endpoint"`
	Credential    CredentialInfo `json:"credential"`
}

type DeploymentsResponseData struct {
	AgentID     string           `json:"agent_id"`
	GeneratedAt time.Time        `json:"generated_at"`
	HasMore     bool             `json:"has_more"`
	NextCursor  *string          `json:"next_cursor,omitempty"`
	Items       []DeploymentItem `json:"items"`
}

// 5.3 Deployments Report
type DeploymentReportItem struct {
	CredentialID string    `json:"credential_id"`
	EndpointID   int64     `json:"endpoint_id"`
	AppliedState string    `json:"applied_state"` // active, disabled, revoked, failed
	Revision     string    `json:"revision"`
	AppliedAt    time.Time `json:"applied_at"`
	Error        *string   `json:"error,omitempty"`
	XrayUserKey  string    `json:"xray_user_key"`
}

type DeploymentsReportRequest struct {
	Items []DeploymentReportItem `json:"items"`
}

type ConflictItem struct {
	CredentialID    string `json:"credential_id"`
	EndpointID      int64  `json:"endpoint_id"`
	Reason          string `json:"reason"`
	CurrentRevision string `json:"current_revision"`
}

type DeploymentsReportResponseData struct {
	Accepted  int            `json:"accepted"`
	Conflicts []ConflictItem `json:"conflicts"`
}

// 7.1 Traffic Report
type TrafficItem struct {
	CredentialID  string `json:"credential_id"`
	GrantID       string `json:"grant_id"`
	UplinkBytes   int64  `json:"uplink_bytes"`
	DownlinkBytes int64  `json:"downlink_bytes"`
}

type TrafficReportRequest struct {
	ReportID   string        `json:"report_id"`
	EndpointID int64         `json:"endpoint_id"`
	ObservedAt time.Time     `json:"observed_at"`
	Items      []TrafficItem `json:"items"`
}

type TrafficReportResponseData struct {
	Accepted bool `json:"accepted"`
}

// LocalUserState 本地用户凭证运行态与期望态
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

// Xray 侧实际用户快照（合规巡检 audit 用）。
// 由 xray.Manager.ListInboundUsers 通过 HandlerService.GetInboundUsers 拉取并解码得到，
// 与 LocalUserState（上游期望）逐字段比对。所有凭据字段仅驻留内存参与比对，禁止打入日志。
type XrayUserInfo struct {
	Email    string `json:"email"`
	Scheme   string `json:"scheme"` // vless, vmess, trojan, shadowsocks, unknown
	UUID     string `json:"uuid,omitempty"`
	Password string `json:"password,omitempty"`
	Flow     string `json:"flow,omitempty"`
	Cipher   string `json:"cipher,omitempty"` // 原始 CipherType 字符串（如 CHACHA20_POLY1305）
}

// POST /state/sync 全量对账：上报本地 present 列表，服务端返回 drift
type StateSyncPresentItem struct {
	CredentialID string `json:"credential_id"`
	EndpointID   int64  `json:"endpoint_id"`
	Revision     string `json:"revision"`
	AppliedState string `json:"applied_state"`
	XrayUserKey  string `json:"xray_user_key"`
}

type StateSyncRequest struct {
	LastRevision string                 `json:"last_revision,omitempty"`
	Present      []StateSyncPresentItem `json:"present"`
}

type StateSyncDriftItem struct {
	CredentialID    string `json:"credential_id"`
	EndpointID      int64  `json:"endpoint_id"`
	Reason          string `json:"reason"` // missing|extra|revision_mismatch|state_mismatch|stale_revision
	DesiredState    string `json:"desired_state,omitempty"`
	Revision        string `json:"revision,omitempty"`
	CurrentRevision string `json:"current_revision,omitempty"`
}

type StateSyncResponseData struct {
	ServerTime  time.Time            `json:"server_time"`
	NextSyncSec *int                 `json:"next_sync_sec,omitempty"`
	Drift       []StateSyncDriftItem `json:"drift"`
}

// ==========================================
// 四维全配置管理与审计模型 (Inbound, Outbound, Routing, User)
// ==========================================

// InboundSpec 入站规格
type InboundSpec struct {
	Tag         string   `json:"tag"`
	Protocol    string   `json:"protocol"`         // vless, trojan, shadowsocks, vmess
	Listen      string   `json:"listen,omitempty"` // default "0.0.0.0"
	Port        int      `json:"port"`
	Network     string   `json:"network,omitempty"`  // tcp, ws, xhttp, grpc
	Security    string   `json:"security,omitempty"` // none, tls, reality
	ServerNames []string `json:"server_names,omitempty"`
	CertFile    string   `json:"cert_file,omitempty"`
	KeyFile     string   `json:"key_file,omitempty"`
	PublicKey   string   `json:"public_key,omitempty"`
	PrivateKey  string   `json:"private_key,omitempty"`
	ShortIDs    []string `json:"short_ids,omitempty"`
	Dest        string   `json:"dest,omitempty"`
}

// XrayInboundInfo Xray 底层实际运行入站快照
type XrayInboundInfo struct {
	Tag      string `json:"tag"`
	Protocol string `json:"protocol"`
	Listen   string `json:"listen,omitempty"`
	Port     int    `json:"port"`
	Network  string `json:"network,omitempty"`
	Security string `json:"security,omitempty"`
}

// OutboundSpec 出站规格
type OutboundSpec struct {
	Tag           string `json:"tag"`
	Protocol      string `json:"protocol"` // freedom, blackhole, socks, shadowsocks, vless, vmess, trojan
	SendThrough   string `json:"send_through,omitempty"`
	ServerAddress string `json:"server_address,omitempty"`
	ServerPort    int    `json:"server_port,omitempty"`
	Network       string `json:"network,omitempty"`
	Security      string `json:"security,omitempty"`
	Username      string `json:"username,omitempty"`
	Password      string `json:"password,omitempty"`
	Cipher        string `json:"cipher,omitempty"`
	UUID          string `json:"uuid,omitempty"`
}

// XrayOutboundInfo Xray 底层实际运行出站快照
type XrayOutboundInfo struct {
	Tag           string `json:"tag"`
	Protocol      string `json:"protocol"`
	ServerAddress string `json:"server_address,omitempty"`
	ServerPort    int    `json:"server_port,omitempty"`
}

// RoutingRuleSpec 单条路由规则
type RoutingRuleSpec struct {
	RuleTag     string   `json:"rule_tag"`
	OutboundTag string   `json:"outbound_tag"`
	InboundTags []string `json:"inbound_tags,omitempty"`
	Domain      []string `json:"domain,omitempty"`
	IP          []string `json:"ip,omitempty"`
	Port        string   `json:"port,omitempty"`
	Network     string   `json:"network,omitempty"`
	User        []string `json:"user,omitempty"` // e.g. ["regexp:@exit_tag$"]
	Protocol    []string `json:"protocol,omitempty"`
}

// RoutingConfigSpec 完整路由配置
type RoutingConfigSpec struct {
	DomainStrategy string            `json:"domain_strategy,omitempty"`
	Rules          []RoutingRuleSpec `json:"rules"`
}

// XrayRoutingRuleInfo Xray 底层实际路由规则快照
type XrayRoutingRuleInfo struct {
	RuleTag     string   `json:"rule_tag"`
	OutboundTag string   `json:"outbound_tag"`
	InboundTags []string `json:"inbound_tags,omitempty"`
	UserEmail   []string `json:"user_email,omitempty"`
}

// NodeConfigResponseData 控制面下发端点网络拓扑配置 (GET /api/agent/v1/config)
type NodeConfigResponseData struct {
	Revision  string            `json:"revision"`
	Inbounds  []InboundSpec     `json:"inbounds"`
	Outbounds []OutboundSpec    `json:"outbounds"`
	Routing   RoutingConfigSpec `json:"routing"`
}

// AuditDimension 巡检审计维度
type AuditDimension string

const (
	AuditDimInbound  AuditDimension = "inbound"
	AuditDimUser     AuditDimension = "user"
	AuditDimOutbound AuditDimension = "outbound"
	AuditDimRouting  AuditDimension = "routing"
)

// AuditAnomalyReport 异常记录项
type AuditAnomalyReport struct {
	Dimension   AuditDimension `json:"dimension"`
	ResourceKey string         `json:"resource_key"`
	ErrorType   string         `json:"error_type"` // missing, mismatch, extra, port_conflict
	Detail      string         `json:"detail"`
	ObservedAt  time.Time      `json:"observed_at"`
}

// HealthReportRequest 综合健康与审计状态上报 (POST /api/agent/v1/health/report)
type HealthReportRequest struct {
	AgentVersion  string               `json:"agent_version"`
	XrayVersion   string               `json:"xray_version"`
	Hostname      string               `json:"hostname,omitempty"`
	OverallStatus string               `json:"overall_status"` // healthy, degraded, critical
	Dimensions    map[string]string    `json:"dimensions"`     // inbound: healthy, user: healthy, etc.
	Anomalies     []AuditAnomalyReport `json:"anomalies,omitempty"`
	ObservedAt    time.Time            `json:"observed_at"`
}

type HealthReportResponseData struct {
	Accepted bool `json:"accepted"`
}
