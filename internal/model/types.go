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

type HeartbeatRequest struct {
	AgentVersion string              `json:"agent_version"`
	XrayVersion  string              `json:"xray_version"`
	Hostname     string              `json:"hostname,omitempty"`
	Capabilities []string            `json:"capabilities"`
	Endpoints    []HeartbeatEndpoint `json:"endpoints"`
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
