package sync

import (
	"context"

	"github.com/qualvey/xgent/internal/model"
)

// UserOperator defines the minimal Xray operations required for user reconciliation.
type UserOperator interface {
	AddUser(ctx context.Context, inboundTag string, u *LocalUserState) error
	RemoveUser(ctx context.Context, inboundTag string, email string) error
	UpsertUser(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) error
	ListInboundUsers(ctx context.Context, tag string) ([]model.XrayUserInfo, error)
}

// InboundOperator defines the minimal Xray operations for inbound management.
type InboundOperator interface {
	AddInbound(ctx context.Context, spec *model.InboundSpec) error
	RemoveInbound(ctx context.Context, tag string) error
	ListInbounds(ctx context.Context) ([]model.XrayInboundInfo, error)
}

// OutboundOperator defines the minimal Xray operations for outbound management.
type OutboundOperator interface {
	AddOutbound(ctx context.Context, spec *model.OutboundSpec) error
	RemoveOutbound(ctx context.Context, tag string) error
	ListOutbounds(ctx context.Context) ([]model.XrayOutboundInfo, error)
}

// RoutingOperator defines the minimal Xray operations for routing rule management.
type RoutingOperator interface {
	AddRoutingRule(ctx context.Context, rule *model.RoutingRuleSpec) error
	RemoveRoutingRule(ctx context.Context, ruleTag string) error
	ListRoutingRules(ctx context.Context) ([]model.XrayRoutingRuleInfo, error)
}

// TrafficQuerier defines the minimal Xray operations for querying traffic statistics.
type TrafficQuerier interface {
	QueryTraffic(ctx context.Context, pattern string, reset bool) (map[string]int64, error)
}

// HealthChecker defines health and reconnect callback management.
type HealthChecker interface {
	IsHealthy() bool
	RegisterOnReconnect(cb func())
}

// NodeOperator aggregates inbound, outbound, and routing operators.
type NodeOperator interface {
	InboundOperator
	OutboundOperator
	RoutingOperator
}

// XrayOperator combines all segregated interfaces for compatibility.
type XrayOperator interface {
	HealthChecker
	UserOperator
	InboundOperator
	OutboundOperator
	RoutingOperator
	TrafficQuerier
}
