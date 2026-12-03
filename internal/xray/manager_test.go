package xray

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qualvey/xgent/internal/model"
)

func TestManagerConnectAndProbe(t *testing.T) {
	addr, _, _, cleanup := startMockGRPCServer(t, 100)
	defer cleanup()

	mgr := NewManager(addr, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := mgr.Connect(ctx); err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer mgr.Close()

	if !mgr.IsHealthy() {
		t.Errorf("expected manager to be healthy")
	}

	if err := mgr.Probe(ctx); err != nil {
		t.Errorf("probe failed: %v", err)
	}
}

func TestManagerNotConnectedErrors(t *testing.T) {
	mgr := NewManager("127.0.0.1:65534", 1)
	ctx := context.Background()

	// Probe before connect
	if err := mgr.Probe(ctx); !errors.Is(err, ErrNotConnected) {
		t.Errorf("expected ErrNotConnected from Probe, got %v", err)
	}

	// User methods
	user := &model.LocalUserState{Email: "u@x", Scheme: "vless", UUID: "uuid-1"}
	if err := mgr.AddUser(ctx, "in-443", user); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from AddUser, got %v", err)
	}
	if err := mgr.RemoveUser(ctx, "in-443", "u@x"); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from RemoveUser, got %v", err)
	}
	if err := mgr.UpsertUser(ctx, "in-443", user, false); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from UpsertUser, got %v", err)
	}
	if _, err := mgr.ListInboundUsers(ctx, "in-443"); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from ListInboundUsers, got %v", err)
	}

	// Inbound methods
	inSpec := &model.InboundSpec{Tag: "in-1", Protocol: "vless"}
	if err := mgr.AddInbound(ctx, inSpec); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from AddInbound, got %v", err)
	}
	if err := mgr.RemoveInbound(ctx, "in-1"); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from RemoveInbound, got %v", err)
	}
	if _, err := mgr.ListInbounds(ctx); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from ListInbounds, got %v", err)
	}

	// Outbound methods
	outSpec := &model.OutboundSpec{Tag: "out-1", Protocol: "freedom"}
	if err := mgr.AddOutbound(ctx, outSpec); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from AddOutbound, got %v", err)
	}
	if err := mgr.RemoveOutbound(ctx, "out-1"); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from RemoveOutbound, got %v", err)
	}
	if _, err := mgr.ListOutbounds(ctx); !errors.Is(err, ErrHandlerNotConnected) {
		t.Errorf("expected ErrHandlerNotConnected from ListOutbounds, got %v", err)
	}

	// Routing methods
	ruleSpec := &model.RoutingRuleSpec{RuleTag: "rule-1"}
	if err := mgr.AddRoutingRule(ctx, ruleSpec); !errors.Is(err, ErrRouterNotConnected) {
		t.Errorf("expected ErrRouterNotConnected from AddRoutingRule, got %v", err)
	}
	if err := mgr.RemoveRoutingRule(ctx, "rule-1"); !errors.Is(err, ErrRouterNotConnected) {
		t.Errorf("expected ErrRouterNotConnected from RemoveRoutingRule, got %v", err)
	}
	if _, err := mgr.ListRoutingRules(ctx); !errors.Is(err, ErrRouterNotConnected) {
		t.Errorf("expected ErrRouterNotConnected from ListRoutingRules, got %v", err)
	}

	// Stats methods
	if _, err := mgr.QueryTraffic(ctx, "user>>>", false); !errors.Is(err, ErrStatsNotConnected) {
		t.Errorf("expected ErrStatsNotConnected from QueryTraffic, got %v", err)
	}

	// Close unconnected
	if err := mgr.Close(); err != nil {
		t.Errorf("Close unconnected manager should return nil, got %v", err)
	}
}

func TestManagerQueryTraffic(t *testing.T) {
	addr, _, _, cleanup := startMockGRPCServer(t, 100)
	defer cleanup()

	mgr := NewManager(addr, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := mgr.Connect(ctx); err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer mgr.Close()

	stats, err := mgr.QueryTraffic(ctx, "user>>>", true)
	if err != nil {
		t.Fatalf("QueryTraffic failed: %v", err)
	}
	if len(stats) != 2 {
		t.Fatalf("expected 2 traffic stats, got %d", len(stats))
	}
	if stats["user>>>test@example.com>>>traffic>>>downlink"] != 1024 {
		t.Errorf("expected downlink 1024, got %d", stats["user>>>test@example.com>>>traffic>>>downlink"])
	}
	if stats["user>>>test@example.com>>>traffic>>>uplink"] != 2048 {
		t.Errorf("expected uplink 2048, got %d", stats["user>>>test@example.com>>>traffic>>>uplink"])
	}
}

func TestManagerReconnectCallbacks(t *testing.T) {
	mgr := NewManager("127.0.0.1:10085", 1)

	var count atomic.Int32
	// Register nil callback (must not panic)
	mgr.RegisterOnReconnect(nil)
	// Register valid callback
	mgr.RegisterOnReconnect(func() {
		count.Add(1)
	})
	mgr.RegisterOnReconnect(func() {
		count.Add(1)
	})

	mgr.triggerOnReconnect()

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if count.Load() == 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if count.Load() != 2 {
		t.Errorf("expected 2 callbacks executed, got %d", count.Load())
	}
}
