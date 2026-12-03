package xray

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/xtls/xray-core/app/router"
	routerCmd "github.com/xtls/xray-core/app/router/command"

	"github.com/qualvey/xgent/internal/model"
)

func TestManagerRoutingRuleBuilderParsing(t *testing.T) {
	ruleSpec := &model.RoutingRuleSpec{
		RuleTag:     "rule-complex",
		OutboundTag: "landing-hk",
		InboundTags: []string{"in-443"},
		User:        []string{"regexp:@landing-hk$"},
		Domain:      []string{"domain:google.com", "full:example.com", "regexp:^ads\\.", "geosite:cn"},
		IP:          []string{"geoip:cn", "1.1.1.1", "10.0.0.0/8", "2001:db8::1", "2001:db8::/32"},
		Protocol:    []string{"http"},
	}

	r, err := buildRoutingRule(ruleSpec)
	if err != nil {
		t.Fatalf("buildRoutingRule failed: %v", err)
	}

	if r.RuleTag != "rule-complex" || len(r.InboundTag) != 1 || len(r.UserEmail) != 1 {
		t.Errorf("basic rule fields mismatch: %+v", r)
	}

	if len(r.Domain) != 4 {
		t.Fatalf("expected 4 domains parsed, got %d", len(r.Domain))
	}
	if r.Domain[0].Type != router.Domain_Domain || r.Domain[0].Value != "google.com" {
		t.Errorf("domain 0 mismatch: %+v", r.Domain[0])
	}
	if r.Domain[1].Type != router.Domain_Full || r.Domain[1].Value != "example.com" {
		t.Errorf("domain 1 mismatch: %+v", r.Domain[1])
	}
	if r.Domain[2].Type != router.Domain_Regex || r.Domain[2].Value != "^ads\\." {
		t.Errorf("domain 2 mismatch: %+v", r.Domain[2])
	}
	if r.Domain[3].Type != router.Domain_Plain || r.Domain[3].Value != "geosite:cn" {
		t.Errorf("domain 3 mismatch: %+v", r.Domain[3])
	}

	if len(r.Geoip) != 5 {
		t.Fatalf("expected 5 geoip entries, got %d", len(r.Geoip))
	}
	if r.Geoip[0].CountryCode != "CN" {
		t.Errorf("expected geoip 0 CountryCode CN, got %s", r.Geoip[0].CountryCode)
	}
	// 1.1.1.1 IPv4 single IP -> prefix 32
	if len(r.Geoip[1].Cidr) != 1 || r.Geoip[1].Cidr[0].Prefix != 32 {
		t.Errorf("expected geoip 1 with IPv4 prefix 32, got %+v", r.Geoip[1].Cidr)
	}
	// 10.0.0.0/8 IPv4 CIDR -> prefix 8
	if len(r.Geoip[2].Cidr) != 1 || r.Geoip[2].Cidr[0].Prefix != 8 {
		t.Errorf("expected geoip 2 with IPv4 CIDR prefix 8, got %+v", r.Geoip[2].Cidr)
	}
	// 2001:db8::1 IPv6 single IP -> prefix 128
	if len(r.Geoip[3].Cidr) != 1 || r.Geoip[3].Cidr[0].Prefix != 128 {
		t.Errorf("expected geoip 3 with IPv6 prefix 128, got %+v", r.Geoip[3].Cidr)
	}
	// 2001:db8::/32 IPv6 CIDR -> prefix 32
	if len(r.Geoip[4].Cidr) != 1 || r.Geoip[4].Cidr[0].Prefix != 32 {
		t.Errorf("expected geoip 4 with IPv6 CIDR prefix 32, got %+v", r.Geoip[4].Cidr)
	}

	// nil spec test
	if _, err := buildRoutingRule(nil); err == nil {
		t.Errorf("expected error for nil routing spec")
	}
}

func TestManagerRoutingRuleCRUD(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	srv := grpc.NewServer()
	rSrv := newFullMockRoutingServer()
	routerCmd.RegisterRoutingServiceServer(srv, rSrv)

	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	defer lis.Close()

	mgr := NewManager(lis.Addr().String(), 1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := mgr.Connect(ctx); err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer mgr.Close()

	ruleSpec := &model.RoutingRuleSpec{
		RuleTag:     "rule-hk",
		OutboundTag: "landing-hk",
		InboundTags: []string{"in-443"},
		User:        []string{"regexp:@landing-hk$"},
	}
	if err := mgr.AddRoutingRule(ctx, ruleSpec); err != nil {
		t.Fatalf("AddRoutingRule failed: %v", err)
	}

	rules, err := mgr.ListRoutingRules(ctx)
	if err != nil {
		t.Fatalf("ListRoutingRules failed: %v", err)
	}
	if len(rules) != 1 || rules[0].RuleTag != "rule-hk" || rules[0].OutboundTag != "landing-hk" {
		t.Fatalf("unexpected rules list: %+v", rules)
	}

	if err := mgr.RemoveRoutingRule(ctx, "rule-hk"); err != nil {
		t.Fatalf("RemoveRoutingRule failed: %v", err)
	}
	rulesAfter, _ := mgr.ListRoutingRules(ctx)
	if len(rulesAfter) != 0 {
		t.Fatalf("expected 0 rules after remove, got %d", len(rulesAfter))
	}
}
