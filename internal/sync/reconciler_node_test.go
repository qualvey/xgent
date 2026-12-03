package sync

import (
	"testing"

	"github.com/qualvey/xgent/internal/model"
)

func TestComputeInboundDiff(t *testing.T) {
	desired := []model.InboundSpec{
		{Tag: "in-443", Protocol: "vless", Port: 443},
		{Tag: "in-8443", Protocol: "trojan", Port: 8443},
	}

	existing := []*InboundState{
		{Tag: "in-443", Protocol: "vless", Port: 443, AppliedState: "active"},    // unchanged
		{Tag: "in-8443", Protocol: "trojan", Port: 9443, AppliedState: "active"}, // port changed -> needs apply
		{Tag: "in-old", Protocol: "vmess", Port: 10080, AppliedState: "active"},  // obsolete -> needs prune
	}

	diff := ComputeInboundDiff(desired, existing)

	if len(diff.ToApply) != 1 {
		t.Fatalf("expected 1 inbound to apply, got %d", len(diff.ToApply))
	}
	if diff.ToApply[0].Tag != "in-8443" {
		t.Errorf("expected in-8443 to apply, got %s", diff.ToApply[0].Tag)
	}

	if len(diff.ToPrune) != 1 {
		t.Fatalf("expected 1 inbound to prune, got %d", len(diff.ToPrune))
	}
	if diff.ToPrune[0].Tag != "in-old" {
		t.Errorf("expected in-old to prune, got %s", diff.ToPrune[0].Tag)
	}
}

func TestComputeOutboundDiff(t *testing.T) {
	desired := []model.OutboundSpec{
		{Tag: "direct", Protocol: "freedom"},
		{Tag: "landing-us", Protocol: "socks", ServerAddress: "1.2.3.4", ServerPort: 1080},
	}

	existing := []*OutboundState{
		{Tag: "direct", Protocol: "freedom", AppliedState: "active"},                                               // unchanged
		{Tag: "landing-us", Protocol: "socks", ServerAddress: "1.2.3.4", ServerPort: 1081, AppliedState: "active"}, // port changed -> apply
		{Tag: "landing-hk", Protocol: "shadowsocks", AppliedState: "active"},                                       // obsolete -> prune
	}

	diff := ComputeOutboundDiff(desired, existing)

	if len(diff.ToApply) != 1 {
		t.Fatalf("expected 1 outbound to apply, got %d", len(diff.ToApply))
	}
	if diff.ToApply[0].Tag != "landing-us" {
		t.Errorf("expected landing-us to apply, got %s", diff.ToApply[0].Tag)
	}

	if len(diff.ToPrune) != 1 {
		t.Fatalf("expected 1 outbound to prune, got %d", len(diff.ToPrune))
	}
	if diff.ToPrune[0].Tag != "landing-hk" {
		t.Errorf("expected landing-hk to prune, got %s", diff.ToPrune[0].Tag)
	}
}

func TestComputeRoutingDiff(t *testing.T) {
	desired := []model.RoutingRuleSpec{
		{RuleTag: "rule-direct", OutboundTag: "direct"},
		{RuleTag: "rule-us", OutboundTag: "landing-us-new"},
	}

	existing := []*RoutingRuleState{
		{RuleTag: "rule-direct", OutboundTag: "direct", AppliedState: "active"},       // unchanged
		{RuleTag: "rule-us", OutboundTag: "landing-us-old", AppliedState: "active"},   // outbound changed -> apply
		{RuleTag: "rule-obsolete", OutboundTag: "landing-hk", AppliedState: "active"}, // obsolete -> prune
	}

	diff := ComputeRoutingDiff(desired, existing)

	if len(diff.ToApply) != 1 {
		t.Fatalf("expected 1 routing rule to apply, got %d", len(diff.ToApply))
	}
	if diff.ToApply[0].RuleTag != "rule-us" {
		t.Errorf("expected rule-us to apply, got %s", diff.ToApply[0].RuleTag)
	}

	if len(diff.ToPrune) != 1 {
		t.Fatalf("expected 1 routing rule to prune, got %d", len(diff.ToPrune))
	}
	if diff.ToPrune[0].RuleTag != "rule-obsolete" {
		t.Errorf("expected rule-obsolete to prune, got %s", diff.ToPrune[0].RuleTag)
	}
}
