package model

import (
	"encoding/json"
	"testing"
	"time"
)

func TestInboundSpecSerialization(t *testing.T) {
	spec := InboundSpec{
		Tag:         "in-443",
		Protocol:    "vless",
		Listen:      "0.0.0.0",
		Port:        443,
		Network:     "tcp",
		Security:    "reality",
		ServerNames: []string{"example.com"},
		PublicKey:   "pub-key-123",
		PrivateKey:  "priv-key-123",
		ShortIDs:    []string{"abcd1234"},
		Dest:        "example.com:443",
	}

	data, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal InboundSpec failed: %v", err)
	}

	var decoded InboundSpec
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal InboundSpec failed: %v", err)
	}

	if decoded.Tag != spec.Tag || decoded.Port != spec.Port || decoded.Security != spec.Security {
		t.Errorf("decoded InboundSpec mismatch: %+v vs %+v", decoded, spec)
	}
	if len(decoded.ServerNames) != 1 || decoded.ServerNames[0] != "example.com" {
		t.Errorf("decoded ServerNames mismatch: %v", decoded.ServerNames)
	}
}

func TestOutboundSpecSerialization(t *testing.T) {
	spec := OutboundSpec{
		Tag:           "out-landing-01",
		Protocol:      "socks",
		ServerAddress: "10.0.0.2",
		ServerPort:    1080,
		Username:      "user1",
		Password:      "pass1",
	}

	data, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal OutboundSpec failed: %v", err)
	}

	var decoded OutboundSpec
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal OutboundSpec failed: %v", err)
	}

	if decoded.Tag != spec.Tag || decoded.ServerPort != 1080 || decoded.Protocol != "socks" {
		t.Errorf("decoded OutboundSpec mismatch: %+v", decoded)
	}
}

func TestRoutingRuleSpecSerialization(t *testing.T) {
	rule := RoutingRuleSpec{
		RuleTag:     "rule-exit-01",
		OutboundTag: "out-landing-01",
		InboundTags: []string{"in-443"},
		User:        []string{"regexp:@out-landing-01$"},
		Domain:      []string{"geosite:category-ads-all"},
	}

	data, err := json.Marshal(rule)
	if err != nil {
		t.Fatalf("marshal RoutingRuleSpec failed: %v", err)
	}

	var decoded RoutingRuleSpec
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal RoutingRuleSpec failed: %v", err)
	}

	if decoded.RuleTag != "rule-exit-01" || decoded.OutboundTag != "out-landing-01" {
		t.Errorf("decoded RoutingRuleSpec mismatch: %+v", decoded)
	}
	if len(decoded.User) != 1 || decoded.User[0] != "regexp:@out-landing-01$" {
		t.Errorf("decoded User rules mismatch: %v", decoded.User)
	}
}

func TestNodeConfigResponseSerialization(t *testing.T) {
	resp := Response[NodeConfigResponseData]{
		Code:    0,
		Message: "success",
		Data: NodeConfigResponseData{
			Revision: "1710000000100",
			Inbounds: []InboundSpec{
				{Tag: "in-443", Protocol: "vless", Port: 443},
			},
			Outbounds: []OutboundSpec{
				{Tag: "direct", Protocol: "freedom"},
			},
			Routing: RoutingConfigSpec{
				DomainStrategy: "AsIs",
				Rules: []RoutingRuleSpec{
					{RuleTag: "direct-rule", OutboundTag: "direct"},
				},
			},
		},
	}

	data, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal NodeConfigResponse failed: %v", err)
	}

	var decoded Response[NodeConfigResponseData]
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal NodeConfigResponse failed: %v", err)
	}

	if decoded.Code != 0 || decoded.Data.Revision != "1710000000100" {
		t.Errorf("decoded NodeConfigResponse mismatch: %+v", decoded)
	}
	if len(decoded.Data.Inbounds) != 1 || decoded.Data.Inbounds[0].Tag != "in-443" {
		t.Errorf("decoded Inbounds mismatch: %+v", decoded.Data.Inbounds)
	}
}

func TestHealthReportSerialization(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	req := HealthReportRequest{
		AgentVersion:  "1.0.0",
		XrayVersion:   "26.10.x",
		Hostname:      "line-hk-01",
		OverallStatus: "degraded",
		Dimensions: map[string]string{
			"inbound":  "healthy",
			"user":     "healthy",
			"outbound": "degraded",
			"routing":  "healthy",
		},
		Anomalies: []AuditAnomalyReport{
			{
				Dimension:   AuditDimOutbound,
				ResourceKey: "out-landing-01",
				ErrorType:   "missing",
				Detail:      "absent in xray",
				ObservedAt:  now,
			},
		},
		ObservedAt: now,
	}

	data, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal HealthReportRequest failed: %v", err)
	}

	var decoded HealthReportRequest
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal HealthReportRequest failed: %v", err)
	}

	if decoded.OverallStatus != "degraded" || len(decoded.Anomalies) != 1 {
		t.Errorf("decoded HealthReportRequest mismatch: %+v", decoded)
	}
	if decoded.Anomalies[0].Dimension != AuditDimOutbound || decoded.Anomalies[0].ErrorType != "missing" {
		t.Errorf("decoded anomaly mismatch: %+v", decoded.Anomalies[0])
	}
}
