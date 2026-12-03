package xray

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/xtls/xray-core/app/router"
	routerCmd "github.com/xtls/xray-core/app/router/command"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"

	"github.com/qualvey/xgent/internal/model"
)

func buildRoutingRule(spec *model.RoutingRuleSpec) (*router.RoutingRule, error) {
	if spec == nil {
		return nil, fmt.Errorf("routing rule spec cannot be nil")
	}

	r := &router.RoutingRule{
		RuleTag:    spec.RuleTag,
		TargetTag:  &router.RoutingRule_Tag{Tag: spec.OutboundTag},
		InboundTag: spec.InboundTags,
		UserEmail:  spec.User,
		Protocol:   spec.Protocol,
	}

	for _, d := range spec.Domain {
		dType := router.Domain_Plain
		val := d
		if strings.HasPrefix(d, "domain:") {
			dType = router.Domain_Domain
			val = strings.TrimPrefix(d, "domain:")
		} else if strings.HasPrefix(d, "full:") {
			dType = router.Domain_Full
			val = strings.TrimPrefix(d, "full:")
		} else if strings.HasPrefix(d, "regexp:") {
			dType = router.Domain_Regex
			val = strings.TrimPrefix(d, "regexp:")
		} else if strings.HasPrefix(d, "geosite:") {
			dType = router.Domain_Plain
		}
		r.Domain = append(r.Domain, &router.Domain{
			Type:  dType,
			Value: val,
		})
	}

	for _, ipStr := range spec.IP {
		if strings.HasPrefix(ipStr, "geoip:") {
			r.Geoip = append(r.Geoip, &router.GeoIP{
				CountryCode: strings.ToUpper(strings.TrimPrefix(ipStr, "geoip:")),
			})
		} else if ip, ipNet, err := net.ParseCIDR(ipStr); err == nil {
			ones, _ := ipNet.Mask.Size()
			parsedIP := ip
			if v4 := ip.To4(); v4 != nil {
				parsedIP = v4
			}
			r.Geoip = append(r.Geoip, &router.GeoIP{
				Cidr: []*router.CIDR{
					{
						Ip:     parsedIP,
						Prefix: uint32(ones),
					},
				},
			})
		} else {
			parsedIP := net.ParseIP(ipStr)
			if parsedIP != nil {
				prefix := uint32(128)
				if v4 := parsedIP.To4(); v4 != nil {
					parsedIP = v4
					prefix = 32
				}
				r.Geoip = append(r.Geoip, &router.GeoIP{
					Cidr: []*router.CIDR{
						{
							Ip:     parsedIP,
							Prefix: prefix,
						},
					},
				})
			}
		}
	}

	return r, nil
}

func (m *Manager) AddRoutingRule(ctx context.Context, rule *model.RoutingRuleSpec) error {
	m.mu.RLock()
	client := m.routerClient
	m.mu.RUnlock()

	if client == nil {
		return ErrRouterNotConnected
	}

	if rule == nil {
		return fmt.Errorf("routing rule spec cannot be nil")
	}

	r, err := buildRoutingRule(rule)
	if err != nil {
		return err
	}

	start := time.Now()
	_, err = client.AddRule(ctx, &routerCmd.AddRuleRequest{
		Config:       serial.ToTypedMessage(r),
		ShouldAppend: true,
	})
	duration := time.Since(start)
	if err != nil {
		return fmt.Errorf("failed to add routing rule %s: %w", rule.RuleTag, err)
	}

	slog.Info("xray routing rule added",
		slog.String("rule_tag", rule.RuleTag),
		slog.String("outbound_tag", rule.OutboundTag),
		slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
	)
	return nil
}

func (m *Manager) RemoveRoutingRule(ctx context.Context, ruleTag string) error {
	m.mu.RLock()
	client := m.routerClient
	m.mu.RUnlock()

	if client == nil {
		return ErrRouterNotConnected
	}

	start := time.Now()
	_, err := client.RemoveRule(ctx, &routerCmd.RemoveRuleRequest{RuleTag: ruleTag})
	duration := time.Since(start)
	if err != nil {
		errStr := strings.ToLower(err.Error())
		if strings.Contains(errStr, "not found") || strings.Contains(errStr, "does not exist") {
			return nil
		}
		return fmt.Errorf("failed to remove routing rule %s: %w", ruleTag, err)
	}

	slog.Info("xray routing rule removed",
		slog.String("rule_tag", ruleTag),
		slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
	)
	return nil
}

func (m *Manager) ListRoutingRules(ctx context.Context) ([]model.XrayRoutingRuleInfo, error) {
	m.mu.RLock()
	client := m.routerClient
	m.mu.RUnlock()

	if client == nil {
		return nil, ErrRouterNotConnected
	}

	resp, err := client.ListRule(ctx, &routerCmd.ListRuleRequest{})
	if err != nil {
		return nil, fmt.Errorf("failed to list routing rules: %w", err)
	}

	var results []model.XrayRoutingRuleInfo
	for _, r := range resp.GetRules() {
		if r == nil {
			continue
		}
		results = append(results, model.XrayRoutingRuleInfo{
			RuleTag:     r.GetRuleTag(),
			OutboundTag: r.GetTag(),
		})
	}
	return results, nil
}

func decodeProtocolFromType(typeURL string) string {
	lower := strings.ToLower(typeURL)
	switch {
	case strings.Contains(lower, "vless"):
		return "vless"
	case strings.Contains(lower, "vmess"):
		return "vmess"
	case strings.Contains(lower, "trojan"):
		return "trojan"
	case strings.Contains(lower, "shadowsocks"):
		return "shadowsocks"
	case strings.Contains(lower, "freedom"):
		return "freedom"
	case strings.Contains(lower, "blackhole"):
		return "blackhole"
	case strings.Contains(lower, "socks"):
		return "socks"
	default:
		return "unknown"
	}
}
