package xray

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/xtls/xray-core/app/proxyman"
	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/proxy/blackhole"
	"github.com/xtls/xray-core/proxy/freedom"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	"github.com/xtls/xray-core/proxy/socks"

	"github.com/qualvey/xgent/internal/model"
)

func buildOutboundHandlerConfig(spec *model.OutboundSpec) (*core.OutboundHandlerConfig, error) {
	if spec == nil {
		return nil, fmt.Errorf("outbound spec cannot be nil")
	}

	var proxyMsg *serial.TypedMessage
	switch strings.ToLower(spec.Protocol) {
	case "freedom", "":
		proxyMsg = serial.ToTypedMessage(&freedom.Config{})
	case "blackhole":
		proxyMsg = serial.ToTypedMessage(&blackhole.Config{})
	case "socks":
		serverAddr := spec.ServerAddress
		if serverAddr == "" {
			serverAddr = "127.0.0.1"
		}
		endpoint := &protocol.ServerEndpoint{
			Address: net.NewIPOrDomain(net.ParseAddress(serverAddr)),
			Port:    uint32(spec.ServerPort),
		}
		if spec.Username != "" || spec.Password != "" {
			endpoint.User = &protocol.User{
				Account: serial.ToTypedMessage(&socks.Account{
					Username: spec.Username,
					Password: spec.Password,
				}),
			}
		}
		proxyMsg = serial.ToTypedMessage(&socks.ClientConfig{
			Server: endpoint,
		})
	case "shadowsocks":
		serverAddr := spec.ServerAddress
		if serverAddr == "" {
			serverAddr = "127.0.0.1"
		}
		cipher := shadowsocks.CipherType_CHACHA20_POLY1305
		if spec.Cipher != "" {
			upper := strings.ToUpper(strings.ReplaceAll(spec.Cipher, "-", "_"))
			if v, ok := shadowsocks.CipherType_value[upper]; ok {
				cipher = shadowsocks.CipherType(v)
			}
		}
		endpoint := &protocol.ServerEndpoint{
			Address: net.NewIPOrDomain(net.ParseAddress(serverAddr)),
			Port:    uint32(spec.ServerPort),
			User: &protocol.User{
				Account: serial.ToTypedMessage(&shadowsocks.Account{
					Password:   spec.Password,
					CipherType: cipher,
				}),
			},
		}
		proxyMsg = serial.ToTypedMessage(&shadowsocks.ClientConfig{
			Server: endpoint,
		})
	default:
		proxyMsg = serial.ToTypedMessage(&freedom.Config{})
	}

	cfg := &core.OutboundHandlerConfig{
		Tag:           spec.Tag,
		ProxySettings: proxyMsg,
	}

	if spec.SendThrough != "" {
		cfg.SenderSettings = serial.ToTypedMessage(&proxyman.SenderConfig{
			Via: net.NewIPOrDomain(net.ParseAddress(spec.SendThrough)),
		})
	}

	return cfg, nil
}

func (m *Manager) AddOutbound(ctx context.Context, spec *model.OutboundSpec) error {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return ErrHandlerNotConnected
	}

	if spec == nil {
		return fmt.Errorf("outbound spec cannot be nil")
	}

	outboundCfg, err := buildOutboundHandlerConfig(spec)
	if err != nil {
		return err
	}

	start := time.Now()
	_, err = client.AddOutbound(ctx, &proxymanCmd.AddOutboundRequest{Outbound: outboundCfg})
	duration := time.Since(start)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "already exists") {
			return fmt.Errorf("outbound already exists: %w", err)
		}
		return fmt.Errorf("failed to add outbound %s: %w", spec.Tag, err)
	}

	slog.Info("xray outbound added",
		slog.String("tag", spec.Tag),
		slog.String("protocol", spec.Protocol),
		slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
	)
	return nil
}

func (m *Manager) RemoveOutbound(ctx context.Context, tag string) error {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return ErrHandlerNotConnected
	}

	start := time.Now()
	_, err := client.RemoveOutbound(ctx, &proxymanCmd.RemoveOutboundRequest{Tag: tag})
	duration := time.Since(start)
	if err != nil {
		errStr := strings.ToLower(err.Error())
		if strings.Contains(errStr, "not found") || strings.Contains(errStr, "does not exist") {
			return nil
		}
		return fmt.Errorf("failed to remove outbound %s: %w", tag, err)
	}

	slog.Info("xray outbound removed",
		slog.String("tag", tag),
		slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
	)
	return nil
}

func (m *Manager) ListOutbounds(ctx context.Context) ([]model.XrayOutboundInfo, error) {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return nil, ErrHandlerNotConnected
	}

	resp, err := client.ListOutbounds(ctx, &proxymanCmd.ListOutboundsRequest{})
	if err != nil {
		return nil, fmt.Errorf("failed to list outbounds: %w", err)
	}

	var results []model.XrayOutboundInfo
	for _, out := range resp.GetOutbounds() {
		if out == nil || out.Tag == "" {
			continue
		}
		protoType := ""
		info := model.XrayOutboundInfo{
			Tag: out.Tag,
		}
		if out.ProxySettings != nil {
			protoType = decodeProtocolFromType(out.ProxySettings.GetType())
			info.Protocol = protoType
			if inst, err := out.ProxySettings.GetInstance(); err == nil {
				if sc, ok := inst.(*socks.ClientConfig); ok && sc.Server != nil {
					if sc.Server.Address != nil {
						info.ServerAddress = sc.Server.Address.AsAddress().String()
					}
					info.ServerPort = int(sc.Server.Port)
				} else if ss, ok := inst.(*shadowsocks.ClientConfig); ok && ss.Server != nil {
					if ss.Server.Address != nil {
						info.ServerAddress = ss.Server.Address.AsAddress().String()
					}
					info.ServerPort = int(ss.Server.Port)
				}
			}
		}
		results = append(results, info)
	}
	return results, nil
}
