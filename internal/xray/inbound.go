package xray

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/xtls/xray-core/app/proxyman"
	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	"github.com/xtls/xray-core/proxy/trojan"
	vlessInbound "github.com/xtls/xray-core/proxy/vless/inbound"
	vmessInbound "github.com/xtls/xray-core/proxy/vmess/inbound"
	"github.com/xtls/xray-core/transport/internet"
	realityTransport "github.com/xtls/xray-core/transport/internet/reality"
	tlsTransport "github.com/xtls/xray-core/transport/internet/tls"

	"github.com/qualvey/xgent/internal/model"
)

func buildInboundHandlerConfig(spec *model.InboundSpec) (*core.InboundHandlerConfig, error) {
	if spec == nil {
		return nil, fmt.Errorf("inbound spec cannot be nil")
	}

	listenAddr := spec.Listen
	if listenAddr == "" {
		listenAddr = "0.0.0.0"
	}

	rc := &proxyman.ReceiverConfig{
		PortList: &net.PortList{
			Range: []*net.PortRange{net.SinglePortRange(net.Port(spec.Port))},
		},
		Listen: net.NewIPOrDomain(net.ParseAddress(listenAddr)),
	}

	if spec.Network != "" || spec.Security != "" {
		streamCfg := &internet.StreamConfig{
			ProtocolName: spec.Network,
		}
		if strings.EqualFold(spec.Security, "tls") {
			streamCfg.SecurityType = "tls"
			tlsCfg := &tlsTransport.Config{}
			if len(spec.ServerNames) > 0 {
				tlsCfg.ServerName = spec.ServerNames[0]
			}
			if spec.CertFile != "" && spec.KeyFile != "" {
				tlsCfg.Certificate = []*tlsTransport.Certificate{
					{
						CertificatePath: spec.CertFile,
						KeyPath:         spec.KeyFile,
						Usage:           tlsTransport.Certificate_ENCIPHERMENT,
					},
				}
			}
			streamCfg.SecuritySettings = append(streamCfg.SecuritySettings, serial.ToTypedMessage(tlsCfg))
		} else if strings.EqualFold(spec.Security, "reality") {
			streamCfg.SecurityType = "reality"
			destStr := spec.Dest
			destType := "tcp"
			if strings.HasPrefix(destStr, "@") || strings.HasPrefix(destStr, "/") {
				destType = "unix"
			}
			realityCfg := &realityTransport.Config{
				Dest:        destStr,
				Type:        destType,
				ServerNames: spec.ServerNames,
			}
			if spec.PrivateKey != "" {
				// Reality private key is base64 (RawURLEncoding or StdEncoding, 32 bytes)
				privBytes, err := base64.RawURLEncoding.DecodeString(spec.PrivateKey)
				if err != nil {
					privBytes, err = base64.StdEncoding.DecodeString(spec.PrivateKey)
				}
				if err == nil && len(privBytes) == 32 {
					realityCfg.PrivateKey = privBytes
				} else {
					realityCfg.PrivateKey = []byte(spec.PrivateKey)
				}
			}
			for _, sid := range spec.ShortIDs {
				sidBytes, err := hex.DecodeString(sid)
				if err == nil && len(sidBytes) <= 8 {
					realityCfg.ShortIds = append(realityCfg.ShortIds, sidBytes)
				} else {
					realityCfg.ShortIds = append(realityCfg.ShortIds, []byte(sid))
				}
			}
			streamCfg.SecuritySettings = append(streamCfg.SecuritySettings, serial.ToTypedMessage(realityCfg))
		}
		rc.StreamSettings = streamCfg
	}

	var proxyMsg *serial.TypedMessage
	switch strings.ToLower(spec.Protocol) {
	case "vless":
		proxyMsg = serial.ToTypedMessage(&vlessInbound.Config{
			Decryption: "none",
		})
	case "trojan":
		proxyMsg = serial.ToTypedMessage(&trojan.ServerConfig{})
	case "shadowsocks":
		proxyMsg = serial.ToTypedMessage(&shadowsocks.ServerConfig{
			Network: []net.Network{net.Network_TCP, net.Network_UDP},
		})
	case "vmess":
		proxyMsg = serial.ToTypedMessage(&vmessInbound.Config{})
	default:
		return nil, fmt.Errorf("unsupported inbound protocol: %s", spec.Protocol)
	}

	return &core.InboundHandlerConfig{
		Tag:              spec.Tag,
		ReceiverSettings: serial.ToTypedMessage(rc),
		ProxySettings:    proxyMsg,
	}, nil
}

func (m *Manager) AddInbound(ctx context.Context, spec *model.InboundSpec) error {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return ErrHandlerNotConnected
	}

	if spec == nil {
		return fmt.Errorf("inbound spec cannot be nil")
	}

	inboundCfg, err := buildInboundHandlerConfig(spec)
	if err != nil {
		return err
	}

	start := time.Now()
	_, err = client.AddInbound(ctx, &proxymanCmd.AddInboundRequest{Inbound: inboundCfg})
	duration := time.Since(start)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "already exists") {
			return fmt.Errorf("inbound already exists: %w", err)
		}
		return fmt.Errorf("failed to add inbound %s: %w", spec.Tag, err)
	}

	slog.Info("xray inbound added",
		slog.String("tag", spec.Tag),
		slog.String("protocol", spec.Protocol),
		slog.Int("port", spec.Port),
		slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
	)
	return nil
}

func (m *Manager) RemoveInbound(ctx context.Context, tag string) error {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return ErrHandlerNotConnected
	}

	start := time.Now()
	_, err := client.RemoveInbound(ctx, &proxymanCmd.RemoveInboundRequest{Tag: tag})
	duration := time.Since(start)
	if err != nil {
		errStr := strings.ToLower(err.Error())
		if strings.Contains(errStr, "not found") || strings.Contains(errStr, "does not exist") {
			return nil
		}
		return fmt.Errorf("failed to remove inbound %s: %w", tag, err)
	}

	slog.Info("xray inbound removed",
		slog.String("tag", tag),
		slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
	)
	return nil
}

func (m *Manager) ListInbounds(ctx context.Context) ([]model.XrayInboundInfo, error) {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return nil, ErrHandlerNotConnected
	}

	resp, err := client.ListInbounds(ctx, &proxymanCmd.ListInboundsRequest{})
	if err != nil {
		return nil, fmt.Errorf("failed to list inbounds: %w", err)
	}

	var results []model.XrayInboundInfo
	for _, in := range resp.GetInbounds() {
		if in == nil || in.Tag == "" {
			continue
		}
		protoType := ""
		if in.ProxySettings != nil {
			protoType = decodeProtocolFromType(in.ProxySettings.GetType())
		}
		info := model.XrayInboundInfo{
			Tag:      in.Tag,
			Protocol: protoType,
		}

		if in.ReceiverSettings != nil {
			inst, err := in.ReceiverSettings.GetInstance()
			if err == nil {
				if rc, ok := inst.(*proxyman.ReceiverConfig); ok {
					if rc.Listen != nil {
						info.Listen = rc.Listen.AsAddress().String()
					}
					if rc.PortList != nil && len(rc.PortList.Range) > 0 {
						info.Port = int(rc.PortList.Range[0].From)
					}
					if rc.StreamSettings != nil {
						info.Network = rc.StreamSettings.ProtocolName
						info.Security = rc.StreamSettings.SecurityType
					}
				}
			}
		}
		results = append(results, info)
	}
	return results, nil
}
