package xray

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	"github.com/xtls/xray-core/proxy/trojan"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vmess"

	"github.com/qualvey/xgent/internal/logger"
	"github.com/qualvey/xgent/internal/model"
)

func buildProtoUser(u *model.LocalUserState) (*protocol.User, error) {
	if u == nil {
		return nil, fmt.Errorf("user state cannot be nil")
	}

	var typedAccount *serial.TypedMessage
	scheme := strings.ToLower(u.Scheme)

	switch scheme {
	case "vless":
		if u.UUID == "" {
			return nil, fmt.Errorf("uuid is required for vless")
		}
		typedAccount = serial.ToTypedMessage(&vless.Account{
			Id:         u.UUID,
			Flow:       u.Flow,
			Encryption: "none",
		})

	case "vmess":
		if u.UUID == "" {
			return nil, fmt.Errorf("uuid is required for vmess")
		}
		typedAccount = serial.ToTypedMessage(&vmess.Account{
			Id: u.UUID,
			SecuritySettings: &protocol.SecurityConfig{
				Type: protocol.SecurityType_AUTO,
			},
		})

	case "trojan":
		if u.Password == "" {
			return nil, fmt.Errorf("password is required for trojan")
		}
		typedAccount = serial.ToTypedMessage(&trojan.Account{
			Password: u.Password,
		})

	case "shadowsocks":
		if u.Password == "" {
			return nil, fmt.Errorf("password is required for shadowsocks")
		}
		cipher := shadowsocks.CipherType_CHACHA20_POLY1305
		if u.Cipher != "" {
			upperCipher := strings.ToUpper(strings.ReplaceAll(u.Cipher, "-", "_"))
			if v, ok := shadowsocks.CipherType_value[upperCipher]; ok {
				cipher = shadowsocks.CipherType(v)
			}
		}
		typedAccount = serial.ToTypedMessage(&shadowsocks.Account{
			Password:   u.Password,
			CipherType: cipher,
		})

	default:
		return nil, fmt.Errorf("unsupported protocol scheme: %s", u.Scheme)
	}

	return &protocol.User{
		Level:   0,
		Email:   u.Email,
		Account: typedAccount,
	}, nil
}

func (m *Manager) buildProtoUser(u *model.LocalUserState) (*protocol.User, error) {
	return buildProtoUser(u)
}

// AddUser calls AlterInbound(AddUserOperation)
func (m *Manager) AddUser(ctx context.Context, inboundTag string, u *model.LocalUserState) error {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return ErrHandlerNotConnected
	}

	if u == nil {
		return fmt.Errorf("user state cannot be nil")
	}

	protoUser, err := buildProtoUser(u)
	if err != nil {
		return err
	}

	op := serial.ToTypedMessage(&proxymanCmd.AddUserOperation{
		User: protoUser,
	})

	start := time.Now()
	_, err = client.AlterInbound(ctx, &proxymanCmd.AlterInboundRequest{
		Tag:       inboundTag,
		Operation: op,
	})
	duration := time.Since(start)

	if err != nil {
		// If error is account already exists, consider whether caller wants to overwrite
		if strings.Contains(strings.ToLower(err.Error()), "already exists") {
			return fmt.Errorf("account already exists: %w", err)
		}
		return fmt.Errorf("failed to add user %s to inbound %s: %w", u.Email, inboundTag, err)
	}

	slog.Debug("xray rpc call completed",
		slog.String("method", "AlterInbound/AddUser"),
		slog.String("inbound_tag", inboundTag),
		slog.String("email", logger.MaskUser(u.Email)),
		slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
	)

	return nil
}

// RemoveUser calls AlterInbound(RemoveUserOperation)
func (m *Manager) RemoveUser(ctx context.Context, inboundTag string, email string) error {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return ErrHandlerNotConnected
	}

	op := serial.ToTypedMessage(&proxymanCmd.RemoveUserOperation{
		Email: email,
	})

	start := time.Now()
	_, err := client.AlterInbound(ctx, &proxymanCmd.AlterInboundRequest{
		Tag:       inboundTag,
		Operation: op,
	})
	duration := time.Since(start)

	if err != nil {
		errStr := strings.ToLower(err.Error())
		// §8: Remove 不存在 -> 视为成功
		if strings.Contains(errStr, "not found") || strings.Contains(errStr, "does not exist") {
			slog.Debug("xray rpc user already absent",
				slog.String("method", "AlterInbound/RemoveUser"),
				slog.String("inbound_tag", inboundTag),
				slog.String("email", logger.MaskUser(email)),
				slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
			)
			return nil
		}
		return fmt.Errorf("failed to remove user %s from inbound %s: %w", email, inboundTag, err)
	}

	slog.Debug("xray rpc call completed",
		slog.String("method", "AlterInbound/RemoveUser"),
		slog.String("inbound_tag", inboundTag),
		slog.String("email", logger.MaskUser(email)),
		slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
	)

	return nil
}

// UpsertUser implements §6 & §8:
// If user already exists or forceRecreate is set, atomically remove and re-add.
func (m *Manager) UpsertUser(ctx context.Context, inboundTag string, u *model.LocalUserState, forceRecreate bool) error {
	if u == nil {
		return fmt.Errorf("user state cannot be nil")
	}

	if forceRecreate {
		_ = m.RemoveUser(ctx, inboundTag, u.Email)
		return m.AddUser(ctx, inboundTag, u)
	}

	err := m.AddUser(ctx, inboundTag, u)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "already exists") {
			// Account already exists in Xray, recreate to guarantee updated credentials
			_ = m.RemoveUser(ctx, inboundTag, u.Email)
			return m.AddUser(ctx, inboundTag, u)
		}
		return err
	}
	return nil
}

// ListInboundUsers 拉取指定 inbound 的全部实际用户快照（合规巡检 audit 用）。
// 基于 HandlerService.GetInboundUsers（空 email = 全量）。返回前过滤空 email 条目，
// 凭据原文仅用于内存比对，调用方禁止打入日志（传出前已由日志层脱敏的只有 email）。
func (m *Manager) ListInboundUsers(ctx context.Context, tag string) ([]model.XrayUserInfo, error) {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return nil, ErrHandlerNotConnected
	}

	resp, err := client.GetInboundUsers(ctx, &proxymanCmd.GetInboundUserRequest{Tag: tag})
	if err != nil {
		return nil, fmt.Errorf("get inbound users for %s failed: %w", tag, err)
	}

	out := make([]model.XrayUserInfo, 0, len(resp.GetUsers()))
	for _, u := range resp.GetUsers() {
		if u == nil || u.Email == "" {
			continue
		}
		out = append(out, decodeXrayUser(u))
	}
	return out, nil
}

// decodeXrayUser 将 proto user 解码为可比对快照；未知协议/解码失败时 Scheme 置 unknown。
func decodeXrayUser(u *protocol.User) model.XrayUserInfo {
	if u == nil {
		return model.XrayUserInfo{Scheme: "unknown"}
	}
	info := model.XrayUserInfo{Email: u.Email, Scheme: "unknown"}
	if u.Account == nil {
		return info
	}
	acct, err := u.Account.GetInstance()
	if err != nil {
		return info
	}
	switch a := acct.(type) {
	case *vless.Account:
		info.Scheme = "vless"
		info.UUID = a.GetId()
		info.Flow = a.GetFlow()
	case *vmess.Account:
		info.Scheme = "vmess"
		info.UUID = a.GetId()
	case *trojan.Account:
		info.Scheme = "trojan"
		info.Password = a.GetPassword()
	case *shadowsocks.Account:
		info.Scheme = "shadowsocks"
		info.Password = a.GetPassword()
		info.Cipher = a.GetCipherType().String()
	}
	return info
}
