package xray

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"

	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	statsCmd "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	"github.com/xtls/xray-core/proxy/trojan"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vmess"

	agentSync "xray-agent/internal/sync"
)

type Manager struct {
	grpcAddr       string
	healthCheckSec int

	mu            sync.RWMutex
	conn          *grpc.ClientConn
	handlerClient proxymanCmd.HandlerServiceClient
	statsClient   statsCmd.StatsServiceClient

	onReconnect []func()
}

func NewManager(grpcAddr string, healthCheckSec int) *Manager {
	if healthCheckSec <= 0 {
		healthCheckSec = 5
	}
	return &Manager{
		grpcAddr:       grpcAddr,
		healthCheckSec: healthCheckSec,
	}
}

func (m *Manager) RegisterOnReconnect(cb func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onReconnect = append(m.onReconnect, cb)
}

func (m *Manager) Connect(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.conn != nil {
		_ = m.conn.Close()
	}

	conn, err := grpc.DialContext(ctx, m.grpcAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("failed to connect to xray gRPC at %s: %w", m.grpcAddr, err)
	}

	m.conn = conn
	m.handlerClient = proxymanCmd.NewHandlerServiceClient(conn)
	m.statsClient = statsCmd.NewStatsServiceClient(conn)
	return nil
}

func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.conn != nil {
		return m.conn.Close()
	}
	return nil
}

func (m *Manager) IsHealthy() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.conn == nil {
		return false
	}
	state := m.conn.GetState()
	return state == connectivity.Ready || state == connectivity.Idle
}

// StartHealthWatcher monitors gRPC connection and triggers onReconnect callbacks when Xray recovers
func (m *Manager) StartHealthWatcher(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(m.healthCheckSec) * time.Second)
	defer ticker.Stop()

	wasDown := false

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.mu.RLock()
			conn := m.conn
			m.mu.RUnlock()

			if conn == nil {
				wasDown = true
				_ = m.Connect(ctx)
				continue
			}

			// Try quick probe
			ctxTimeout, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, err := m.handlerClient.GetInboundUsersCount(ctxTimeout, &proxymanCmd.GetInboundUserRequest{})
			cancel()

			if err != nil {
				// Xray may have restarted or crashed
				wasDown = true
			} else if wasDown {
				// Successfully recovered from downtime
				wasDown = false
				m.mu.RLock()
				callbacks := append([]func(){}, m.onReconnect...)
				m.mu.RUnlock()

				for _, cb := range callbacks {
					go cb()
				}
			}
		}
	}
}

func (m *Manager) buildProtoUser(u *agentSync.LocalUserState) (*protocol.User, error) {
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

// AddUser calls AlterInbound(AddUserOperation)
func (m *Manager) AddUser(ctx context.Context, inboundTag string, u *agentSync.LocalUserState) error {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return fmt.Errorf("xray handler client is not connected")
	}

	protoUser, err := m.buildProtoUser(u)
	if err != nil {
		return err
	}

	op := serial.ToTypedMessage(&proxymanCmd.AddUserOperation{
		User: protoUser,
	})

	_, err = client.AlterInbound(ctx, &proxymanCmd.AlterInboundRequest{
		Tag:       inboundTag,
		Operation: op,
	})
	if err != nil {
		// If error is account already exists, consider whether caller wants to overwrite
		if strings.Contains(strings.ToLower(err.Error()), "already exists") {
			return fmt.Errorf("account already exists: %w", err)
		}
		return fmt.Errorf("failed to add user %s to inbound %s: %w", u.Email, inboundTag, err)
	}

	return nil
}

// RemoveUser calls AlterInbound(RemoveUserOperation)
func (m *Manager) RemoveUser(ctx context.Context, inboundTag string, email string) error {
	m.mu.RLock()
	client := m.handlerClient
	m.mu.RUnlock()

	if client == nil {
		return fmt.Errorf("xray handler client is not connected")
	}

	op := serial.ToTypedMessage(&proxymanCmd.RemoveUserOperation{
		Email: email,
	})

	_, err := client.AlterInbound(ctx, &proxymanCmd.AlterInboundRequest{
		Tag:       inboundTag,
		Operation: op,
	})
	if err != nil {
		errStr := strings.ToLower(err.Error())
		// §8: Remove 不存在 -> 视为成功
		if strings.Contains(errStr, "not found") || strings.Contains(errStr, "does not exist") {
			return nil
		}
		return fmt.Errorf("failed to remove user %s from inbound %s: %w", email, inboundTag, err)
	}

	return nil
}

// UpsertUser implements §6 & §8:
// If user already exists or forceRecreate is set, atomically remove and re-add.
func (m *Manager) UpsertUser(ctx context.Context, inboundTag string, u *agentSync.LocalUserState, forceRecreate bool) error {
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

// QueryTraffic queries user traffic stats using StatsService
func (m *Manager) QueryTraffic(ctx context.Context, pattern string, reset bool) (map[string]int64, error) {
	m.mu.RLock()
	client := m.statsClient
	m.mu.RUnlock()

	if client == nil {
		return nil, fmt.Errorf("xray stats client is not connected")
	}

	resp, err := client.QueryStats(ctx, &statsCmd.QueryStatsRequest{
		Pattern: pattern,
		Reset_:  reset,
	})
	if err != nil {
		return nil, fmt.Errorf("query stats failed: %w", err)
	}

	result := make(map[string]int64)
	for _, stat := range resp.Stat {
		result[stat.Name] = stat.Value
	}
	return result, nil
}
