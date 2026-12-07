package xray

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	routerCmd "github.com/xtls/xray-core/app/router/command"
	statsCmd "github.com/xtls/xray-core/app/stats/command"
)

var (
	ErrNotConnected        = errors.New("xray client is not connected")
	ErrHandlerNotConnected = errors.New("xray handler client is not connected")
	ErrStatsNotConnected   = errors.New("xray stats client is not connected")
	ErrRouterNotConnected  = errors.New("xray router client is not connected")
)

type Manager struct {
	grpcAddr       string
	healthCheckSec int

	mu            sync.RWMutex
	conn          *grpc.ClientConn
	handlerClient proxymanCmd.HandlerServiceClient
	statsClient   statsCmd.StatsServiceClient
	routerClient  routerCmd.RoutingServiceClient

	onReconnect []func()
	restartFunc func()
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
	if cb == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onReconnect = append(m.onReconnect, cb)
}

// SetRestartFunc registers a best-effort restart hook (supervisor.Restart)
// invoked by the health watcher before reconnect attempts.
func (m *Manager) SetRestartFunc(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.restartFunc = fn
}

func (m *Manager) runRestartFunc() {
	m.mu.RLock()
	fn := m.restartFunc
	m.mu.RUnlock()
	if fn == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	fn()
}

func (m *Manager) triggerOnReconnect() {
	m.mu.RLock()
	callbacks := append([]func(){}, m.onReconnect...)
	m.mu.RUnlock()

	for _, cb := range callbacks {
		if cb != nil {
			go cb()
		}
	}
}

func (m *Manager) Connect(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.conn != nil {
		_ = m.conn.Close()
		m.conn = nil
		m.handlerClient = nil
		m.statsClient = nil
		m.routerClient = nil
	}

	start := time.Now()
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
	m.routerClient = routerCmd.NewRoutingServiceClient(conn)
	slog.Debug("xray grpc channel established",
		slog.String("grpc_addr", m.grpcAddr),
		slog.Float64("duration_ms", float64(time.Since(start).Microseconds())/1000.0),
	)
	return nil
}

func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.conn != nil {
		err := m.conn.Close()
		m.conn = nil
		m.handlerClient = nil
		m.statsClient = nil
		m.routerClient = nil
		return err
	}
	return nil
}
