package xray

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc/connectivity"

	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	statsCmd "github.com/xtls/xray-core/app/stats/command"
)

func (m *Manager) IsHealthy() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.conn == nil {
		return false
	}
	state := m.conn.GetState()
	return state == connectivity.Ready || state == connectivity.Idle
}

// probeWithUptime checks both HandlerService and StatsService, returning Xray process uptime
func (m *Manager) probeWithUptime(ctx context.Context) (uint32, error) {
	m.mu.RLock()
	hc := m.handlerClient
	sc := m.statsClient
	m.mu.RUnlock()

	if hc == nil || sc == nil {
		return 0, ErrNotConnected
	}

	if hc != nil {
		if _, err := hc.ListInbounds(ctx, &proxymanCmd.ListInboundsRequest{IsOnlyTags: true}); err != nil {
			return 0, err
		}
	}

	if sc != nil {
		resp, err := sc.GetSysStats(ctx, &statsCmd.SysStatsRequest{})
		if err != nil {
			return 0, err
		}
		return resp.Uptime, nil
	}

	return 0, nil
}

// Probe checks whether the Xray gRPC service is responding
func (m *Manager) Probe(ctx context.Context) error {
	_, err := m.probeWithUptime(ctx)
	return err
}

// StartHealthWatcher monitors gRPC connection and triggers onReconnect callbacks when Xray recovers
func (m *Manager) StartHealthWatcher(ctx context.Context) {
	checkInterval := time.Duration(m.healthCheckSec) * time.Second
	if checkInterval <= 0 {
		checkInterval = 5 * time.Second
	}
	if checkInterval < time.Second {
		checkInterval = time.Second
	}
	if checkInterval > 300*time.Second {
		checkInterval = 300 * time.Second
	}
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	stateChanged := make(chan struct{}, 1)

	// Goroutine to monitor real-time gRPC connection state changes (§8.1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			m.mu.RLock()
			conn := m.conn
			m.mu.RUnlock()

			if conn == nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(200 * time.Millisecond):
					continue
				}
			}

			currentState := conn.GetState()
			if currentState == connectivity.Shutdown {
				select {
				case <-ctx.Done():
					return
				case <-time.After(200 * time.Millisecond):
					continue
				}
			}

			if currentState != connectivity.Ready && currentState != connectivity.Idle {
				select {
				case stateChanged <- struct{}{}:
				default:
				}
			}

			if !conn.WaitForStateChange(ctx, currentState) {
				return
			}

			select {
			case stateChanged <- struct{}{}:
			default:
			}
		}
	}()

	wasDown := false
	var lastUptime uint32 = 0

	for {
		select {
		case <-ctx.Done():
			return
		case <-stateChanged:
		case <-ticker.C:
		}

		m.mu.RLock()
		conn := m.conn
		m.mu.RUnlock()

		if conn == nil {
			if !wasDown {
				wasDown = true
				slog.Warn("xray health probe detected gRPC disconnection, triggering reconnect",
					slog.String("grpc_addr", m.grpcAddr),
				)
				go m.runRestartFunc()
			}
			connectCtx, connectCancel := context.WithTimeout(ctx, 2*time.Second)
			_ = m.Connect(connectCtx)
			connectCancel()
			continue
		}

		state := conn.GetState()
		if state == connectivity.TransientFailure || state == connectivity.Shutdown {
			if !wasDown {
				wasDown = true
				slog.Warn("xray health probe detected gRPC disconnection, triggering reconnect",
					slog.String("grpc_addr", m.grpcAddr),
					slog.String("state", state.String()),
				)
				go m.runRestartFunc()
			}
			connectCtx, connectCancel := context.WithTimeout(ctx, 2*time.Second)
			_ = m.Connect(connectCtx)
			connectCancel()
			continue
		}

		// Quick probe with timeout
		start := time.Now()
		ctxTimeout, cancel := context.WithTimeout(ctx, 2*time.Second)
		uptime, err := m.probeWithUptime(ctxTimeout)
		cancel()
		duration := time.Since(start)

		if err != nil {
			if !wasDown {
				wasDown = true
				slog.Warn("xray health probe detected gRPC disconnection, triggering reconnect",
					slog.String("grpc_addr", m.grpcAddr),
					slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
					slog.Any("error", err),
				)
				go m.runRestartFunc()
			}
			connectCtx, connectCancel := context.WithTimeout(ctx, 2*time.Second)
			_ = m.Connect(connectCtx)
			connectCancel()
		} else {
			slog.Debug("xray health probe succeeded",
				slog.String("grpc_addr", m.grpcAddr),
				slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
			)

			restartDetected := false
			if lastUptime > 0 && uptime < lastUptime {
				restartDetected = true
				slog.Warn("xray health probe detected process restart (uptime reset)",
					slog.Uint64("previous_uptime_sec", uint64(lastUptime)),
					slog.Uint64("current_uptime_sec", uint64(uptime)),
				)
			}
			lastUptime = uptime

			if wasDown || restartDetected {
				wasDown = false
				slog.Info("xray connection recovered from downtime, triggering onReconnect callbacks",
					slog.String("grpc_addr", m.grpcAddr),
				)
				m.triggerOnReconnect()
			}
		}
	}
}
