package xray

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	statsCmd "github.com/xtls/xray-core/app/stats/command"
)

// QueryTraffic queries user traffic stats using StatsService
func (m *Manager) QueryTraffic(ctx context.Context, pattern string, reset bool) (map[string]int64, error) {
	m.mu.RLock()
	client := m.statsClient
	m.mu.RUnlock()

	if client == nil {
		return nil, ErrStatsNotConnected
	}

	start := time.Now()
	resp, err := client.QueryStats(ctx, &statsCmd.QueryStatsRequest{
		Pattern: pattern,
		Reset_:  reset,
	})
	duration := time.Since(start)
	if err != nil {
		return nil, fmt.Errorf("query stats failed: %w", err)
	}

	result := make(map[string]int64)
	if resp != nil {
		for _, stat := range resp.Stat {
			if stat != nil {
				result[stat.Name] = stat.Value
			}
		}
	}

	slog.Debug("xray rpc call completed",
		slog.String("method", "QueryStats"),
		slog.String("pattern", pattern),
		slog.Int("stat_count", len(result)),
		slog.Float64("duration_ms", float64(duration.Microseconds())/1000.0),
	)

	return result, nil
}
