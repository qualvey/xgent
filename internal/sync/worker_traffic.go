package sync

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/model"
)

// TrafficWorker periodically gathers traffic usage from Xray and reports to Noder.
type TrafficWorker struct {
	cfg         *config.Config
	noderClient *client.NoderClient
	querier     TrafficQuerier
	store       StateStore
	logger      *slog.Logger
	mu          sync.Mutex
}

// NewTrafficWorker constructs a new TrafficWorker.
func NewTrafficWorker(
	cfg *config.Config,
	noderClient *client.NoderClient,
	querier TrafficQuerier,
	store StateStore,
) *TrafficWorker {
	return &TrafficWorker{
		cfg:         cfg,
		noderClient: noderClient,
		querier:     querier,
		store:       store,
		logger:      slog.Default().With(slog.String("component", "traffic_worker")),
	}
}

// Start launches the background periodic traffic reporting loop.
func (tw *TrafficWorker) Start(ctx context.Context) {
	interval := time.Duration(tw.cfg.Traffic.IntervalSec) * time.Second
	if interval <= 0 {
		interval = 60 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tw.CollectAndReport(ctx)
		}
	}
}

// CollectAndReport queries Xray traffic stats and reports them to Noder idempotently.
func (tw *TrafficWorker) CollectAndReport(ctx context.Context) {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	stats, err := tw.querier.QueryTraffic(ctx, "user>>>", true)
	if err != nil {
		tw.logger.Warn("failed to query xray traffic stats", slog.Any("error", err))
		return
	}

	if len(stats) == 0 {
		return
	}

	// Pattern: user>>><email>>>>traffic>>>uplink or downlink
	trafficMap := make(map[string]*model.TrafficItem) // email -> TrafficItem

	for statName, val := range stats {
		parts := strings.Split(statName, ">>>")
		if len(parts) < 4 || parts[0] != "user" || parts[2] != "traffic" {
			continue
		}

		email := parts[1]
		direction := parts[3]

		item, ok := trafficMap[email]
		if !ok {
			u, found := tw.store.GetUser(email)
			if !found {
				continue
			}
			item = &model.TrafficItem{
				CredentialID: u.CredentialID,
			}
			trafficMap[email] = item
		}

		if direction == "uplink" {
			item.UplinkBytes += val
		} else if direction == "downlink" {
			item.DownlinkBytes += val
		}
	}

	if len(trafficMap) == 0 {
		return
	}

	// Group by endpoint_id
	endpointTraffic := make(map[int64][]model.TrafficItem)
	for email, item := range trafficMap {
		if u, found := tw.store.GetUser(email); found {
			endpointTraffic[u.EndpointID] = append(endpointTraffic[u.EndpointID], *item)
		}
	}

	for epID, items := range endpointTraffic {
		req := &model.TrafficReportRequest{
			ReportID:   uuid.NewString(), // Guaranteed idempotent batch key (§7.1)
			EndpointID: epID,
			ObservedAt: time.Now(),
			Items:      items,
		}

		ctxTimeout, cancel := context.WithTimeout(ctx, tw.cfg.HTTPTimeout())
		err := tw.noderClient.ReportTraffic(ctxTimeout, req)
		cancel()

		if err != nil {
			tw.logger.Warn("failed to report traffic",
				slog.Int64("endpoint_id", epID),
				slog.String("report_id", req.ReportID),
				slog.Any("error", err),
			)
		} else {
			tw.logger.Debug("traffic reported successfully",
				slog.Int64("endpoint_id", epID),
				slog.String("report_id", req.ReportID),
				slog.Int("items_count", len(items)),
			)
		}
	}
}
