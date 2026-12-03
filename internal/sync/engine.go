package sync

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/model"
)

// Engine is the central coordinator managing lifecycle, scheduling, and sub-reconcilers.
type Engine struct {
	cfg         *config.Config
	noderClient *client.NoderClient
	xrayMgr     XrayOperator
	store       StateStore

	userReconciler *UserReconciler
	nodeReconciler *NodeReconciler
	trafficWorker  *TrafficWorker
	auditWorker    *AuditWorker

	syncInterval      time.Duration
	stateSyncInterval time.Duration
	auditInterval     time.Duration
	mu                sync.Mutex // protects syncInterval dynamic adjustment
	syncMu            sync.Mutex // single-flight for doSync
	stateSyncMu       sync.Mutex // single-flight for doStateSync
	auditMu           sync.Mutex // single-flight for doAudit (separate to avoid starvation with sync)
	reapplyMu         sync.Mutex
	endpointMap       map[int64]string // endpoint_id -> inbound_tag

	loopStarted atomic.Bool

	retrySleep func(ctx context.Context, d time.Duration) bool
}

// NewEngine constructs and wires the Engine coordinator and its sub-components.
func NewEngine(cfg *config.Config, noderClient *client.NoderClient, xrayMgr XrayOperator, store StateStore) *Engine {
	epMap := make(map[int64]string, len(cfg.Endpoints))
	for _, ep := range cfg.Endpoints {
		epMap[ep.EndpointID] = ep.InboundTag
	}

	e := &Engine{
		cfg:               cfg,
		noderClient:       noderClient,
		xrayMgr:           xrayMgr,
		store:             store,
		syncInterval:      cfg.SyncInterval(),
		stateSyncInterval: 30 * time.Second,
		auditInterval:     cfg.AuditInterval(),
		endpointMap:       epMap,
		retrySleep:        sleepWithContext,
	}

	sleeper := func(ctx context.Context, d time.Duration) bool {
		if e.retrySleep != nil {
			return e.retrySleep(ctx, d)
		}
		return sleepWithContext(ctx, d)
	}

	e.userReconciler = NewUserReconciler(cfg, noderClient, xrayMgr, store, epMap, sleeper)
	e.nodeReconciler = NewNodeReconciler(cfg, noderClient, xrayMgr, xrayMgr, xrayMgr, store)
	e.trafficWorker = NewTrafficWorker(cfg, noderClient, xrayMgr, store)

	onUserReport := func(ctx context.Context, items []model.DeploymentReportItem) bool {
		return e.userReconciler.reportChanges(ctx, items)
	}
	onTriggerRefetch := func(ctx context.Context) {
		e.doSyncLocked(ctx, true)
	}
	e.auditWorker = NewAuditWorker(cfg, noderClient, xrayMgr, store, epMap, onUserReport, onTriggerRefetch, sleeper)

	// Xray crash & reconnect self-healing (§8.1)
	xrayMgr.RegisterOnReconnect(func() {
		slog.Info("Xray connection recovered! Starting automatic re-apply across all 4 dimensions...")
		e.ReapplyAll()
	})

	return e
}

func (e *Engine) updateSyncInterval(sec int, source string) {
	if sec <= 0 {
		return
	}
	if sec < 5 {
		sec = 5
	}
	if sec > 300 {
		sec = 300
	}
	e.mu.Lock()
	old := e.syncInterval
	e.syncInterval = time.Duration(sec) * time.Second
	e.mu.Unlock()
	if old != e.syncInterval {
		slog.Info("sync interval updated",
			slog.String("source", source),
			slog.Int("old_sec", int(old.Seconds())),
			slog.Int("new_sec", sec),
		)
	}
}

func (e *Engine) currentSyncInterval() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.syncInterval
}

// Start launches background heartbeat, sync, state-sync, audit, and traffic loops.
// It blocks until ctx is canceled, then cleanly drains all background workers,
// performs a final traffic flush (if enabled), saves state, and returns.
func (e *Engine) Start(ctx context.Context) {
	if !e.loopStarted.CompareAndSwap(false, true) {
		slog.Warn("sync engine already started, skipping duplicate Start")
		return
	}
	defer e.loopStarted.Store(false)
	slog.Info("starting xray agent sync engine", slog.Duration("sync_interval", e.currentSyncInterval()))

	// 1. Initial Heartbeat & Re-apply state across all dimensions from disk
	e.sendHeartbeat(ctx)
	e.ReapplyAll()

	// 2. Fetch NodeConfig (Inbound/Outbound/Routing) if available
	e.fetchAndApplyNodeConfig(ctx)

	// 3. Initial Full Reconcile & Audit
	e.doSync(ctx, true)
	e.doAudit(ctx)

	var wg sync.WaitGroup

	// Heartbeat loop: fixed 15s
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				e.sendHeartbeat(ctx)
			}
		}
	}()

	// Deployments incremental sync loop (dynamic interval)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			interval := e.currentSyncInterval()
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
				e.doSync(ctx, false)
			}
		}
	}()

	// Periodic StateSync: 30s ± 5s jitter
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			wait := jitterDuration(e.stateSyncInterval, 5*time.Second)
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
				e.doStateSync(ctx)
			}
		}
	}()

	// Optional Traffic report loop
	if e.cfg.Traffic.Enabled {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.trafficWorker.Start(ctx)
		}()
	}

	// Compliance audit loop
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(e.auditInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				e.doAudit(ctx)
			}
		}
	}()

	<-ctx.Done()
	slog.Info("shutdown signal received, waiting for background workers to drain")

	// Wait for background loops to exit
	wg.Wait()

	// Graceful drain window (§4.1): final traffic report if enabled
	if e.cfg.Traffic.Enabled {
		drainCtx, drainCancel := context.WithTimeout(context.Background(), 5*time.Second)
		e.trafficWorker.CollectAndReport(drainCtx)
		drainCancel()
	}

	slog.Info("sync engine stopping, saving state")
	_ = e.store.Save()
}

// xrayProber is implemented by the real Xray manager (Probe does a live
// HandlerService/StatsService round-trip). Mocks in tests only implement
// HealthChecker, in which case we fall back to IsHealthy().
type xrayProber interface {
	Probe(ctx context.Context) error
}

// probeXrayRunning 调一次本地 xray api / 进程探活：成功即 true，失败即 false。
// IsHealthy() 为 false 时直接返回 false，避免在已断连时再发 RPC；
// IsHealthy() 为 true 且底层支持 Probe 时，再做一次实时 API 探活确认。
func (e *Engine) probeXrayRunning(ctx context.Context) bool {
	if e.xrayMgr == nil {
		return false
	}
	if !e.xrayMgr.IsHealthy() {
		return false
	}
	prober, ok := e.xrayMgr.(xrayProber)
	if !ok {
		return true
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := prober.Probe(probeCtx); err != nil {
		return false
	}
	return true
}

func (e *Engine) sendHeartbeat(ctx context.Context) {
	xrayRunning := e.probeXrayRunning(ctx)

	var eps []model.HeartbeatEndpoint
	xrayHealthy := xrayRunning

	seenEPs := make(map[string]bool, len(e.endpointMap))
	for epID, tag := range e.endpointMap {
		eps = append(eps, model.HeartbeatEndpoint{
			EndpointID: epID,
			InboundTag: tag,
			Ready:      xrayHealthy,
		})
		seenEPs[tag] = true
	}

	for _, ib := range e.store.GetAllInbounds() {
		if ib.AppliedState == "active" && !seenEPs[ib.Tag] {
			eps = append(eps, model.HeartbeatEndpoint{
				EndpointID: 0,
				InboundTag: ib.Tag,
				Ready:      xrayHealthy,
			})
			seenEPs[ib.Tag] = true
		}
	}

	req := &model.HeartbeatRequest{
		AgentVersion: "1.0.0",
		XrayVersion:  "26.10.x",
		Hostname:     e.cfg.Hostname,
		Capabilities: []string{"xray.vless", "xray.vmess", "xray.trojan", "xray.shadowsocks", "traffic", "probe", "multidim.audit"},
		Endpoints:    eps,
		XrayRunning:  xrayRunning,
		XrayStatus:   model.XrayStatusString(xrayRunning),
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, e.cfg.HTTPTimeout())
	defer cancel()

	data, err := e.noderClient.Heartbeat(ctxTimeout, req)
	if err != nil {
		if client.IsUnauthorized(err) {
			slog.Error("heartbeat unauthorized (401), check X-Agent-Token", slog.Any("error", err))
		} else {
			slog.Warn("heartbeat failed", slog.Any("error", err))
		}
		return
	}

	slog.Debug("heartbeat succeeded", slog.Int("sync_interval_sec", data.SyncIntervalSec), slog.Bool("xray_running", xrayRunning))
	if data.SyncIntervalSec > 0 {
		e.updateSyncInterval(data.SyncIntervalSec, "heartbeat")
	}
}

// ReapplyAllActiveUsers is a backward-compatible wrapper around ReapplyAll (§8.1).
func (e *Engine) ReapplyAllActiveUsers() {
	e.ReapplyAll()
}

// ReapplyAll handles Xray crash/restart self-healing across all 4 dimensions.
func (e *Engine) ReapplyAll() {
	e.reapplyMu.Lock()
	defer e.reapplyMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Reapply Inbounds, Outbounds, Routing rules
	e.nodeReconciler.ReapplyAll(ctx)

	// 2. Reapply Active Users
	e.userReconciler.ReapplyActiveUsers(ctx)
}

func (e *Engine) fetchAndApplyNodeConfig(ctx context.Context) {
	_ = e.nodeReconciler.FetchAndApply(ctx)
}

func (e *Engine) doSync(ctx context.Context, fullSnapshot bool) {
	if !e.syncMu.TryLock() {
		slog.Debug("sync already in progress, skipping concurrent round", slog.Bool("full_snapshot", fullSnapshot))
		return
	}
	defer e.syncMu.Unlock()
	e.doSyncLocked(ctx, fullSnapshot)
}

func (e *Engine) doSyncLocked(ctx context.Context, fullSnapshot bool) {
	if fullSnapshot {
		e.fetchAndApplyNodeConfig(ctx)
	}
	_, _ = e.userReconciler.SyncDeployments(ctx, fullSnapshot, 0)
}

func (e *Engine) doStateSync(ctx context.Context) {
	if !e.stateSyncMu.TryLock() {
		slog.Debug("state sync skipped, another state sync in progress")
		return
	}
	defer e.stateSyncMu.Unlock()
	e.doStateSyncLocked(ctx)
}

func (e *Engine) doStateSyncLocked(ctx context.Context) {
	e.fetchAndApplyNodeConfig(ctx)

	users := e.store.GetAllUsers()
	present := make([]model.StateSyncPresentItem, 0, len(users))
	for _, u := range users {
		present = append(present, model.StateSyncPresentItem{
			CredentialID: u.CredentialID,
			EndpointID:   u.EndpointID,
			Revision:     u.Revision,
			AppliedState: u.AppliedState,
			XrayUserKey:  u.Email,
		})
	}

	req := &model.StateSyncRequest{
		LastRevision: e.store.GetLastRevision(),
		Present:      present,
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, e.cfg.HTTPTimeout())
	resp, err := e.noderClient.SyncState(ctxTimeout, req)
	cancel()

	if err != nil {
		if client.IsUnauthorized(err) {
			slog.Error("state sync unauthorized (401)", slog.Int("present", len(present)), slog.Any("error", err))
			return
		}
		if client.IsConflict(err) {
			slog.Warn("state sync stale_revision (409), resetting cursor for full refetch",
				slog.Int("present", len(present)), slog.Any("error", err))
			e.store.SetLastRevision("")
			_ = e.store.Save()
			return
		}
		slog.Warn("state sync failed", slog.Int("present", len(present)), slog.Any("error", err))
		return
	}

	if resp.NextSyncSec != nil && *resp.NextSyncSec > 0 {
		e.updateSyncInterval(*resp.NextSyncSec, "state_sync")
	}
	if !resp.ServerTime.IsZero() {
		skew := time.Since(resp.ServerTime)
		slog.Debug("state sync server time",
			slog.String("server_time", resp.ServerTime.Format(time.RFC3339)),
			slog.Float64("clock_skew_sec", skew.Seconds()),
		)
	}

	if len(resp.Drift) == 0 {
		slog.Debug("state sync no drift",
			slog.Int("present", len(present)),
			slog.String("revision", e.store.GetLastRevision()),
		)
		return
	}

	slog.Warn("state sync drift detected",
		slog.Int("present", len(present)),
		slog.Int("drift", len(resp.Drift)),
		slog.Any("drift_items", driftSummary(resp.Drift)),
	)

	extraReports, needFullPull := e.userReconciler.HandleDrift(ctx, resp.Drift)
	if len(extraReports) > 0 {
		_ = e.userReconciler.reportChanges(ctx, extraReports)
	}
	if needFullPull {
		e.doSyncLocked(ctx, true)
	}
}

func driftSummary(drift []model.StateSyncDriftItem) []string {
	out := make([]string, 0, len(drift))
	for _, d := range drift {
		out = append(out, d.CredentialID+"|"+d.Reason)
	}
	return out
}

func (e *Engine) doAudit(ctx context.Context) {
	if !e.auditMu.TryLock() {
		slog.Debug("audit skipped, another audit in progress")
		return
	}
	defer e.auditMu.Unlock()
	e.doAuditLocked(ctx)
}

func (e *Engine) doAuditLocked(ctx context.Context) {
	e.auditWorker.DoAudit(ctx)
}

func (e *Engine) doMultiDimAuditLocked(ctx context.Context) {
	e.auditWorker.DoAudit(ctx)
}
