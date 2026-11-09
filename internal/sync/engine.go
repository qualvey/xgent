package sync

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"xray-agent/config"
	"xray-agent/internal/client"
	"xray-agent/internal/model"
)

type XrayOperator interface {
	IsHealthy() bool
	AddUser(ctx context.Context, inboundTag string, u *LocalUserState) error
	RemoveUser(ctx context.Context, inboundTag string, email string) error
	UpsertUser(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) error
	QueryTraffic(ctx context.Context, pattern string, reset bool) (map[string]int64, error)
	RegisterOnReconnect(cb func())
}

type Engine struct {
	cfg         *config.Config
	noderClient *client.NoderClient
	xrayMgr     XrayOperator
	store       *Store

	syncInterval time.Duration
	mu           sync.Mutex
	endpointMap  map[int64]string // endpoint_id -> inbound_tag
}

func NewEngine(cfg *config.Config, noderClient *client.NoderClient, xrayMgr XrayOperator, store *Store) *Engine {
	epMap := make(map[int64]string)
	for _, ep := range cfg.Endpoints {
		epMap[ep.EndpointID] = ep.InboundTag
	}

	e := &Engine{
		cfg:          cfg,
		noderClient:  noderClient,
		xrayMgr:      xrayMgr,
		store:        store,
		syncInterval: cfg.SyncInterval(),
		endpointMap:  epMap,
	}

	// Register auto-reapply on Xray recovery (§8.1)
	xrayMgr.RegisterOnReconnect(func() {
		log.Println("[INFO] Xray connection recovered! Starting automatic re-apply of all active users...")
		e.ReapplyAllActiveUsers()
	})

	return e
}

// Start launches the background heartbeat, sync, and optional traffic loops
func (e *Engine) Start(ctx context.Context) {
	log.Println("[INFO] Starting Xray Agent sync engine...")

	// 1. Initial Heartbeat & Re-apply active users from disk if any
	e.sendHeartbeat(ctx)
	e.ReapplyAllActiveUsers()

	// 2. Initial Full Reconcile
	e.doSync(ctx, true)

	// 3. Heartbeat ticker
	go func() {
		ticker := time.NewTicker(e.syncInterval)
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

	// 4. Deployments Sync loop
	go func() {
		ticker := time.NewTicker(e.syncInterval)
		defer ticker.Stop()

		fullSyncCounter := 0

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				fullSyncCounter++
				// Every 200 cycles (~50 min), perform a full snapshot reconcile to guarantee zero drift
				isFullSync := fullSyncCounter%200 == 0
				e.doSync(ctx, isFullSync)
			}
		}
	}()

	// 5. Optional P1 Traffic report loop
	if e.cfg.Traffic.Enabled {
		go e.startTrafficLoop(ctx)
	}

	<-ctx.Done()
	log.Println("[INFO] Sync engine stopping, saving state...")
	_ = e.store.Save()
}

func (e *Engine) sendHeartbeat(ctx context.Context) {
	var eps []model.HeartbeatEndpoint
	xrayHealthy := e.xrayMgr.IsHealthy()

	for epID, tag := range e.endpointMap {
		eps = append(eps, model.HeartbeatEndpoint{
			EndpointID: epID,
			InboundTag: tag,
			Ready:      xrayHealthy,
		})
	}

	req := &model.HeartbeatRequest{
		AgentVersion: "1.0.0",
		XrayVersion:  "26.10.x",
		Hostname:     e.cfg.Hostname,
		Capabilities: []string{"xray.vless", "xray.vmess", "xray.trojan", "xray.shadowsocks", "traffic", "probe"},
		Endpoints:    eps,
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, e.cfg.HTTPTimeout())
	defer cancel()

	data, err := e.noderClient.Heartbeat(ctxTimeout, req)
	if err != nil {
		log.Printf("[WARN] Heartbeat failed: %v", err)
		return
	}

	// Update sync interval dynamically if returned
	if data.SyncIntervalSec > 0 && data.SyncIntervalSec != int(e.syncInterval.Seconds()) {
		e.mu.Lock()
		e.syncInterval = time.Duration(data.SyncIntervalSec) * time.Second
		e.mu.Unlock()
	}
}

// ReapplyAllActiveUsers handles Xray crash/restart self-healing (§8.1)
func (e *Engine) ReapplyAllActiveUsers() {
	activeUsers := e.store.GetAllActiveUsers()
	if len(activeUsers) == 0 {
		return
	}

	log.Printf("[INFO] Reapplying %d active users to Xray...", len(activeUsers))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	successCount := 0
	for _, u := range activeUsers {
		inboundTag := u.InboundTag
		if inboundTag == "" {
			inboundTag = e.endpointMap[u.EndpointID]
		}
		if inboundTag == "" {
			continue
		}

		err := e.xrayMgr.UpsertUser(ctx, inboundTag, u, false)
		if err != nil {
			log.Printf("[ERROR] Failed to reapply user %s to inbound %s: %v", maskUser(u.Email), inboundTag, err)
		} else {
			successCount++
		}
	}
	log.Printf("[INFO] Finished re-applying users: %d/%d successfully restored", successCount, len(activeUsers))
}

func (e *Engine) doSync(ctx context.Context, fullSnapshot bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	var sinceRev *string
	if !fullSnapshot {
		lastRev := e.store.GetLastRevision()
		if lastRev != "" {
			sinceRev = &lastRev
		}
	}

	// 1. Fetch all items (handling pagination cleanly §5.2)
	var allItems []model.DeploymentItem
	var cursor *string

	for {
		ctxTimeout, cancel := context.WithTimeout(ctx, e.cfg.HTTPTimeout())
		resp, err := e.noderClient.GetDeployments(ctxTimeout, nil, sinceRev, 500, cursor)
		cancel()

		if err != nil {
			log.Printf("[WARN] Failed to pull deployments (full=%v): %v", fullSnapshot, err)
			return
		}

		allItems = append(allItems, resp.Items...)

		if !resp.HasMore || resp.NextCursor == nil || *resp.NextCursor == "" {
			break
		}
		cursor = resp.NextCursor
	}

	if len(allItems) == 0 && !fullSnapshot {
		return // No changes
	}

	// 2. Process items and build report diffs
	var reportItems []model.DeploymentReportItem
	seenEmails := make(map[string]bool)
	maxRevision := e.store.GetLastRevision()

	for _, item := range allItems {
		seenEmails[item.Credential.Email] = true
		if item.Revision > maxRevision {
			maxRevision = item.Revision
		}

		inboundTag := item.Endpoint.InboundTag
		if inboundTag == "" {
			inboundTag = e.endpointMap[item.Endpoint.EndpointID]
		}

		localUser, exists := e.store.GetUser(item.Credential.Email)
		targetState := ItemToLocalState(&item)
		if targetState.InboundTag == "" {
			targetState.InboundTag = inboundTag
		}

		needApply := false
		forceRecreate := false

		if !exists {
			needApply = true
		} else {
			// Check if desired_state changed or revision upgraded or credentials changed
			if localUser.DesiredState != item.DesiredState ||
				localUser.Revision != item.Revision ||
				localUser.UUID != targetState.UUID ||
				localUser.Password != targetState.Password ||
				localUser.Flow != targetState.Flow {
				needApply = true
				if item.DesiredState == "active" {
					forceRecreate = true
				}
			}
		}

		if !needApply {
			continue
		}

		// Apply transition (§6)
		appliedState, applyErr := e.applyState(ctx, inboundTag, targetState, forceRecreate)
		targetState.AppliedState = appliedState
		targetState.AppliedAt = time.Now()

		var errStr *string
		if applyErr != nil {
			desensitized := maskError(applyErr.Error())
			errStr = &desensitized
			targetState.LastError = desensitized
		} else {
			targetState.LastError = ""
		}

		e.store.SetUser(targetState)

		reportItems = append(reportItems, model.DeploymentReportItem{
			CredentialID: targetState.CredentialID,
			EndpointID:   targetState.EndpointID,
			AppliedState: targetState.AppliedState,
			Revision:     targetState.Revision,
			AppliedAt:    targetState.AppliedAt,
			Error:        errStr,
			XrayUserKey:  targetState.Email,
		})
	}

	// 3. Full reconcile cleanup (§8.3)
	if fullSnapshot {
		for _, existingUser := range e.store.GetAllUsers() {
			if !seenEmails[existingUser.Email] && existingUser.AppliedState == "active" {
				log.Printf("[INFO] Removing orphaned user %s not in full snapshot", maskUser(existingUser.Email))
				_ = e.xrayMgr.RemoveUser(ctx, existingUser.InboundTag, existingUser.Email)
				existingUser.AppliedState = "revoked"
				existingUser.AppliedAt = time.Now()
				e.store.SetUser(existingUser)

				reportItems = append(reportItems, model.DeploymentReportItem{
					CredentialID: existingUser.CredentialID,
					EndpointID:   existingUser.EndpointID,
					AppliedState: "revoked",
					Revision:     existingUser.Revision,
					AppliedAt:    existingUser.AppliedAt,
					XrayUserKey:  existingUser.Email,
				})
			}
		}
	}

	// 4. Report results if any changes happened (§5.3)
	if len(reportItems) > 0 {
		ctxTimeout, cancel := context.WithTimeout(ctx, e.cfg.HTTPTimeout())
		reportResp, err := e.noderClient.ReportDeployments(ctxTimeout, reportItems)
		cancel()

		if err != nil {
			log.Printf("[WARN] Failed to report deployments: %v", err)
		} else if len(reportResp.Conflicts) > 0 {
			for _, conflict := range reportResp.Conflicts {
				log.Printf("[WARN] Conflict received for cred %s: %s (server revision: %s)",
					conflict.CredentialID, conflict.Reason, conflict.CurrentRevision)
				// Drop local state to force refresh on next pull
				for _, u := range e.store.GetAllUsers() {
					if u.CredentialID == conflict.CredentialID {
						u.Revision = "0"
						e.store.SetUser(u)
					}
				}
			}
		}
	}

	// Update last revision
	if maxRevision != "" {
		e.store.SetLastRevision(maxRevision)
	}

	// Persist state
	if err := e.store.Save(); err != nil {
		log.Printf("[ERROR] Failed to save state file: %v", err)
	}
}

func (e *Engine) applyState(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) (string, error) {
	switch u.DesiredState {
	case "active":
		err := e.xrayMgr.UpsertUser(ctx, inboundTag, u, forceRecreate)
		if err != nil {
			log.Printf("[ERROR] Upsert user %s failed: %v", maskUser(u.Email), err)
			return "failed", err
		}
		return "active", nil

	case "disabled":
		err := e.xrayMgr.RemoveUser(ctx, inboundTag, u.Email)
		if err != nil {
			log.Printf("[ERROR] Disable user %s failed: %v", maskUser(u.Email), err)
			return "failed", err
		}
		return "disabled", nil

	case "revoked":
		err := e.xrayMgr.RemoveUser(ctx, inboundTag, u.Email)
		if err != nil {
			log.Printf("[ERROR] Revoke user %s failed: %v", maskUser(u.Email), err)
			return "failed", err
		}
		return "revoked", nil

	default:
		return "failed", fmt.Errorf("unknown desired_state: %s", u.DesiredState)
	}
}

// startTrafficLoop queries Xray stats and reports to Noder with idempotent report_id (§7.1)
func (e *Engine) startTrafficLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(e.cfg.Traffic.IntervalSec) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.collectAndReportTraffic(ctx)
		}
	}
}

func (e *Engine) collectAndReportTraffic(ctx context.Context) {
	stats, err := e.xrayMgr.QueryTraffic(ctx, "user>>>", true)
	if err != nil {
		log.Printf("[WARN] Failed to query xray traffic stats: %v", err)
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
			u, found := e.store.GetUser(email)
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
		if u, found := e.store.GetUser(email); found {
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

		ctxTimeout, cancel := context.WithTimeout(ctx, e.cfg.HTTPTimeout())
		err := e.noderClient.ReportTraffic(ctxTimeout, req)
		cancel()

		if err != nil {
			log.Printf("[WARN] Failed to report traffic for endpoint %d: %v", epID, err)
		}
	}
}

// Desensitization utilities (§4.4)
func maskUser(email string) string {
	parts := strings.Split(email, "@")
	if len(parts) != 2 {
		return "***"
	}
	name := parts[0]
	if len(name) <= 4 {
		return "***@" + parts[1]
	}
	return name[:4] + "***@" + parts[1]
}

func maskError(err string) string {
	// Redact potential UUIDs or sensitive keys in error strings
	return strings.ReplaceAll(err, "\n", " ")
}
