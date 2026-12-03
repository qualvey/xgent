package sync

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/logger"
	"github.com/qualvey/xgent/internal/model"
)

// AuditWorker coordinates multidimensional compliance checks and self-healing across inbounds, users, outbounds, and routing.
type AuditWorker struct {
	cfg         *config.Config
	noderClient *client.NoderClient
	xrayMgr     XrayOperator
	store       StateStore
	endpointMap map[int64]string
	logger      *slog.Logger

	mu                   sync.Mutex
	lastAuditFingerprint string

	onUserReport     func(ctx context.Context, items []model.DeploymentReportItem) bool
	onTriggerRefetch func(ctx context.Context)
	retrySleep       func(ctx context.Context, d time.Duration) bool
}

// NewAuditWorker constructs a new AuditWorker.
func NewAuditWorker(
	cfg *config.Config,
	noderClient *client.NoderClient,
	xrayMgr XrayOperator,
	store StateStore,
	endpointMap map[int64]string,
	onUserReport func(ctx context.Context, items []model.DeploymentReportItem) bool,
	onTriggerRefetch func(ctx context.Context),
	retrySleep func(ctx context.Context, d time.Duration) bool,
) *AuditWorker {
	if retrySleep == nil {
		retrySleep = sleepWithContext
	}
	return &AuditWorker{
		cfg:              cfg,
		noderClient:      noderClient,
		xrayMgr:          xrayMgr,
		store:            store,
		endpointMap:      endpointMap,
		logger:           slog.Default().With(slog.String("component", "audit_worker")),
		onUserReport:     onUserReport,
		onTriggerRefetch: onTriggerRefetch,
		retrySleep:       retrySleep,
	}
}

// SetRetrySleep sets custom retry sleeper for testing.
func (aw *AuditWorker) SetRetrySleep(fn func(ctx context.Context, d time.Duration) bool) {
	if fn != nil {
		aw.retrySleep = fn
	}
}

// DoAudit runs 4-dimensional audit and self-healing for inbounds, users, outbounds, and routing rules.
func (aw *AuditWorker) DoAudit(ctx context.Context) {
	if !aw.xrayMgr.IsHealthy() {
		aw.logger.Debug("audit skipped, xray not healthy")
		return
	}

	var allAnomalies []model.AuditAnomalyReport
	dimStatuses := make(map[string]string)

	// 1. Inbound audit
	ibAnomalies, ibStatus := aw.auditInbounds(ctx)
	allAnomalies = append(allAnomalies, ibAnomalies...)
	dimStatuses[string(model.AuditDimInbound)] = ibStatus

	// 2. User audit
	userAnomalies, userReports, userStatus := aw.auditUsers(ctx)
	allAnomalies = append(allAnomalies, userAnomalies...)
	dimStatuses[string(model.AuditDimUser)] = userStatus

	// 3. Outbound audit
	obAnomalies, obStatus := aw.auditOutbounds(ctx)
	allAnomalies = append(allAnomalies, obAnomalies...)
	dimStatuses[string(model.AuditDimOutbound)] = obStatus

	// 4. Routing audit
	rtAnomalies, rtStatus := aw.auditRouting(ctx)
	allAnomalies = append(allAnomalies, rtAnomalies...)
	dimStatuses[string(model.AuditDimRouting)] = rtStatus

	now := time.Now()
	for dim, st := range dimStatuses {
		count := 0
		for _, an := range allAnomalies {
			if string(an.Dimension) == dim {
				count++
			}
		}
		aw.store.SetAuditStatus(dim, &AuditStatusRecord{
			Dimension:     dim,
			Status:        st,
			LastAuditTime: now,
			AnomalyCount:  count,
		})
	}

	overallStatus := "healthy"
	for _, st := range dimStatuses {
		if st == "critical" {
			overallStatus = "critical"
			break
		} else if st == "degraded" {
			overallStatus = "degraded"
		}
	}

	// 5. Differential fingerprinting & storm suppression
	fp := multiDimAuditFingerprint(allAnomalies)
	aw.mu.Lock()
	lastFp := aw.lastAuditFingerprint
	aw.mu.Unlock()

	if fp == "" {
		if lastFp != "" {
			aw.logger.Info("all 4 dimensions audit clean, xray matches upstream rules",
				slog.String("overall_status", overallStatus),
			)
			aw.reportHealthStatus(ctx, overallStatus, dimStatuses, nil)
			aw.mu.Lock()
			aw.lastAuditFingerprint = ""
			aw.mu.Unlock()
		} else {
			aw.logger.Debug("audit clean, all 4 dimensions match upstream rules")
		}
	} else if fp != lastFp {
		for _, an := range allAnomalies {
			aw.logger.Warn("audit anomaly detected",
				slog.String("dimension", string(an.Dimension)),
				slog.String("kind", an.ErrorType),
				slog.String("resource_key", an.ResourceKey),
				slog.String("detail", an.Detail),
				slog.String("op", "audit"),
			)
		}

		aw.reportHealthStatus(ctx, overallStatus, dimStatuses, allAnomalies)
		aw.mu.Lock()
		aw.lastAuditFingerprint = fp
		aw.mu.Unlock()
	} else {
		aw.logger.Debug("audit anomalies unchanged, skipping re-report",
			slog.Int("anomalies", len(allAnomalies)),
		)
	}

	if len(userReports) > 0 && aw.onUserReport != nil {
		if aw.onUserReport(ctx, userReports) && aw.onTriggerRefetch != nil {
			aw.onTriggerRefetch(ctx)
		}
	}

	_ = aw.store.Save()
}

func (aw *AuditWorker) auditInbounds(ctx context.Context) ([]model.AuditAnomalyReport, string) {
	expected := aw.store.GetAllInbounds()
	if len(expected) == 0 {
		return nil, "healthy"
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
	actual, err := aw.xrayMgr.ListInbounds(ctxTimeout)
	cancel()
	if err != nil {
		aw.logger.Warn("audit list inbounds failed", slog.Any("error", err))
		return []model.AuditAnomalyReport{
			{
				Dimension:   model.AuditDimInbound,
				ResourceKey: "all",
				ErrorType:   "list_failure",
				Detail:      err.Error(),
				ObservedAt:  time.Now(),
			},
		}, "degraded"
	}

	actualMap := make(map[string]model.XrayInboundInfo, len(actual))
	for _, in := range actual {
		actualMap[in.Tag] = in
	}

	expectedMap := make(map[string]bool, len(expected))
	var anomalies []model.AuditAnomalyReport
	for _, exp := range expected {
		if exp.AppliedState == "removed" {
			if _, exists := actualMap[exp.Tag]; exists {
				anomalies = append(anomalies, model.AuditAnomalyReport{
					Dimension:   model.AuditDimInbound,
					ResourceKey: exp.Tag,
					ErrorType:   "extra",
					Detail:      "inbound should be removed",
					ObservedAt:  time.Now(),
				})
				rctx, rcancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
				_ = aw.xrayMgr.RemoveInbound(rctx, exp.Tag)
				rcancel()
			}
			continue
		}
		expectedMap[exp.Tag] = true

		act, exists := actualMap[exp.Tag]
		if !exists {
			errType := "missing"
			detail := "inbound absent in xray"
			sctx, scancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
			spec := exp.ToSpec()
			addErr := aw.xrayMgr.AddInbound(sctx, spec)
			scancel()

			if addErr != nil {
				errMsg := strings.ToLower(addErr.Error())
				if strings.Contains(errMsg, "bind") || strings.Contains(errMsg, "in use") || strings.Contains(errMsg, "listen") {
					errType = "port_conflict"
					detail = fmt.Sprintf("port %d conflict: %s", exp.Port, addErr.Error())
				} else {
					detail = fmt.Sprintf("failed to reheal inbound: %s", addErr.Error())
				}
				exp.AppliedState = "failed"
				exp.LastError = addErr.Error()
				aw.store.SetInbound(exp)
			} else {
				exp.AppliedState = "active"
				exp.LastError = ""
				aw.store.SetInbound(exp)
				aw.logger.Info("audit self-healed missing inbound", slog.String("tag", exp.Tag), slog.Int("port", exp.Port))
			}

			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimInbound,
				ResourceKey: exp.Tag,
				ErrorType:   errType,
				Detail:      detail,
				ObservedAt:  time.Now(),
			})
			continue
		}

		if (exp.Port > 0 && act.Port > 0 && exp.Port != act.Port) ||
			(exp.Protocol != "" && act.Protocol != "" && !strings.EqualFold(exp.Protocol, act.Protocol)) {
			detail := fmt.Sprintf("param drift (port: %d vs %d, protocol: %s vs %s)", exp.Port, act.Port, exp.Protocol, act.Protocol)
			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimInbound,
				ResourceKey: exp.Tag,
				ErrorType:   "mismatch",
				Detail:      detail,
				ObservedAt:  time.Now(),
			})
			rctx, rcancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
			_ = aw.xrayMgr.RemoveInbound(rctx, exp.Tag)
			spec := exp.ToSpec()
			addErr := aw.xrayMgr.AddInbound(rctx, spec)
			rcancel()
			if addErr != nil {
				exp.AppliedState = "failed"
				exp.LastError = addErr.Error()
				aw.store.SetInbound(exp)
			} else if exp.AppliedState != "active" {
				exp.AppliedState = "active"
				exp.LastError = ""
				aw.store.SetInbound(exp)
			}
		}
	}

	for _, act := range actual {
		if act.Tag == "api" {
			continue
		}
		if !expectedMap[act.Tag] {
			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimInbound,
				ResourceKey: act.Tag,
				ErrorType:   "extra",
				Detail:      "unexpected unmanaged inbound in xray runtime",
				ObservedAt:  time.Now(),
			})
		}
	}

	status := "healthy"
	if len(anomalies) > 0 {
		status = "degraded"
	}
	return anomalies, status
}

func (aw *AuditWorker) auditUsers(ctx context.Context) ([]model.AuditAnomalyReport, []model.DeploymentReportItem, string) {
	// Supported-scheme expectation first: unsupported schemes (e.g. tuic)
	// never exist in Xray, are reported as failed via sync path, and must
	// be excluded here so audit never queries Xray for their tags
	// (avoids perpetual "handler not found" WARN + false degraded).
	expectedActive := make(map[string]map[string]*LocalUserState)
	knownState := make(map[string]*LocalUserState)
	for _, u := range aw.store.GetAllUsers() {
		if u.AppliedState == "failed" {
			continue
		}
		if !IsSupportedUserScheme(u.Scheme) {
			continue
		}
		tag := aw.endpointMap[u.EndpointID]
		if tag == "" {
			tag = u.InboundTag
		}
		if tag == "" {
			continue
		}
		knownState[u.Email] = u
		if u.AppliedState == "active" {
			if _, ok := expectedActive[tag]; !ok {
				expectedActive[tag] = make(map[string]*LocalUserState)
			}
			expectedActive[tag][u.Email] = u
		}
	}

	tags := make(map[string]struct{})
	for _, ib := range aw.store.GetAllInbounds() {
		if ib.Tag != "" && ib.AppliedState == "active" && IsSupportedInboundProtocol(ib.Protocol) {
			tags[ib.Tag] = struct{}{}
		}
	}
	for tag := range expectedActive {
		tags[tag] = struct{}{}
	}
	// Preserve extra-user sweep on configured tags: endpointMap tags are
	// still queried unless the tag is known to be unsupported-only
	// (referenced solely by unsupported-protocol inbounds/users, e.g. tuic).
	// This keeps unknown c_ ghost cleanup working while never querying
	// Xray for tuic-01 style tags (avoids "handler not found" WARN).
	unsupportedTags := make(map[string]struct{})
	for _, ib := range aw.store.GetAllInbounds() {
		if ib.Tag != "" && ib.AppliedState != "removed" && !IsSupportedInboundProtocol(ib.Protocol) {
			unsupportedTags[ib.Tag] = struct{}{}
		}
	}
	for _, u := range aw.store.GetAllUsers() {
		if u.InboundTag != "" && !IsSupportedUserScheme(u.Scheme) {
			unsupportedTags[u.InboundTag] = struct{}{}
		}
	}
	for _, tag := range aw.endpointMap {
		if tag == "" {
			continue
		}
		if _, ok := tags[tag]; ok {
			continue
		}
		if _, bad := unsupportedTags[tag]; bad {
			continue
		}
		tags[tag] = struct{}{}
	}
	if len(tags) == 0 {
		return nil, nil, "healthy"
	}

	actual := make(map[string][]model.XrayUserInfo, len(tags))
	listFailed := false
	for tag := range tags {
		ctxTimeout, cancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
		users, err := aw.xrayMgr.ListInboundUsers(ctxTimeout, tag)
		cancel()
		if err != nil {
			listFailed = true
			aw.logger.Warn("audit list inbound users failed", slog.String("inbound_tag", tag), slog.Any("error", err))
			continue
		}
		actual[tag] = users
	}

	var anomalies []model.AuditAnomalyReport
	var reports []model.DeploymentReportItem

	for tag, users := range actual {
		expByEmail := expectedActive[tag]
		seen := make(map[string]bool, len(users))
		for i := range users {
			a := &users[i]
			if !strings.HasPrefix(a.Email, "c_") {
				continue
			}
			seen[a.Email] = true
			if exp, ok := expByEmail[a.Email]; ok {
				if mismatch, field := credentialMismatch(exp, a); mismatch {
					anomalies = append(anomalies, model.AuditAnomalyReport{
						Dimension:   model.AuditDimUser,
						ResourceKey: exp.Email,
						ErrorType:   "mismatch",
						Detail:      field,
						ObservedAt:  time.Now(),
					})
					applied, errStr := aw.auditReapply(ctx, tag, exp, true)
					reports = append(reports, auditReportItem(exp, applied, errStr))
				}
				continue
			}
			if known, ok := knownState[a.Email]; ok {
				anomalies = append(anomalies, model.AuditAnomalyReport{
					Dimension:   model.AuditDimUser,
					ResourceKey: a.Email,
					ErrorType:   "extra",
					Detail:      "should be " + known.AppliedState,
					ObservedAt:  time.Now(),
				})
				applied, errStr := aw.auditRemove(ctx, tag, known)
				reports = append(reports, auditReportItem(known, applied, errStr))
			} else {
				anomalies = append(anomalies, model.AuditAnomalyReport{
					Dimension:   model.AuditDimUser,
					ResourceKey: a.Email,
					ErrorType:   "extra",
					Detail:      "unknown to agent",
					ObservedAt:  time.Now(),
				})
				rctx, cancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
				_ = aw.xrayMgr.RemoveUser(rctx, tag, a.Email)
				cancel()
			}
		}

		for email, exp := range expByEmail {
			if !seen[email] {
				anomalies = append(anomalies, model.AuditAnomalyReport{
					Dimension:   model.AuditDimUser,
					ResourceKey: exp.Email,
					ErrorType:   "missing",
					Detail:      "absent in xray",
					ObservedAt:  time.Now(),
				})
				applied, errStr := aw.auditReapply(ctx, tag, exp, false)
				reports = append(reports, auditReportItem(exp, applied, errStr))
			}
		}
	}

	status := "healthy"
	if listFailed || len(anomalies) > 0 {
		status = "degraded"
	}
	return anomalies, reports, status
}

func (aw *AuditWorker) auditOutbounds(ctx context.Context) ([]model.AuditAnomalyReport, string) {
	expected := aw.store.GetAllOutbounds()
	if len(expected) == 0 {
		return nil, "healthy"
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
	actual, err := aw.xrayMgr.ListOutbounds(ctxTimeout)
	cancel()
	if err != nil {
		aw.logger.Warn("audit list outbounds failed", slog.Any("error", err))
		return []model.AuditAnomalyReport{
			{
				Dimension:   model.AuditDimOutbound,
				ResourceKey: "all",
				ErrorType:   "list_failure",
				Detail:      err.Error(),
				ObservedAt:  time.Now(),
			},
		}, "degraded"
	}

	actualMap := make(map[string]model.XrayOutboundInfo, len(actual))
	for _, ob := range actual {
		actualMap[ob.Tag] = ob
	}

	expectedMap := make(map[string]bool, len(expected))
	var anomalies []model.AuditAnomalyReport
	for _, exp := range expected {
		if exp.AppliedState == "removed" {
			if _, exists := actualMap[exp.Tag]; exists {
				anomalies = append(anomalies, model.AuditAnomalyReport{
					Dimension:   model.AuditDimOutbound,
					ResourceKey: exp.Tag,
					ErrorType:   "extra",
					Detail:      "outbound should be removed",
					ObservedAt:  time.Now(),
				})
				rctx, rcancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
				_ = aw.xrayMgr.RemoveOutbound(rctx, exp.Tag)
				rcancel()
			}
			continue
		}
		expectedMap[exp.Tag] = true

		act, exists := actualMap[exp.Tag]
		if !exists {
			sctx, scancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
			spec := exp.ToSpec()
			addErr := aw.xrayMgr.AddOutbound(sctx, spec)
			scancel()

			detail := "outbound absent in xray"
			if addErr != nil {
				detail = fmt.Sprintf("failed to reheal outbound: %s", addErr.Error())
				exp.AppliedState = "failed"
				exp.LastError = addErr.Error()
			} else {
				exp.AppliedState = "active"
				exp.LastError = ""
				aw.logger.Info("audit self-healed missing outbound", slog.String("tag", exp.Tag), slog.String("protocol", exp.Protocol))
			}
			aw.store.SetOutbound(exp)

			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimOutbound,
				ResourceKey: exp.Tag,
				ErrorType:   "missing",
				Detail:      detail,
				ObservedAt:  time.Now(),
			})
			continue
		}

		if exp.Protocol != "" && act.Protocol != "" && !strings.EqualFold(exp.Protocol, act.Protocol) {
			detail := fmt.Sprintf("protocol drift (expected: %s, actual: %s)", exp.Protocol, act.Protocol)
			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimOutbound,
				ResourceKey: exp.Tag,
				ErrorType:   "mismatch",
				Detail:      detail,
				ObservedAt:  time.Now(),
			})
			rctx, rcancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
			_ = aw.xrayMgr.RemoveOutbound(rctx, exp.Tag)
			spec := exp.ToSpec()
			addErr := aw.xrayMgr.AddOutbound(rctx, spec)
			rcancel()
			if addErr != nil {
				exp.AppliedState = "failed"
				exp.LastError = addErr.Error()
				aw.store.SetOutbound(exp)
			} else if exp.AppliedState != "active" {
				exp.AppliedState = "active"
				exp.LastError = ""
				aw.store.SetOutbound(exp)
			}
		}
	}

	for _, act := range actual {
		if act.Tag == "direct" || act.Tag == "block" || act.Tag == "freedom" || act.Tag == "blackhole" {
			continue
		}
		if !expectedMap[act.Tag] {
			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimOutbound,
				ResourceKey: act.Tag,
				ErrorType:   "extra",
				Detail:      "unexpected unmanaged outbound in xray runtime",
				ObservedAt:  time.Now(),
			})
		}
	}

	status := "healthy"
	if len(anomalies) > 0 {
		status = "degraded"
	}
	return anomalies, status
}

func (aw *AuditWorker) auditRouting(ctx context.Context) ([]model.AuditAnomalyReport, string) {
	expected := aw.store.GetAllRoutingRules()
	if len(expected) == 0 {
		return nil, "healthy"
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
	actual, err := aw.xrayMgr.ListRoutingRules(ctxTimeout)
	cancel()
	if err != nil {
		aw.logger.Warn("audit list routing rules failed", slog.Any("error", err))
		return []model.AuditAnomalyReport{
			{
				Dimension:   model.AuditDimRouting,
				ResourceKey: "all",
				ErrorType:   "list_failure",
				Detail:      err.Error(),
				ObservedAt:  time.Now(),
			},
		}, "degraded"
	}

	actualMap := make(map[string]model.XrayRoutingRuleInfo, len(actual))
	for _, r := range actual {
		actualMap[r.RuleTag] = r
	}

	expectedMap := make(map[string]bool, len(expected))
	var anomalies []model.AuditAnomalyReport
	for _, exp := range expected {
		if exp.AppliedState == "removed" {
			if _, exists := actualMap[exp.RuleTag]; exists {
				anomalies = append(anomalies, model.AuditAnomalyReport{
					Dimension:   model.AuditDimRouting,
					ResourceKey: exp.RuleTag,
					ErrorType:   "extra",
					Detail:      "routing rule should be removed",
					ObservedAt:  time.Now(),
				})
				rctx, rcancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
				_ = aw.xrayMgr.RemoveRoutingRule(rctx, exp.RuleTag)
				rcancel()
			}
			continue
		}
		expectedMap[exp.RuleTag] = true

		act, exists := actualMap[exp.RuleTag]
		if !exists {
			sctx, scancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
			spec := exp.ToSpec()
			addErr := aw.xrayMgr.AddRoutingRule(sctx, spec)
			scancel()

			detail := "routing rule absent in xray"
			if addErr != nil {
				detail = fmt.Sprintf("failed to reheal routing rule: %s", addErr.Error())
				exp.AppliedState = "failed"
				exp.LastError = addErr.Error()
			} else {
				exp.AppliedState = "active"
				exp.LastError = ""
				aw.logger.Info("audit self-healed missing routing rule", slog.String("rule_tag", exp.RuleTag), slog.String("outbound_tag", exp.OutboundTag))
			}
			aw.store.SetRoutingRule(exp)

			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimRouting,
				ResourceKey: exp.RuleTag,
				ErrorType:   "missing",
				Detail:      detail,
				ObservedAt:  time.Now(),
			})
			continue
		}

		if exp.OutboundTag != "" && act.OutboundTag != "" && exp.OutboundTag != act.OutboundTag {
			detail := fmt.Sprintf("target outbound drift (expected: %s, actual: %s)", exp.OutboundTag, act.OutboundTag)
			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimRouting,
				ResourceKey: exp.RuleTag,
				ErrorType:   "mismatch",
				Detail:      detail,
				ObservedAt:  time.Now(),
			})
			rctx, rcancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
			_ = aw.xrayMgr.RemoveRoutingRule(rctx, exp.RuleTag)
			spec := exp.ToSpec()
			addErr := aw.xrayMgr.AddRoutingRule(rctx, spec)
			rcancel()
			if addErr != nil {
				exp.AppliedState = "failed"
				exp.LastError = addErr.Error()
				aw.store.SetRoutingRule(exp)
			} else if exp.AppliedState != "active" {
				exp.AppliedState = "active"
				exp.LastError = ""
				aw.store.SetRoutingRule(exp)
			}
		}
	}

	for _, act := range actual {
		if !expectedMap[act.RuleTag] {
			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimRouting,
				ResourceKey: act.RuleTag,
				ErrorType:   "extra",
				Detail:      "unexpected unmanaged routing rule in xray runtime",
				ObservedAt:  time.Now(),
			})
		}
	}

	outbounds := aw.store.GetAllOutbounds()
	for _, ob := range outbounds {
		if ob.AppliedState != "active" {
			continue
		}
		isLanding := ob.Protocol == "socks" || ob.Protocol == "shadowsocks" || strings.HasPrefix(ob.Tag, "landing-")
		if !isLanding {
			continue
		}
		covered := false
		for _, exp := range expected {
			if exp.AppliedState == "active" && exp.OutboundTag == ob.Tag {
				covered = true
				break
			}
		}
		if !covered {
			anomalies = append(anomalies, model.AuditAnomalyReport{
				Dimension:   model.AuditDimRouting,
				ResourceKey: ob.Tag,
				ErrorType:   "mismatch",
				Detail:      fmt.Sprintf("landing outbound %s has no active routing rule coverage", ob.Tag),
				ObservedAt:  time.Now(),
			})
		}
	}

	status := "healthy"
	if len(anomalies) > 0 {
		status = "degraded"
	}
	return anomalies, status
}

func (aw *AuditWorker) reportHealthStatus(ctx context.Context, overallStatus string, dimStatuses map[string]string, anomalies []model.AuditAnomalyReport) {
	req := &model.HealthReportRequest{
		AgentVersion:  "1.0.0",
		XrayVersion:   "26.10.x",
		Hostname:      aw.cfg.Hostname,
		OverallStatus: overallStatus,
		Dimensions:    dimStatuses,
		Anomalies:     anomalies,
		ObservedAt:    time.Now(),
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, aw.cfg.HTTPTimeout())
	defer cancel()

	resp, err := aw.noderClient.ReportHealth(ctxTimeout, req)
	if err != nil {
		aw.logger.Warn("report health status to noder failed", slog.Any("error", err))
		return
	}
	aw.logger.Debug("health status reported to noder successfully", slog.Bool("accepted", resp.Accepted))
}

func (aw *AuditWorker) auditReapply(ctx context.Context, tag string, u *LocalUserState, forceRecreate bool) (string, *string) {
	applied, err := aw.applyUserWithRetry(ctx, tag, u, forceRecreate)
	if err != nil {
		msg := "audit reheal failed: " + logger.MaskError(err.Error())
		u.AppliedState = "failed"
		u.LastError = msg
		aw.store.SetUser(u)
		return "failed", &msg
	}
	return applied, nil
}

func (aw *AuditWorker) auditRemove(ctx context.Context, tag string, u *LocalUserState) (string, *string) {
	target := &LocalUserState{
		CredentialID: u.CredentialID,
		EndpointID:   u.EndpointID,
		InboundTag:   tag,
		Scheme:       u.Scheme,
		Email:        u.Email,
		DesiredState: "revoked",
		Revision:     u.Revision,
	}
	_, err := aw.applyUserWithRetry(ctx, tag, target, false)
	if err != nil {
		msg := "audit cleanup failed: " + logger.MaskError(err.Error())
		u.AppliedState = "failed"
		u.LastError = msg
		aw.store.SetUser(u)
		return "failed", &msg
	}
	return u.AppliedState, nil
}

func (aw *AuditWorker) applyUserWithRetry(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) (string, error) {
	const maxAttempts = 5
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			d := backoffForAttempt(attempt - 1)
			if !aw.retrySleep(ctx, d) {
				return "failed", context.Cause(ctx)
			}
		}

		var err error
		if u.DesiredState == "active" {
			err = aw.xrayMgr.UpsertUser(ctx, inboundTag, u, forceRecreate)
			if err == nil {
				return "active", nil
			}
		} else {
			err = aw.xrayMgr.RemoveUser(ctx, inboundTag, u.Email)
			if err == nil {
				return u.DesiredState, nil
			}
		}
		lastErr = err
	}
	return "failed", lastErr
}

func auditReportItem(u *LocalUserState, applied string, errStr *string) model.DeploymentReportItem {
	return model.DeploymentReportItem{
		CredentialID: u.CredentialID,
		EndpointID:   u.EndpointID,
		AppliedState: applied,
		Revision:     u.Revision,
		AppliedAt:    time.Now(),
		Error:        errStr,
		XrayUserKey:  u.Email,
	}
}

func multiDimAuditFingerprint(anomalies []model.AuditAnomalyReport) string {
	if len(anomalies) == 0 {
		return ""
	}
	parts := make([]string, 0, len(anomalies))
	for _, an := range anomalies {
		parts = append(parts, string(an.Dimension)+"|"+an.ErrorType+"|"+an.ResourceKey)
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}

func credentialMismatch(expected *LocalUserState, actual *model.XrayUserInfo) (bool, string) {
	if !strings.EqualFold(expected.Scheme, actual.Scheme) {
		return true, "scheme"
	}
	switch strings.ToLower(expected.Scheme) {
	case "vless":
		if expected.UUID != actual.UUID {
			return true, "uuid"
		}
		if expected.Flow != actual.Flow {
			return true, "flow"
		}
	case "vmess":
		if expected.UUID != actual.UUID {
			return true, "uuid"
		}
	case "trojan":
		if expected.Password != actual.Password {
			return true, "password"
		}
	case "shadowsocks":
		if expected.Password != actual.Password {
			return true, "password"
		}
		if normalizeCipher(expected.Cipher) != normalizeCipher(actual.Cipher) {
			return true, "cipher"
		}
	default:
		return true, "scheme"
	}
	return false, ""
}

func normalizeCipher(c string) string {
	n := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(c), "-", "_"))
	if n == "" || n == "UNKNOWN" {
		return "CHACHA20_POLY1305"
	}
	return n
}

// Legacy audit anomaly types retained for test compatibility
type auditAnomalyKind string

const (
	auditMissing  auditAnomalyKind = "missing"
	auditExtra    auditAnomalyKind = "extra"
	auditMismatch auditAnomalyKind = "mismatch"
)

type auditAnomaly struct {
	kind     auditAnomalyKind
	tag      string
	expected *LocalUserState
	actual   *model.XrayUserInfo
	detail   string
}

func anomalyEmail(an *auditAnomaly) string {
	if an.expected != nil {
		return an.expected.Email
	}
	if an.actual != nil {
		return an.actual.Email
	}
	return ""
}

func auditFingerprint(anomalies []auditAnomaly) string {
	if len(anomalies) == 0 {
		return ""
	}
	parts := make([]string, 0, len(anomalies))
	for i := range anomalies {
		an := &anomalies[i]
		parts = append(parts, string(an.kind)+"|"+an.tag+"|"+anomalyEmail(an))
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}
