package sync

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/model"
)

// InboundDiffResult contains computed changes for inbounds.
type InboundDiffResult struct {
	ToApply []model.InboundSpec
	ToPrune []*InboundState
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func inboundSpecEqual(a *InboundState, b model.InboundSpec) bool {
	if a.Protocol != b.Protocol || a.Port != b.Port || a.Listen != b.Listen || a.Network != b.Network || a.Security != b.Security ||
		a.CertFile != b.CertFile || a.KeyFile != b.KeyFile || a.PublicKey != b.PublicKey || a.PrivateKey != b.PrivateKey || a.Dest != b.Dest {
		return false
	}
	if !stringSlicesEqual(a.ServerNames, b.ServerNames) || !stringSlicesEqual(a.ShortIDs, b.ShortIDs) {
		return false
	}
	return true
}

// ComputeInboundDiff computes differences between desired inbounds and existing store states.
func ComputeInboundDiff(desired []model.InboundSpec, existing []*InboundState) InboundDiffResult {
	existingMap := make(map[string]*InboundState, len(existing))
	for _, ib := range existing {
		existingMap[ib.Tag] = ib
	}

	incomingMap := make(map[string]model.InboundSpec, len(desired))
	var toApply []model.InboundSpec

	for _, ib := range desired {
		incomingMap[ib.Tag] = ib
		ex, found := existingMap[ib.Tag]
		needApply := !found || ex.AppliedState != "active" || !inboundSpecEqual(ex, ib)
		if needApply {
			toApply = append(toApply, ib)
		}
	}

	var toPrune []*InboundState
	for _, ex := range existing {
		if _, ok := incomingMap[ex.Tag]; !ok && ex.AppliedState != "removed" {
			toPrune = append(toPrune, ex)
		}
	}

	return InboundDiffResult{
		ToApply: toApply,
		ToPrune: toPrune,
	}
}

// OutboundDiffResult contains computed changes for outbounds.
type OutboundDiffResult struct {
	ToApply []model.OutboundSpec
	ToPrune []*OutboundState
}

func outboundSpecEqual(a *OutboundState, b model.OutboundSpec) bool {
	return a.Protocol == b.Protocol && a.SendThrough == b.SendThrough && a.ServerAddress == b.ServerAddress && a.ServerPort == b.ServerPort &&
		a.Network == b.Network && a.Security == b.Security && a.Username == b.Username && a.Password == b.Password && a.Cipher == b.Cipher && a.UUID == b.UUID
}

// ComputeOutboundDiff computes differences between desired outbounds and existing store states.
func ComputeOutboundDiff(desired []model.OutboundSpec, existing []*OutboundState) OutboundDiffResult {
	existingMap := make(map[string]*OutboundState, len(existing))
	for _, ob := range existing {
		existingMap[ob.Tag] = ob
	}

	incomingMap := make(map[string]model.OutboundSpec, len(desired))
	var toApply []model.OutboundSpec

	for _, ob := range desired {
		incomingMap[ob.Tag] = ob
		ex, found := existingMap[ob.Tag]
		needApply := !found || ex.AppliedState != "active" || !outboundSpecEqual(ex, ob)
		if needApply {
			toApply = append(toApply, ob)
		}
	}

	var toPrune []*OutboundState
	for _, ex := range existing {
		if _, ok := incomingMap[ex.Tag]; !ok && ex.AppliedState != "removed" {
			toPrune = append(toPrune, ex)
		}
	}

	return OutboundDiffResult{
		ToApply: toApply,
		ToPrune: toPrune,
	}
}

// RoutingDiffResult contains computed changes for routing rules.
type RoutingDiffResult struct {
	ToApply []model.RoutingRuleSpec
	ToPrune []*RoutingRuleState
}

func routingSpecEqual(a *RoutingRuleState, b model.RoutingRuleSpec) bool {
	if a.OutboundTag != b.OutboundTag || a.Port != b.Port || a.Network != b.Network {
		return false
	}
	if !stringSlicesEqual(a.InboundTags, b.InboundTags) || !stringSlicesEqual(a.UserEmail, b.User) || !stringSlicesEqual(a.Domain, b.Domain) || !stringSlicesEqual(a.IP, b.IP) || !stringSlicesEqual(a.Protocol, b.Protocol) {
		return false
	}
	return true
}

// ComputeRoutingDiff computes differences between desired routing rules and existing store states.
func ComputeRoutingDiff(desired []model.RoutingRuleSpec, existing []*RoutingRuleState) RoutingDiffResult {
	existingMap := make(map[string]*RoutingRuleState, len(existing))
	for _, r := range existing {
		existingMap[r.RuleTag] = r
	}

	incomingMap := make(map[string]model.RoutingRuleSpec, len(desired))
	var toApply []model.RoutingRuleSpec

	for _, r := range desired {
		incomingMap[r.RuleTag] = r
		ex, found := existingMap[r.RuleTag]
		needApply := !found || ex.AppliedState != "active" || !routingSpecEqual(ex, r)
		if needApply {
			toApply = append(toApply, r)
		}
	}

	var toPrune []*RoutingRuleState
	for _, ex := range existing {
		if _, ok := incomingMap[ex.RuleTag]; !ok && ex.AppliedState != "removed" {
			toPrune = append(toPrune, ex)
		}
	}

	return RoutingDiffResult{
		ToApply: toApply,
		ToPrune: toPrune,
	}
}

// NodeReconciler manages lifecycle and synchronization for inbounds, outbounds, and routing rules.
type NodeReconciler struct {
	cfg         *config.Config
	noderClient *client.NoderClient
	inboundOp   InboundOperator
	outboundOp  OutboundOperator
	routingOp   RoutingOperator
	store       StateStore
	logger      *slog.Logger
}

// NewNodeReconciler constructs a new NodeReconciler.
func NewNodeReconciler(
	cfg *config.Config,
	noderClient *client.NoderClient,
	inboundOp InboundOperator,
	outboundOp OutboundOperator,
	routingOp RoutingOperator,
	store StateStore,
) *NodeReconciler {
	return &NodeReconciler{
		cfg:         cfg,
		noderClient: noderClient,
		inboundOp:   inboundOp,
		outboundOp:  outboundOp,
		routingOp:   routingOp,
		store:       store,
		logger:      slog.Default().With(slog.String("component", "node_reconciler")),
	}
}

// FetchAndApply fetches node config from Noder and reconciles inbounds, outbounds, and routing rules.
func (nr *NodeReconciler) FetchAndApply(ctx context.Context) error {
	ctxTimeout, cancel := context.WithTimeout(ctx, nr.cfg.HTTPTimeout())
	defer cancel()

	nodeCfg, err := nr.noderClient.FetchNodeConfig(ctxTimeout)
	if err != nil {
		nr.logger.Debug("fetch node config skipped or unavailable", slog.Any("error", err))
		return err
	}

	if nodeCfg.Revision != "" && nodeCfg.Revision == nr.store.GetConfigRevision() {
		nr.logger.Debug("node config revision unchanged, skipping apply", slog.String("revision", nodeCfg.Revision))
		return nil
	}

	nr.logger.Info("fetched node config from noder",
		slog.String("revision", nodeCfg.Revision),
		slog.Int("inbounds", len(nodeCfg.Inbounds)),
		slog.Int("outbounds", len(nodeCfg.Outbounds)),
		slog.Int("routing_rules", len(nodeCfg.Routing.Rules)),
	)

	// 1. Inbounds reconciliation
	if err := nr.applyInbounds(ctx, nodeCfg.Inbounds); err != nil {
		return err
	}

	// 2. Outbounds reconciliation
	if err := nr.applyOutbounds(ctx, nodeCfg.Outbounds); err != nil {
		return err
	}

	// 3. Routing reconciliation
	if err := nr.applyRouting(ctx, nodeCfg.Routing.Rules); err != nil {
		return err
	}

	nr.store.SetConfigRevision(nodeCfg.Revision)
	if err := nr.store.Save(); err != nil {
		nr.logger.Error("failed to save state file after node config apply", slog.Any("error", err))
		return fmt.Errorf("failed to save state file: %w", err)
	}

	return nil
}

func (nr *NodeReconciler) applyInbounds(ctx context.Context, desired []model.InboundSpec) error {
	diff := ComputeInboundDiff(desired, nr.store.GetAllInbounds())

	for i := range diff.ToApply {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ib := &diff.ToApply[i]
		// Unsupported inbound protocols (e.g. tuic) cannot exist in Xray:
		// ignore locally without RPC, mark failed with 400-style reject.
		if !IsSupportedInboundProtocol(ib.Protocol) {
			nr.logger.Warn("ignoring unsupported inbound protocol, reporting failed",
				slog.String("tag", ib.Tag),
				slog.String("protocol", ib.Protocol),
			)
			nr.store.SetInbound(InboundSpecToState(ib, "failed",
				"unsupported inbound protocol: "+ib.Protocol+" (rejected: 400 unsupported_protocol)"))
			continue
		}
		if _, found := nr.store.GetInbound(ib.Tag); found {
			_ = nr.inboundOp.RemoveInbound(ctx, ib.Tag)
		}
		actErr := nr.inboundOp.AddInbound(ctx, ib)
		if actErr != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		st := "active"
		errStr := ""
		if actErr != nil {
			st = "failed"
			errStr = actErr.Error()
		}
		nr.store.SetInbound(InboundSpecToState(ib, st, errStr))
	}

	for _, ex := range diff.ToPrune {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Unsupported protocols were never created in Xray: no RPC needed.
		if IsSupportedInboundProtocol(ex.Protocol) {
			_ = nr.inboundOp.RemoveInbound(ctx, ex.Tag)
		}
		ex.AppliedState = "removed"
		ex.AppliedAt = time.Now()
		nr.store.SetInbound(ex)
	}
	return nil
}

func (nr *NodeReconciler) applyOutbounds(ctx context.Context, desired []model.OutboundSpec) error {
	diff := ComputeOutboundDiff(desired, nr.store.GetAllOutbounds())

	for i := range diff.ToApply {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ob := &diff.ToApply[i]
		if _, found := nr.store.GetOutbound(ob.Tag); found {
			_ = nr.outboundOp.RemoveOutbound(ctx, ob.Tag)
		}
		actErr := nr.outboundOp.AddOutbound(ctx, ob)
		if actErr != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		st := "active"
		errStr := ""
		if actErr != nil {
			st = "failed"
			errStr = actErr.Error()
		}
		nr.store.SetOutbound(OutboundSpecToState(ob, st, errStr))
	}

	for _, ex := range diff.ToPrune {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_ = nr.outboundOp.RemoveOutbound(ctx, ex.Tag)
		ex.AppliedState = "removed"
		ex.AppliedAt = time.Now()
		nr.store.SetOutbound(ex)
	}
	return nil
}

func (nr *NodeReconciler) applyRouting(ctx context.Context, desired []model.RoutingRuleSpec) error {
	diff := ComputeRoutingDiff(desired, nr.store.GetAllRoutingRules())

	for i := range diff.ToApply {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r := &diff.ToApply[i]
		if _, found := nr.store.GetRoutingRule(r.RuleTag); found {
			_ = nr.routingOp.RemoveRoutingRule(ctx, r.RuleTag)
		}
		actErr := nr.routingOp.AddRoutingRule(ctx, r)
		if actErr != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		st := "active"
		errStr := ""
		if actErr != nil {
			st = "failed"
			errStr = actErr.Error()
		}
		nr.store.SetRoutingRule(RoutingRuleSpecToState(r, st, errStr))
	}

	for _, ex := range diff.ToPrune {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_ = nr.routingOp.RemoveRoutingRule(ctx, ex.RuleTag)
		ex.AppliedState = "removed"
		ex.AppliedAt = time.Now()
		nr.store.SetRoutingRule(ex)
	}
	return nil
}

// ReapplyAll restores all active inbounds, outbounds, and routing rules to Xray upon reconnect.
func (nr *NodeReconciler) ReapplyAll(ctx context.Context) {
	// 1. Reapply Inbounds
	for _, ib := range nr.store.GetAllInbounds() {
		if ib.AppliedState == "active" {
			spec := ib.ToSpec()
			if err := nr.inboundOp.AddInbound(ctx, spec); err != nil {
				nr.logger.Warn("failed to reapply inbound to xray", slog.String("tag", ib.Tag), slog.Any("error", err))
			}
		}
	}

	// 2. Reapply Outbounds
	for _, ob := range nr.store.GetAllOutbounds() {
		if ob.AppliedState == "active" {
			spec := ob.ToSpec()
			if err := nr.outboundOp.AddOutbound(ctx, spec); err != nil {
				nr.logger.Warn("failed to reapply outbound to xray", slog.String("tag", ob.Tag), slog.Any("error", err))
			}
		}
	}

	// 3. Reapply Routing Rules
	for _, r := range nr.store.GetAllRoutingRules() {
		if r.AppliedState == "active" {
			spec := r.ToSpec()
			if err := nr.routingOp.AddRoutingRule(ctx, spec); err != nil {
				nr.logger.Warn("failed to reapply routing rule to xray", slog.String("rule_tag", r.RuleTag), slog.Any("error", err))
			}
		}
	}
}
