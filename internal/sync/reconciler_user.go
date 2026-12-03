package sync

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/logger"
	"github.com/qualvey/xgent/internal/model"
)

// UserDiffAction represents an action to execute on Xray and store.
type UserDiffAction struct {
	User          *LocalUserState
	InboundTag    string
	ForceRecreate bool
	IsOrphan      bool
}

// UserDiffResult holds computed reconciliation actions and highest revision seen.
type UserDiffResult struct {
	Actions     []UserDiffAction
	MaxRevision string
}

// ComputeUserDiff calculates the difference between desired deployment items and current local users.
// It is a pure function with zero I/O or side effects.
func ComputeUserDiff(
	items []model.DeploymentItem,
	existingUsers map[string]*LocalUserState,
	endpointMap map[int64]string,
	currentMaxRevision string,
	fullSnapshot bool,
) UserDiffResult {
	var actions []UserDiffAction
	seenEmails := make(map[string]bool, len(items))
	maxRevision := currentMaxRevision

	for i := range items {
		item := &items[i]
		seenEmails[item.Credential.Email] = true
		if compareRevision(item.Revision, maxRevision) > 0 {
			maxRevision = item.Revision
		}

		inboundTag := endpointMap[item.Endpoint.EndpointID]
		if inboundTag == "" {
			inboundTag = item.Endpoint.InboundTag
		}

		targetState := ItemToLocalState(item)
		targetState.InboundTag = inboundTag
		if targetState.Email == "" {
			targetState.Email = BuildUserKey(targetState.CredentialID, inboundTag)
		}

		localUser, exists := existingUsers[targetState.Email]
		needApply := false
		forceRecreate := false

		if !exists {
			needApply = true
		} else {
			if localUser.DesiredState != item.DesiredState ||
				localUser.AppliedState != item.DesiredState ||
				localUser.InboundTag != inboundTag ||
				compareRevision(localUser.Revision, item.Revision) != 0 ||
				localUser.UUID != targetState.UUID ||
				localUser.Password != targetState.Password ||
				localUser.Flow != targetState.Flow {
				needApply = true
				if item.DesiredState == "active" {
					forceRecreate = true
				}
			}
		}

		if needApply {
			actions = append(actions, UserDiffAction{
				User:          targetState,
				InboundTag:    inboundTag,
				ForceRecreate: forceRecreate,
				IsOrphan:      false,
			})
		}
	}

	if fullSnapshot {
		for _, existingUser := range existingUsers {
			if !seenEmails[existingUser.Email] && existingUser.AppliedState == "active" {
				orphanState := &LocalUserState{
					CredentialID: existingUser.CredentialID,
					EndpointID:   existingUser.EndpointID,
					InboundTag:   existingUser.InboundTag,
					Scheme:       existingUser.Scheme,
					Email:        existingUser.Email,
					DesiredState: "revoked",
					AppliedState: existingUser.AppliedState,
					Revision:     existingUser.Revision,
				}
				actions = append(actions, UserDiffAction{
					User:          orphanState,
					InboundTag:    existingUser.InboundTag,
					ForceRecreate: false,
					IsOrphan:      true,
				})
			}
		}
	}

	return UserDiffResult{
		Actions:     actions,
		MaxRevision: maxRevision,
	}
}

// UserReconciler handles synchronization, reconciliation, and self-healing of user credentials.
type UserReconciler struct {
	cfg         *config.Config
	noderClient *client.NoderClient
	operator    UserOperator
	store       StateStore
	endpointMap map[int64]string
	logger      *slog.Logger

	failMu     sync.Mutex
	failCounts map[string]int

	retrySleep func(ctx context.Context, d time.Duration) bool
}

// NewUserReconciler constructs a new UserReconciler.
func NewUserReconciler(
	cfg *config.Config,
	noderClient *client.NoderClient,
	operator UserOperator,
	store StateStore,
	endpointMap map[int64]string,
	retrySleep func(ctx context.Context, d time.Duration) bool,
) *UserReconciler {
	if retrySleep == nil {
		retrySleep = sleepWithContext
	}
	return &UserReconciler{
		cfg:         cfg,
		noderClient: noderClient,
		operator:    operator,
		store:       store,
		endpointMap: endpointMap,
		logger:      slog.Default().With(slog.String("component", "user_reconciler")),
		failCounts:  make(map[string]int),
		retrySleep:  retrySleep,
	}
}

// SetRetrySleep sets custom retry sleeper for testing.
func (r *UserReconciler) SetRetrySleep(fn func(ctx context.Context, d time.Duration) bool) {
	if fn != nil {
		r.retrySleep = fn
	}
}

func (r *UserReconciler) recordFail(key string) int {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	r.failCounts[key]++
	return r.failCounts[key]
}

func (r *UserReconciler) resetFail(key string) {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	delete(r.failCounts, key)
}

// fetchAllDeployments pulls paginated deployments from Noder.
func (r *UserReconciler) fetchAllDeployments(ctx context.Context, sinceRev *string) ([]model.DeploymentItem, bool, error) {
	var allItems []model.DeploymentItem
	var cursor *string

	for {
		ctxTimeout, cancel := context.WithTimeout(ctx, r.cfg.HTTPTimeout())
		resp, err := r.noderClient.GetDeployments(ctxTimeout, nil, sinceRev, 500, cursor)
		cancel()

		if err != nil {
			if client.IsUnauthorized(err) {
				r.logger.Error("deployments pull unauthorized (401), check X-Agent-Token",
					slog.Any("error", err),
				)
				return nil, false, err
			}
			if client.IsConflict(err) {
				r.logger.Warn("deployments pull stale_revision (409), will full refetch",
					slog.Any("error", err),
				)
				return nil, true, err
			}
			return nil, false, err
		}

		allItems = append(allItems, resp.Items...)
		if !resp.HasMore || resp.NextCursor == nil || *resp.NextCursor == "" {
			break
		}
		cursor = resp.NextCursor
	}
	return allItems, false, nil
}

// applyWithRetry executes Xray operations with exponential backoff (1s, 2s, 4s, 8s, up to 30s).
func (r *UserReconciler) applyWithRetry(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) (string, error) {
	failKey := u.CredentialID + "|" + fmt.Sprintf("%d", u.EndpointID)
	var lastErr error
	const maxAttempts = 5

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			d := backoffForAttempt(attempt - 1)
			r.logger.Warn("retrying xray operation with backoff",
				slog.String("credential_id", u.CredentialID),
				slog.Int64("endpoint_id", u.EndpointID),
				slog.String("revision", u.Revision),
				slog.String("inbound_tag", inboundTag),
				slog.Int("attempt", attempt+1),
				slog.Duration("backoff", d),
			)
			if !r.retrySleep(ctx, d) {
				return "failed", context.Cause(ctx)
			}
		}
		applied, err := r.applyState(ctx, inboundTag, u, forceRecreate)
		if err == nil {
			r.resetFail(failKey)
			return applied, nil
		}
		lastErr = err
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "unsupported protocol") ||
			strings.Contains(msg, "unknown desired_state") ||
			strings.Contains(msg, "is required for") {
			break
		}
	}

	n := r.recordFail(failKey)
	if n >= 3 {
		r.logger.Warn("xray operation failed 3+ times consecutively",
			slog.String("credential_id", u.CredentialID),
			slog.Int64("endpoint_id", u.EndpointID),
			slog.String("revision", u.Revision),
			slog.String("inbound_tag", inboundTag),
			slog.Int("consecutive_failures", n),
			slog.Any("error", lastErr),
		)
	}
	return "failed", lastErr
}

// applyState applies a single user desired state change to Xray.
// Unsupported schemes (e.g. tuic) are ignored locally without any Xray RPC:
// active → failed + 400-style rejected error for Noder report;
// disabled/revoked → returned directly (nothing exists in Xray to remove).
func (r *UserReconciler) applyState(ctx context.Context, inboundTag string, u *LocalUserState, forceRecreate bool) (string, error) {
	if u != nil && !IsSupportedUserScheme(u.Scheme) {
		if u.DesiredState == "disabled" || u.DesiredState == "revoked" {
			r.logger.Info("ignoring unsupported-scheme user removal, nothing in xray to clean",
				slog.String("credential_id", u.CredentialID),
				slog.Int64("endpoint_id", u.EndpointID),
				slog.String("scheme", u.Scheme),
				slog.String("inbound_tag", inboundTag),
				slog.String("op", "remove"),
			)
			return u.DesiredState, nil
		}
		return "failed", fmt.Errorf("unsupported protocol scheme: %s (rejected: 400 unsupported_protocol)", u.Scheme)
	}
	switch u.DesiredState {
	case "active":
		err := r.operator.UpsertUser(ctx, inboundTag, u, forceRecreate)
		if err != nil {
			r.logger.Error("upsert user failed",
				slog.String("credential_id", u.CredentialID),
				slog.Int64("endpoint_id", u.EndpointID),
				slog.String("revision", u.Revision),
				slog.String("email", logger.MaskUser(u.Email)),
				slog.String("inbound_tag", inboundTag),
				slog.String("op", "upsert"),
				slog.Any("error", err),
			)
			return "failed", err
		}
		return "active", nil

	case "disabled":
		err := r.operator.RemoveUser(ctx, inboundTag, u.Email)
		if err != nil {
			r.logger.Error("disable user failed",
				slog.String("credential_id", u.CredentialID),
				slog.Int64("endpoint_id", u.EndpointID),
				slog.String("revision", u.Revision),
				slog.String("email", logger.MaskUser(u.Email)),
				slog.String("inbound_tag", inboundTag),
				slog.String("op", "remove"),
				slog.Any("error", err),
			)
			return "failed", err
		}
		return "disabled", nil

	case "revoked":
		err := r.operator.RemoveUser(ctx, inboundTag, u.Email)
		if err != nil {
			r.logger.Error("revoke user failed",
				slog.String("credential_id", u.CredentialID),
				slog.Int64("endpoint_id", u.EndpointID),
				slog.String("revision", u.Revision),
				slog.String("email", logger.MaskUser(u.Email)),
				slog.String("inbound_tag", inboundTag),
				slog.String("op", "remove"),
				slog.Any("error", err),
			)
			return "failed", err
		}
		return "revoked", nil

	default:
		return "failed", fmt.Errorf("unknown desired_state: %s", u.DesiredState)
	}
}

// reportChanges posts deployment reports to Noder; returns true if stale_revision conflict is encountered.
func (r *UserReconciler) reportChanges(ctx context.Context, items []model.DeploymentReportItem) bool {
	ctxTimeout, cancel := context.WithTimeout(ctx, r.cfg.HTTPTimeout())
	reportResp, err := r.noderClient.ReportDeployments(ctxTimeout, items)
	cancel()

	if err != nil {
		if client.IsUnauthorized(err) {
			r.logger.Error("report deployments unauthorized (401)",
				slog.Int("items", len(items)),
				slog.Any("error", err),
			)
			return false
		}
		if client.IsConflict(err) {
			r.logger.Warn("report deployments stale_revision (409), resetting cursor for full refetch",
				slog.Int("items", len(items)),
				slog.Any("error", err),
			)
			r.store.SetLastRevision("")
			_ = r.store.Save()
			return true
		}
		r.logger.Warn("failed to report deployments",
			slog.Int("items", len(items)),
			slog.Any("error", err),
		)
		return false
	}

	if len(reportResp.Conflicts) > 0 {
		for _, conflict := range reportResp.Conflicts {
			r.logger.Warn("conflict received for credential",
				slog.String("credential_id", conflict.CredentialID),
				slog.Int64("endpoint_id", conflict.EndpointID),
				slog.String("reason", conflict.Reason),
				slog.String("revision", conflict.CurrentRevision),
				slog.String("drift", conflict.Reason),
			)
			for _, u := range r.store.GetAllUsers() {
				if u.CredentialID == conflict.CredentialID && u.EndpointID == conflict.EndpointID {
					u.Revision = "0"
					r.store.SetUser(u)
				}
			}
		}
		_ = r.store.Save()
		if hasStaleConflict(reportResp.Conflicts) {
			return true
		}
		return false
	}
	return false
}

func hasStaleConflict(conflicts []model.ConflictItem) bool {
	for _, c := range conflicts {
		if strings.EqualFold(c.Reason, "stale_revision") {
			return true
		}
	}
	return false
}

// SyncDeployments executes the full or incremental user deployment reconciliation loop.
func (r *UserReconciler) SyncDeployments(ctx context.Context, fullSnapshot bool, depth int) (bool, error) {
	if depth > 1 {
		r.logger.Warn("stale refetch depth exceeded, skipping to avoid loop", slog.Int("depth", depth))
		return false, nil
	}

	startTime := time.Now()

	var sinceRev *string
	if !fullSnapshot {
		lastRev := r.store.GetLastRevision()
		if lastRev != "" {
			sinceRev = &lastRev
		}
	}

	allItems, needFull, fetchErr := r.fetchAllDeployments(ctx, sinceRev)
	if fetchErr != nil {
		if needFull || client.IsConflict(fetchErr) {
			r.logger.Warn("stale_revision on pull, resetting cursor to full fetch",
				slog.String("credential_id", ""),
				slog.Any("error", fetchErr),
			)
			r.store.SetLastRevision("")
			_ = r.store.Save()
			allItems, _, fetchErr = r.fetchAllDeployments(ctx, nil)
			if fetchErr != nil {
				r.logger.Warn("failed to pull deployments after full refetch",
					slog.Bool("full_snapshot", true),
					slog.Any("error", fetchErr),
				)
				return false, fetchErr
			}
			fullSnapshot = true
		} else {
			r.logger.Warn("failed to pull deployments",
				slog.Bool("full_snapshot", fullSnapshot),
				slog.Any("error", fetchErr),
			)
			return false, fetchErr
		}
	}

	if len(allItems) == 0 && !fullSnapshot {
		return false, nil
	}

	// Prepare existing users map for pure diff computation
	existingUsersList := r.store.GetAllUsers()
	existingUsersMap := make(map[string]*LocalUserState, len(existingUsersList))
	for _, u := range existingUsersList {
		existingUsersMap[u.Email] = u
	}

	diff := ComputeUserDiff(allItems, existingUsersMap, r.endpointMap, r.store.GetLastRevision(), fullSnapshot)

	var reportItems []model.DeploymentReportItem
	aborted := false

	for _, action := range diff.Actions {
		if ctx.Err() != nil {
			aborted = true
			r.logger.Warn("user reconciliation loop aborted due to context cancellation", slog.Any("error", ctx.Err()))
			break
		}

		op := desiredToOp(action.User.DesiredState)
		if action.IsOrphan {
			r.logger.Info("removing orphaned user not in full snapshot",
				slog.String("credential_id", action.User.CredentialID),
				slog.Int64("endpoint_id", action.User.EndpointID),
				slog.String("revision", action.User.Revision),
				slog.String("email", logger.MaskUser(action.User.Email)),
				slog.String("inbound_tag", action.InboundTag),
				slog.String("op", op),
			)
		} else {
			r.logger.Info("applying deployment change",
				slog.String("credential_id", action.User.CredentialID),
				slog.Int64("endpoint_id", action.User.EndpointID),
				slog.String("revision", action.User.Revision),
				slog.String("inbound_tag", action.InboundTag),
				slog.String("op", op),
			)
		}

		appliedState, applyErr := r.applyWithRetry(ctx, action.InboundTag, action.User, action.ForceRecreate)
		if applyErr != nil && (errors.Is(applyErr, context.Canceled) || errors.Is(applyErr, context.DeadlineExceeded) || ctx.Err() != nil) {
			aborted = true
			r.logger.Warn("user reconciliation aborted during apply due to context cancellation",
				slog.String("credential_id", action.User.CredentialID),
				slog.Any("error", applyErr),
			)
			break
		}

		action.User.AppliedState = appliedState
		action.User.AppliedAt = time.Now()

		var errStr *string
		if applyErr != nil {
			desensitized := logger.MaskError(applyErr.Error())
			errStr = &desensitized
			action.User.LastError = desensitized
		} else {
			action.User.LastError = ""
		}

		r.store.SetUser(action.User)

		reportItems = append(reportItems, model.DeploymentReportItem{
			CredentialID: action.User.CredentialID,
			EndpointID:   action.User.EndpointID,
			AppliedState: action.User.AppliedState,
			Revision:     action.User.Revision,
			AppliedAt:    action.User.AppliedAt,
			Error:        errStr,
			XrayUserKey:  action.User.Email,
		})
	}

	if len(reportItems) > 0 {
		reportCtx := ctx
		if aborted {
			// If aborted, use short background context so completed items can still be reported
			var reportCancel context.CancelFunc
			reportCtx, reportCancel = context.WithTimeout(context.Background(), 2*time.Second)
			defer reportCancel()
		}
		if r.reportChanges(reportCtx, reportItems) {
			if depth >= 1 {
				return false, nil
			}
			r.logger.Info("triggering full refetch due to stale_revision conflicts",
				slog.Int("conflicts", len(reportItems)),
			)
			r.store.SetLastRevision("")
			_ = r.store.Save()
			return r.SyncDeployments(ctx, true, depth+1)
		}
	}

	if aborted {
		_ = r.store.Save()
		return false, ctx.Err()
	}

	if compareRevision(diff.MaxRevision, r.store.GetLastRevision()) > 0 {
		r.store.SetLastRevision(diff.MaxRevision)
	}

	if err := r.store.Save(); err != nil {
		r.logger.Error("failed to save state file", slog.Any("error", err))
		return false, fmt.Errorf("failed to save state file: %w", err)
	}

	durationMs := float64(time.Since(startTime).Microseconds()) / 1000.0
	if len(allItems) > 0 || fullSnapshot {
		r.logger.Info("synced deployments successfully",
			slog.Bool("full_snapshot", fullSnapshot),
			slog.Int("pulled", len(allItems)),
			slog.Int("reported", len(reportItems)),
			slog.Float64("duration_ms", durationMs),
			slog.String("revision", diff.MaxRevision),
		)
	}

	return false, nil
}

// ReapplyActiveUsers restores all active users to Xray upon reconnect or startup.
func (r *UserReconciler) ReapplyActiveUsers(ctx context.Context) {
	activeUsers := r.store.GetAllActiveUsers()
	if len(activeUsers) == 0 {
		return
	}

	r.logger.Info("reapplying active users to xray", slog.Int("count", len(activeUsers)))
	successCount := 0
	for _, u := range activeUsers {
		inboundTag := r.endpointMap[u.EndpointID]
		if inboundTag == "" {
			inboundTag = u.InboundTag
		}
		if inboundTag == "" {
			continue
		}
		if !IsSupportedUserScheme(u.Scheme) {
			continue
		}

		err := r.operator.UpsertUser(ctx, inboundTag, u, false)
		if err != nil {
			r.logger.Error("failed to reapply user to inbound",
				slog.String("credential_id", u.CredentialID),
				slog.Int64("endpoint_id", u.EndpointID),
				slog.String("email", logger.MaskUser(u.Email)),
				slog.String("inbound_tag", inboundTag),
				slog.String("revision", u.Revision),
				slog.String("op", "upsert"),
				slog.Any("error", err),
			)
		} else {
			successCount++
			r.logger.Info("successfully reapplied user to xray",
				slog.String("credential_id", u.CredentialID),
				slog.Int64("endpoint_id", u.EndpointID),
				slog.String("email", logger.MaskUser(u.Email)),
				slog.String("inbound_tag", inboundTag),
				slog.String("revision", u.Revision),
			)
		}
	}
	r.logger.Info("finished reapplying users",
		slog.Int("restored", successCount),
		slog.Int("total", len(activeUsers)),
	)
}

// HandleDrift processes drift items from /state/sync response.
func (r *UserReconciler) HandleDrift(ctx context.Context, drift []model.StateSyncDriftItem) ([]model.DeploymentReportItem, bool) {
	var extraReports []model.DeploymentReportItem
	needFullPull := false

	for _, d := range drift {
		switch strings.ToLower(d.Reason) {
		case "extra":
			for _, u := range r.store.GetAllUsers() {
				if u.CredentialID == d.CredentialID && u.EndpointID == d.EndpointID {
					r.logger.Info("correcting extra user from drift",
						slog.String("credential_id", d.CredentialID),
						slog.Int64("endpoint_id", d.EndpointID),
						slog.String("revision", u.Revision),
						slog.String("drift", d.Reason),
						slog.String("op", "remove"),
					)
					_, _ = r.applyWithRetry(ctx, u.InboundTag, &LocalUserState{
						CredentialID: u.CredentialID,
						EndpointID:   u.EndpointID,
						InboundTag:   u.InboundTag,
						Scheme:       u.Scheme,
						Email:        u.Email,
						DesiredState: "revoked",
						Revision:     u.Revision,
					}, false)
					u.AppliedState = "revoked"
					u.AppliedAt = time.Now()
					r.store.SetUser(u)
					extraReports = append(extraReports, model.DeploymentReportItem{
						CredentialID: u.CredentialID,
						EndpointID:   u.EndpointID,
						AppliedState: "revoked",
						Revision:     u.Revision,
						AppliedAt:    u.AppliedAt,
						XrayUserKey:  u.Email,
					})
				}
			}
		default:
			needFullPull = true
			for _, u := range r.store.GetAllUsers() {
				if u.CredentialID == d.CredentialID && u.EndpointID == d.EndpointID {
					if d.CurrentRevision != "" && compareRevision(u.Revision, d.CurrentRevision) < 0 {
						u.Revision = "0"
						r.store.SetUser(u)
					} else if d.Revision != "" && compareRevision(u.Revision, d.Revision) != 0 {
						u.Revision = "0"
						r.store.SetUser(u)
					}
				}
			}
			r.logger.Info("marking drifted item for refresh",
				slog.String("credential_id", d.CredentialID),
				slog.Int64("endpoint_id", d.EndpointID),
				slog.String("revision", d.CurrentRevision),
				slog.String("drift", d.Reason),
			)
		}
	}

	_ = r.store.Save()
	return extraReports, needFullPull
}
