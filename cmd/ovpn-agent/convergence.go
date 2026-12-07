package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"ovpn/internal/model"
	"ovpn/internal/stats"
	"ovpn/internal/store/remote"
)

// ErrAgentShuttingDown is returned by convergence operations admitted after the
// coordinator has entered its shutdown/drain phase.
var ErrAgentShuttingDown = errors.New("ovpn-agent is shutting down")

// defaultConvergenceOpTimeout bounds a single runtime RPC so a stuck Xray API cannot
// hold a serialized convergence section (and the shutdown drain) open indefinitely.
const defaultConvergenceOpTimeout = 15 * time.Second

// GuardKind identifies which authoritative rule rejected a runtime add.
type GuardKind string

const (
	GuardQuota  GuardKind = "quota"
	GuardExpiry GuardKind = "expiry"
)

// GuardError is the typed rejection returned by the authoritative add guard so HTTP
// handlers can map it to 409 while keeping the historical response messages.
type GuardError struct {
	Kind   GuardKind
	Email  string
	Reason string
}

func (e *GuardError) Error() string { return e.Reason }

// userTagRef identifies one (email, inbound tag) runtime membership decision.
type userTagRef struct {
	Email string
	Tag   string
}

// ReconcileReport summarizes one full convergence pass.
type ReconcileReport struct {
	Now                 time.Time
	TagsEvaluated       int
	Added               []userTagRef
	AlreadyPresent      []userTagRef
	Removed             []userTagRef
	AlreadyAbsent       []userTagRef
	QuotaBlockedEmails  []string
	ExpiryBlockedEmails []string
	Failures            []error
}

// ResetOutcome is the truthful result of a manual /quota/reset.
type ResetOutcome struct {
	Email            string
	Restored         bool
	Reason           string // "", "quota", "expiry"
	UserKnown        bool
	EffectiveEnabled bool
	QuotaAllowed     bool
	Tags             []string
}

// AddRuntimeResult reports side effects of the guarded runtime add.
type AddRuntimeResult struct {
	StaleBlockCleared bool
	AlreadyPresent    bool
}

// tagDecision is the pure projection of authoritative DB state onto one inbound.
type tagDecision struct {
	tag            string
	uuid           string
	desiredPresent bool
	reason         string // "", "quota", "expiry"
	quotaBan       bool
	expiryBan      bool
}

// Coordinator is the single serialization and convergence point for every mutation of
// Xray user membership performed by the agent: /quota/sync, /users/sync, /quota/reset,
// /runtime/user/add, /runtime/user/remove and the collector's periodic enforcement all
// pass through runSerialized. Within one critical section the coordinator reads the
// committed database state, computes the desired membership with the precedence
// quota-ban > expiry-disable > runtime-add, and projects it idempotently to Xray.
//
// The global lock deliberately serializes whole read-decide-write sections (not just
// individual gRPC calls): per-RPC serialization alone still allows two operations to
// interleave their decisions and writes, which is what made banned users get re-added
// and reset/remove results flap under concurrency.
type Coordinator struct {
	store   *remote.Store
	runtime stats.RuntimeManager
	logger  *slog.Logger
	metrics *agentMetrics
	now     func() time.Time

	opTimeout time.Duration

	mu      sync.Mutex
	wg      sync.WaitGroup
	closeMu sync.Mutex
	closing bool
}

// NewCoordinator builds the convergence coordinator.
func NewCoordinator(store *remote.Store, runtime stats.RuntimeManager, logger *slog.Logger, metrics *agentMetrics) *Coordinator {
	return &Coordinator{
		store:     store,
		runtime:   runtime,
		logger:    logger,
		metrics:   metrics,
		now:       time.Now,
		opTimeout: defaultConvergenceOpTimeout,
	}
}

// runSerialized admits and tracks one convergence operation and runs fn while holding
// the global convergence lock. Every mutating endpoint and background reconcile uses it.
func (c *Coordinator) runSerialized(ctx context.Context, fn func(context.Context) error) error {
	c.closeMu.Lock()
	if c.closing {
		c.closeMu.Unlock()
		return ErrAgentShuttingDown
	}
	c.wg.Add(1)
	c.closeMu.Unlock()
	defer c.wg.Done()

	c.mu.Lock()
	defer c.mu.Unlock()
	return fn(ctx)
}

// Shutdown marks the coordinator closing and waits for every admitted operation to
// finish (or the context to expire). It is called during process shutdown after the HTTP
// server has stopped accepting new requests, so no runtime write can start after the
// drain window closes.
func (c *Coordinator) Shutdown(ctx context.Context) error {
	c.closeMu.Lock()
	c.closing = true
	c.closeMu.Unlock()

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SyncQuotaPolicies commits a full quota-policy replacement and converges the whole
// runtime to the unified authoritative state in the same serialized section. The policy
// commit happens inside the section so a concurrent reset/add cannot decide against a
// mix of old and new policy rows.
func (c *Coordinator) SyncQuotaPolicies(ctx context.Context, users []model.QuotaUserPolicy) (*ReconcileReport, error) {
	var report *ReconcileReport
	err := c.runSerialized(ctx, func(ctx context.Context) error {
		if err := c.store.ReplaceQuotaPolicies(ctx, users); err != nil {
			c.recordDBWriteError("replace_quota_policy")
			return fmt.Errorf("replace quota policies: %w", err)
		}
		var reconcileErr error
		report, reconcileErr = c.reconcileAllLocked(ctx, c.currentTime().UTC())
		return reconcileErr
	})
	return report, err
}

// SyncUserPolicies commits a full user-policy replacement and converges the whole runtime
// to the unified authoritative state. Unlike the legacy expiry-only pass, this projects
// the complete desired set (including restoring healthy users that are missing).
func (c *Coordinator) SyncUserPolicies(ctx context.Context, users []model.UserPolicy) (*ReconcileReport, error) {
	var report *ReconcileReport
	err := c.runSerialized(ctx, func(ctx context.Context) error {
		if err := c.store.ReplaceUserPolicies(ctx, users); err != nil {
			c.recordDBWriteError("replace_user_policy")
			return fmt.Errorf("replace user policies: %w", err)
		}
		var reconcileErr error
		report, reconcileErr = c.reconcileAllLocked(ctx, c.currentTime().UTC())
		return reconcileErr
	})
	return report, err
}

// ResetQuota clears the durable quota-block marker for one email and then converges that
// email's inbounds against the fresh authoritative state. The runtime identity is restored
// only when the user is effectively enabled (enabled and unexpired) and the quota policy
// does not currently deny membership; otherwise only local state is updated and the outcome
// truthfully reports why no identity was restored.
func (c *Coordinator) ResetQuota(ctx context.Context, email string) (*ResetOutcome, error) {
	email = strings.TrimSpace(email)
	outcome := &ResetOutcome{Email: email}
	err := c.runSerialized(ctx, func(ctx context.Context) error {
		// The manual reset always records the local clear first; the subsequent reconciliation
		// re-evaluates the committed policy/usage and re-asserts the durable block when the
		// quota cap is still breached.
		if err := c.store.SetQuotaBlocked(ctx, email, false, nil); err != nil {
			c.recordDBWriteError("quota_reset")
			return fmt.Errorf("quota reset persist: %w", err)
		}
		report, err := c.reconcileEmailByEmailLocked(ctx, c.currentTime().UTC(), email)
		if err != nil {
			return err
		}
		outcome.Tags = report.tags()
		outcome.UserKnown = report.userKnown
		outcome.EffectiveEnabled = report.effectiveEnabled
		outcome.QuotaAllowed = !report.anyQuotaBan
		switch {
		case report.anyQuotaBan:
			outcome.Reason = string(GuardQuota)
		case report.anyExpiryBan:
			outcome.Reason = string(GuardExpiry)
		default:
			outcome.Reason = ""
		}
		outcome.Restored = report.anyRestored
		return nil
	})
	return outcome, err
}

// AddRuntimeUser applies the authoritative admission rules for the explicit runtime add
// entry point and then ensures the identity exists in Xray. Banned/disabled/expired users
// are rejected with a typed GuardError (HTTP 409) and can never be re-added through this
// or any other entry point while the authoritative state denies them.
func (c *Coordinator) AddRuntimeUser(ctx context.Context, inboundTag, email, uuid string) (*AddRuntimeResult, error) {
	tag := normalizeInboundTag(inboundTag)
	result := &AddRuntimeResult{}
	err := c.runSerialized(ctx, func(ctx context.Context) error {
		now := c.currentTime().UTC()

		// 1) Durable quota-block marker. A block whose quota policy was removed or disabled
		//    is stale and is cleared (mirroring quota-enforcer disable semantics); an active
		//    quota policy keeps the ban authoritative.
		qstate, found, err := c.store.GetQuotaState(ctx, email)
		if err != nil {
			c.recordDBWriteError("quota_get_state")
			return fmt.Errorf("quota state lookup: %w", err)
		}
		qps, err := c.store.ListQuotaPolicies(ctx)
		if err != nil {
			c.recordDBWriteError("quota_list_policy")
			return fmt.Errorf("quota policy lookup: %w", err)
		}
		var emailQuotaPolicies []model.QuotaUserPolicy
		for _, qp := range qps {
			if strings.TrimSpace(qp.Email) == email {
				emailQuotaPolicies = append(emailQuotaPolicies, qp)
			}
		}
		if found && qstate.Blocked {
			anyEnabled := false
			for _, qp := range emailQuotaPolicies {
				if qp.QuotaEnabled {
					anyEnabled = true
					break
				}
			}
			if anyEnabled {
				return &GuardError{Kind: GuardQuota, Email: email, Reason: "user is blocked by rolling 30d quota"}
			}
			if err := c.store.SetQuotaBlocked(ctx, email, false, nil); err != nil {
				c.recordDBWriteError("quota_set_blocked")
				return fmt.Errorf("clear stale quota block: %w", err)
			}
			result.StaleBlockCleared = true
		}

		// 2) Computed hard-cap evaluation for the requested inbound (covers a block marker
		//    that lags a freshly committed tighter quota).
		usageMap, err := c.store.ListUsageBetween(ctx, now.Add(-stats.DefaultQuotaWindow), now)
		if err != nil {
			return fmt.Errorf("usage lookup: %w", err)
		}
		for _, qp := range emailQuotaPolicies {
			if normalizeInboundTag(qp.InboundTag) != tag || !qp.QuotaEnabled {
				continue
			}
			limit := stats.DefaultWindow30DQuotaBytes
			if qp.MonthlyQuotaByte != nil && *qp.MonthlyQuotaByte > 0 {
				limit = *qp.MonthlyQuotaByte
			}
			if limit > 0 && usageMap[email] >= limit {
				return &GuardError{Kind: GuardQuota, Email: email, Reason: "user is blocked by rolling 30d quota"}
			}
		}

		// 3) Expiry / manual-enabled state for the requested inbound.
		ups, err := c.store.ListUserPolicies(ctx)
		if err != nil {
			c.recordDBWriteError("user_get_policy")
			return fmt.Errorf("user policy lookup: %w", err)
		}
		var userRow *model.UserPolicy
		for i := range ups {
			up := ups[i]
			if strings.TrimSpace(up.Email) == email && normalizeInboundTag(up.InboundTag) == tag {
				userRow = &up
				break
			}
		}
		if userRow == nil {
			for i := range ups {
				if strings.TrimSpace(ups[i].Email) == email {
					userRow = &ups[i]
					break
				}
			}
		}
		if userRow != nil && !model.IsEffectivelyEnabled(userRow.Enabled, userRow.ExpiryAt, now) {
			return &GuardError{Kind: GuardExpiry, Email: email, Reason: "user is disabled or expired"}
		}

		// 4) Authoritative admission passed; ensure the runtime identity exists.
		already, err := c.applyAdd(ctx, tag, email, uuid)
		if err != nil {
			return err
		}
		result.AlreadyPresent = already
		return nil
	})
	return result, err
}

// RemoveRuntimeUser serializes an explicit runtime removal. Removing an absent user is
// idempotent and reported as absent=true; unexpected runtime failures are returned.
func (c *Coordinator) RemoveRuntimeUser(ctx context.Context, inboundTag, email string) (absent bool, err error) {
	tag := normalizeInboundTag(inboundTag)
	err = c.runSerialized(ctx, func(ctx context.Context) error {
		var removeErr error
		absent, removeErr = c.applyRemove(ctx, tag, email)
		return removeErr
	})
	return absent, err
}

// ReconcileAll converges every email present in either policy table. Used by sync handlers,
// startup, and the collector's periodic enforcement.
func (c *Coordinator) ReconcileAll(ctx context.Context, now time.Time) (*ReconcileReport, error) {
	var report *ReconcileReport
	err := c.runSerialized(ctx, func(ctx context.Context) error {
		var reconcileErr error
		report, reconcileErr = c.reconcileAllLocked(ctx, now.UTC())
		return reconcileErr
	})
	return report, err
}

// emailReconcileResult is the per-email outcome used by Reset.
type emailReconcileResult struct {
	plans            []tagDecision
	userKnown        bool
	effectiveEnabled bool
	anyQuotaBan      bool
	anyExpiryBan     bool
	anyRestored      bool
}

func (r *emailReconcileResult) tags() []string {
	out := make([]string, 0, len(r.plans))
	for _, p := range r.plans {
		out = append(out, p.tag)
	}
	sort.Strings(out)
	return out
}

// reconcileAllLocked loads the full authoritative snapshot once and converges every email.
// Callers must hold c.mu (via runSerialized).
func (c *Coordinator) reconcileAllLocked(ctx context.Context, now time.Time) (*ReconcileReport, error) {
	quotaPolicies, err := c.store.ListQuotaPolicies(ctx)
	if err != nil {
		return nil, fmt.Errorf("list quota policies: %w", err)
	}
	userPolicies, err := c.store.ListUserPolicies(ctx)
	if err != nil {
		return nil, fmt.Errorf("list user policies: %w", err)
	}
	states, err := c.store.ListQuotaStates(ctx)
	if err != nil {
		return nil, fmt.Errorf("list quota states: %w", err)
	}
	usage, err := c.store.ListUsageBetween(ctx, now.Add(-stats.DefaultQuotaWindow), now)
	if err != nil {
		return nil, fmt.Errorf("list window usage: %w", err)
	}

	qByEmail := groupQuotaPolicies(quotaPolicies)
	uByEmail := groupUserPolicies(userPolicies)
	emailSet := make(map[string]struct{})
	for email := range qByEmail {
		emailSet[email] = struct{}{}
	}
	for email := range uByEmail {
		emailSet[email] = struct{}{}
	}
	emails := make([]string, 0, len(emailSet))
	for email := range emailSet {
		emails = append(emails, email)
	}
	sort.Strings(emails)

	report := &ReconcileReport{Now: now}
	var firstErr error
	for _, email := range emails {
		state := states[email]
		result, err := c.convergeEmailLocked(ctx, now, email, qByEmail[email], uByEmail[email], state, true, usage[email], report)
		if err != nil {
			firstErr = combineConvergenceError(firstErr, err)
			report.Failures = append(report.Failures, err)
			if c.logger != nil {
				c.logger.Warn("convergence for user failed", "email", email, "error", err)
			}
			continue
		}
		if result.anyQuotaBan {
			report.QuotaBlockedEmails = append(report.QuotaBlockedEmails, email)
		}
		if result.anyExpiryBan {
			report.ExpiryBlockedEmails = append(report.ExpiryBlockedEmails, email)
		}
	}
	sort.Strings(report.QuotaBlockedEmails)
	sort.Strings(report.ExpiryBlockedEmails)
	if c.metrics != nil {
		c.metrics.setQuotaBlockedUsers(len(report.QuotaBlockedEmails))
	}
	return report, firstErr
}

// reconcileEmailByEmailLocked converges a single email, loading its snapshot fresh.
// Callers must hold c.mu.
func (c *Coordinator) reconcileEmailByEmailLocked(ctx context.Context, now time.Time, email string) (*emailReconcileResult, error) {
	quotaPolicies, err := c.store.ListQuotaPolicies(ctx)
	if err != nil {
		return nil, fmt.Errorf("list quota policies: %w", err)
	}
	userPolicies, err := c.store.ListUserPolicies(ctx)
	if err != nil {
		return nil, fmt.Errorf("list user policies: %w", err)
	}
	state, found, err := c.store.GetQuotaState(ctx, email)
	if err != nil {
		return nil, fmt.Errorf("get quota state: %w", err)
	}
	if !found {
		state = remote.QuotaState{Email: email}
	}
	usage, err := c.store.ListUsageBetween(ctx, now.Add(-stats.DefaultQuotaWindow), now)
	if err != nil {
		return nil, fmt.Errorf("list window usage: %w", err)
	}
	qRows := filterQuotaByEmail(quotaPolicies, email)
	uRows := filterUserByEmail(userPolicies, email)
	report := &ReconcileReport{Now: now}
	return c.convergeEmailLocked(ctx, now, email, qRows, uRows, state, found, usage[email], report)
}

// convergeEmailLocked computes the per-tag decisions for one email, projects them to
// Xray idempotently, and persists the derived quota-block marker once the runtime actions
// for the email succeeded. Callers must hold c.mu.
func (c *Coordinator) convergeEmailLocked(
	ctx context.Context,
	now time.Time,
	email string,
	qRows []model.QuotaUserPolicy,
	uRows []model.UserPolicy,
	state remote.QuotaState,
	stateFound bool,
	emailUsage int64,
	report *ReconcileReport,
) (*emailReconcileResult, error) {
	plans := planEmailDecisions(now, email, qRows, uRows, state, stateFound, emailUsage, stats.DefaultWindow30DQuotaBytes)
	result := &emailReconcileResult{plans: plans, userKnown: len(uRows) > 0}
	allUserEffective := len(uRows) > 0
	for _, up := range uRows {
		if !model.IsEffectivelyEnabled(up.Enabled, up.ExpiryAt, now) {
			allUserEffective = false
		}
	}
	result.effectiveEnabled = allUserEffective

	var emailErr error
	quotaTarget := false
	hasQuotaPolicy := len(qRows) > 0
	for _, p := range plans {
		report.TagsEvaluated++
		if p.quotaBan {
			result.anyQuotaBan = true
			quotaTarget = true
		}
		if p.expiryBan {
			result.anyExpiryBan = true
		}
		ref := userTagRef{Email: email, Tag: p.tag}

		if !p.desiredPresent {
			absent, err := c.applyRemove(ctx, p.tag, email)
			if err != nil {
				emailErr = combineConvergenceError(emailErr, fmt.Errorf("remove %s/%s: %w", email, p.tag, err))
				c.recordQuotaEventForPlan(p, "block", "error")
				continue
			}
			c.recordQuotaEventForPlan(p, "block", "success")
			if absent {
				report.AlreadyAbsent = append(report.AlreadyAbsent, ref)
			} else {
				report.Removed = append(report.Removed, ref)
			}
			continue
		}

		if strings.TrimSpace(p.uuid) == "" {
			emailErr = combineConvergenceError(emailErr, fmt.Errorf("runtime identity incomplete for %s/%s", email, p.tag))
			continue
		}
		already, err := c.applyAdd(ctx, p.tag, email, p.uuid)
		if err != nil {
			emailErr = combineConvergenceError(emailErr, fmt.Errorf("add %s/%s: %w", email, p.tag, err))
			c.recordQuotaEventForPlan(p, "unblock", "error")
			continue
		}
		result.anyRestored = true
		c.recordQuotaEventForPlan(p, "unblock", "success")
		if already {
			report.AlreadyPresent = append(report.AlreadyPresent, ref)
		} else {
			report.Added = append(report.Added, ref)
		}
	}

	// Persist the derived quota decision only after the runtime projection for the email
	// succeeded; a failed runtime write leaves the marker as-is so guards and the next
	// reconciliation retry the same idempotent transition.
	if hasQuotaPolicy && emailErr == nil {
		var blockedAt *time.Time
		if quotaTarget {
			t := now.UTC()
			blockedAt = &t
		}
		if err := c.store.SetQuotaBlocked(ctx, email, quotaTarget, blockedAt); err != nil {
			c.recordDBWriteError("quota_set_blocked")
			emailErr = combineConvergenceError(emailErr, fmt.Errorf("persist quota block for %s: %w", email, err))
		}
	}
	return result, emailErr
}

// planEmailDecisions builds the ordered per-tag desired-state decisions for one email.
// Precedence is quota-ban first, then expiry/disabled, then runtime-add.
func planEmailDecisions(
	now time.Time,
	email string,
	qRows []model.QuotaUserPolicy,
	uRows []model.UserPolicy,
	state remote.QuotaState,
	stateFound bool,
	usage int64,
	defaultQuota int64,
) []tagDecision {
	type tagKey struct{ tag string }
	qByTag := make(map[string]model.QuotaUserPolicy)
	uByTag := make(map[string]model.UserPolicy)
	tags := make(map[string]struct{})
	for _, qp := range qRows {
		tag := normalizeInboundTag(qp.InboundTag)
		qByTag[tag] = qp
		tags[tag] = struct{}{}
	}
	for _, up := range uRows {
		tag := normalizeInboundTag(up.InboundTag)
		uByTag[tag] = up
		tags[tag] = struct{}{}
	}
	ordered := make([]string, 0, len(tags))
	for tag := range tags {
		ordered = append(ordered, tag)
	}
	sort.Strings(ordered)

	plans := make([]tagDecision, 0, len(ordered))
	for _, tag := range ordered {
		var qp *model.QuotaUserPolicy
		if row, ok := qByTag[tag]; ok {
			rowCopy := row
			qp = &rowCopy
		}
		var up *model.UserPolicy
		if row, ok := uByTag[tag]; ok {
			rowCopy := row
			up = &rowCopy
		}
		plans = append(plans, planTagDecision(now, tag, qp, up, state, stateFound, usage, defaultQuota))
	}
	return plans
}

// planTagDecision is the pure authority projection for one inbound.
func planTagDecision(
	now time.Time,
	tag string,
	qp *model.QuotaUserPolicy,
	up *model.UserPolicy,
	state remote.QuotaState,
	stateFound bool,
	usage int64,
	defaultQuota int64,
) tagDecision {
	d := tagDecision{tag: tag}

	quotaBan := false
	if qp != nil {
		limit := defaultQuota
		if qp.MonthlyQuotaByte != nil && *qp.MonthlyQuotaByte > 0 {
			limit = *qp.MonthlyQuotaByte
		}
		// Hard rolling-window cap, inclusive at the boundary (matches enforcement).
		if qp.QuotaEnabled && limit > 0 && usage >= limit {
			quotaBan = true
		}
	}
	// The persisted block marker is the durable record of a quota ban. It stays authoritative
	// while quota enforcement is active and the rolling evaluation has not lifted it; when
	// usage has dropped below the cap (or quota was disabled/removed) the reconciliation
	// performs the idempotent unblock projection and clears the marker.
	if stateFound && state.Blocked {
		switch {
		case qp == nil || !qp.QuotaEnabled:
			// Quota enforcement no longer applies to this email/tag: stale marker is lifted.
		default:
			limit := defaultQuota
			if qp.MonthlyQuotaByte != nil && *qp.MonthlyQuotaByte > 0 {
				limit = *qp.MonthlyQuotaByte
			}
			liftedByUsage := limit > 0 && usage < limit
			if !liftedByUsage {
				quotaBan = true
			}
		}
	}

	expiryBan := up != nil && !model.IsEffectivelyEnabled(up.Enabled, up.ExpiryAt, now)
	d.quotaBan = quotaBan
	d.expiryBan = expiryBan

	switch {
	case quotaBan:
		d.desiredPresent = false
		d.reason = string(GuardQuota)
	case expiryBan:
		d.desiredPresent = false
		d.reason = string(GuardExpiry)
	default:
		d.desiredPresent = true
	}

	switch {
	case up != nil && strings.TrimSpace(up.UUID) != "":
		d.uuid = strings.TrimSpace(up.UUID)
	case qp != nil:
		d.uuid = strings.TrimSpace(qp.UUID)
	}
	return d
}

// applyAdd performs one idempotent runtime add, normalizing the Xray "already exists"
// outcome to success.
func (c *Coordinator) applyAdd(ctx context.Context, tag, email, uuid string) (bool, error) {
	opCtx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	err := c.runtime.AddUser(opCtx, tag, email, uuid)
	if err == nil {
		return false, nil
	}
	if isRuntimeUserAlreadyPresentError(err) {
		return true, nil
	}
	return false, err
}

// applyRemove performs one idempotent runtime remove, normalizing "user absent" to success.
func (c *Coordinator) applyRemove(ctx context.Context, tag, email string) (bool, error) {
	opCtx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()
	err := c.runtime.RemoveUser(opCtx, tag, email)
	if err == nil {
		return false, nil
	}
	if isRuntimeUserAbsentError(err) {
		return true, nil
	}
	return false, err
}

func (c *Coordinator) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *Coordinator) recordDBWriteError(operation string) {
	if c.metrics != nil {
		c.metrics.OnDBWriteError(operation)
	}
}

func (c *Coordinator) recordQuotaEventForPlan(p tagDecision, action, result string) {
	if c.metrics == nil {
		return
	}
	if p.reason == string(GuardQuota) {
		c.metrics.observeQuotaEvent(action, result)
	}
}

func normalizeInboundTag(tag string) string {
	tag = strings.TrimSpace(tag)
	if tag == "" {
		return "vless-reality"
	}
	return tag
}

func groupQuotaPolicies(rows []model.QuotaUserPolicy) map[string][]model.QuotaUserPolicy {
	out := make(map[string][]model.QuotaUserPolicy)
	for _, p := range rows {
		email := strings.TrimSpace(p.Email)
		if email == "" {
			continue
		}
		out[email] = append(out[email], p)
	}
	return out
}

func groupUserPolicies(rows []model.UserPolicy) map[string][]model.UserPolicy {
	out := make(map[string][]model.UserPolicy)
	for _, p := range rows {
		email := strings.TrimSpace(p.Email)
		if email == "" {
			continue
		}
		out[email] = append(out[email], p)
	}
	return out
}

func filterQuotaByEmail(rows []model.QuotaUserPolicy, email string) []model.QuotaUserPolicy {
	var out []model.QuotaUserPolicy
	for _, p := range rows {
		if strings.TrimSpace(p.Email) == email {
			out = append(out, p)
		}
	}
	return out
}

func filterUserByEmail(rows []model.UserPolicy, email string) []model.UserPolicy {
	var out []model.UserPolicy
	for _, p := range rows {
		if strings.TrimSpace(p.Email) == email {
			out = append(out, p)
		}
	}
	return out
}

func combineConvergenceError(current, next error) error {
	if current != nil {
		return current
	}
	return next
}
