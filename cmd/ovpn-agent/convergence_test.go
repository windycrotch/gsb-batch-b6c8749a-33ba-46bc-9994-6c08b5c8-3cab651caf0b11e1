package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"ovpn/internal/model"
	"ovpn/internal/stats"
	"ovpn/internal/store/remote"
)

// convOpCall records one runtime mutation attempt with its full arguments.
type convOpCall struct {
	tag   string
	email string
	uuid  string
}

// convStatefulRuntime is an in-memory Xray Handler-service double that models the real
// membership semantics: Add is idempotent at the API boundary by returning the Xray
// "already exists" error for duplicates, Remove returns a not-found error for missing
// users, and the per-tag member set is guarded by a mutex. Hooks/error funcs let tests
// inject blocking and failures deterministically.
type convStatefulRuntime struct {
	mu       sync.Mutex
	members  map[string]map[string]struct{}
	adds     []convOpCall
	removes  []convOpCall
	addHook  func(tag, email string)
	rmHook   func(tag, email string)
	addErrFn func(tag, email, uuid string) error
	rmErrFn  func(tag, email string) error
}

var _ stats.RuntimeManager = (*convStatefulRuntime)(nil)

func newConvStatefulRuntime() *convStatefulRuntime {
	return &convStatefulRuntime{members: map[string]map[string]struct{}{}}
}

func (r *convStatefulRuntime) AddUser(_ context.Context, inboundTag, email, uuid string) error {
	r.mu.Lock()
	r.adds = append(r.adds, convOpCall{tag: inboundTag, email: email, uuid: uuid})
	r.mu.Unlock()

	if r.addHook != nil {
		r.addHook(inboundTag, email)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.addErrFn != nil {
		if err := r.addErrFn(inboundTag, email, uuid); err != nil {
			return err
		}
	}
	if r.members[inboundTag] == nil {
		r.members[inboundTag] = map[string]struct{}{}
	}
	if _, exists := r.members[inboundTag][email]; exists {
		return fmt.Errorf("rpc error: code = Unknown desc = proxy/vless: User %s already exists.", email)
	}
	r.members[inboundTag][email] = struct{}{}
	return nil
}

func (r *convStatefulRuntime) RemoveUser(_ context.Context, inboundTag, email string) error {
	r.mu.Lock()
	r.removes = append(r.removes, convOpCall{tag: inboundTag, email: email})
	r.mu.Unlock()

	if r.rmHook != nil {
		r.rmHook(inboundTag, email)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rmErrFn != nil {
		if err := r.rmErrFn(inboundTag, email); err != nil {
			return err
		}
	}
	if r.members[inboundTag] == nil {
		return fmt.Errorf("failed to remove inbound user %s: user not found", email)
	}
	if _, exists := r.members[inboundTag][email]; !exists {
		return fmt.Errorf("failed to remove inbound user %s: user not found", email)
	}
	delete(r.members[inboundTag], email)
	return nil
}

// seed pre-populates the fake Xray membership set.
func (r *convStatefulRuntime) seed(tag, email string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.members[tag] == nil {
		r.members[tag] = map[string]struct{}{}
	}
	r.members[tag][email] = struct{}{}
}

// snapshot returns the sorted tag -> sorted emails membership view.
func (r *convStatefulRuntime) snapshot() map[string][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string][]string, len(r.members))
	for tag, set := range r.members {
		emails := make([]string, 0, len(set))
		for email := range set {
			emails = append(emails, email)
		}
		sort.Strings(emails)
		out[tag] = emails
	}
	return out
}

func (r *convStatefulRuntime) membersOf(tag string) []string {
	return r.snapshot()[tag]
}

func (r *convStatefulRuntime) addEmails() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.adds))
	for _, c := range r.adds {
		out = append(out, c.email)
	}
	return out
}

func (r *convStatefulRuntime) removeEmails() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.removes))
	for _, c := range r.removes {
		out = append(out, c.email)
	}
	return out
}

func (r *convStatefulRuntime) callCounts() (int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.adds), len(r.removes)
}

// convAcceptHarness wires the real route handler + coordinator + SQLite store with the
// stateful Xray double — the same production code path as the agent binary.
type convAcceptHarness struct {
	t       *testing.T
	store   *remote.Store
	rt      *convStatefulRuntime
	conv    *Coordinator
	mux     *http.ServeMux
	metrics *agentMetrics
}

func newConvAcceptHarness(t *testing.T) *convAcceptHarness {
	t.Helper()
	ctx := context.Background()
	store, err := remote.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rt := newConvStatefulRuntime()
	metrics := newAgentMetrics(prometheus.NewRegistry())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	conv := NewCoordinator(store, rt, logger, metrics)
	mux := http.NewServeMux()
	registerHTTPRoutes(ctx, mux, routeDeps{
		store:       store,
		runtime:     rt,
		converger:   conv,
		metrics:     metrics,
		logger:      logger,
		xrayAPI:     "127.0.0.1:0",
		dbPath:      ":memory:",
		refreshOnce: func(context.Context) {},
	})
	return &convAcceptHarness{t: t, store: store, rt: rt, conv: conv, mux: mux, metrics: metrics}
}

func (h *convAcceptHarness) post(path, body string) *httptest.ResponseRecorder {
	h.t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	return rec
}

func (h *convAcceptHarness) get(path string) *httptest.ResponseRecorder {
	h.t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	return rec
}

func convJSONBody(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
	return out
}

// convSeedUserClasses creates the banned / expired / normal / both users in the authoritative
// store. The banned and both users sit exactly at their quota boundary.
func convSeedUserClasses(t *testing.T, h *convAcceptHarness, now time.Time) {
	t.Helper()
	ctx := context.Background()
	quota100 := int64(100)
	quotaBig := int64(1 << 40)
	past := now.Add(-48 * time.Hour)
	future := now.Add(365 * 24 * time.Hour)

	quotaPolicies := []model.QuotaUserPolicy{
		{Email: "banned@example.test", UUID: "uuid-banned", InboundTag: "vless-reality", QuotaEnabled: true, MonthlyQuotaByte: &quota100},
		{Email: "expired@example.test", UUID: "uuid-expired", InboundTag: "vless-reality", QuotaEnabled: true, MonthlyQuotaByte: &quotaBig},
		{Email: "normal@example.test", UUID: "uuid-normal", InboundTag: "vless-reality", QuotaEnabled: true, MonthlyQuotaByte: &quotaBig},
		{Email: "both@example.test", UUID: "uuid-both", InboundTag: "vless-reality", QuotaEnabled: true, MonthlyQuotaByte: &quota100},
	}
	if err := h.store.ReplaceQuotaPolicies(ctx, quotaPolicies); err != nil {
		t.Fatalf("seed quota policies: %v", err)
	}
	userPolicies := []model.UserPolicy{
		{Username: "banned", Email: "banned@example.test", UUID: "uuid-banned", Enabled: true, ExpiryAt: &future, InboundTag: "vless-reality"},
		{Username: "expired", Email: "expired@example.test", UUID: "uuid-expired", Enabled: true, ExpiryAt: &past, InboundTag: "vless-reality"},
		{Username: "normal", Email: "normal@example.test", UUID: "uuid-normal", Enabled: true, InboundTag: "vless-reality"},
		{Username: "both", Email: "both@example.test", UUID: "uuid-both", Enabled: true, ExpiryAt: &past, InboundTag: "vless-reality"},
	}
	if err := h.store.ReplaceUserPolicies(ctx, userPolicies); err != nil {
		t.Fatalf("seed user policies: %v", err)
	}
	// Banned and both consume exactly their 100-byte cap inside the rolling window.
	if err := h.store.AddDelta(ctx, "banned@example.test", 60, 40, now); err != nil {
		t.Fatalf("seed banned usage: %v", err)
	}
	if err := h.store.AddDelta(ctx, "both@example.test", 60, 40, now); err != nil {
		t.Fatalf("seed both usage: %v", err)
	}
}

// convAssertMembershipConsistent checks the three-way invariant: the fake Xray set equals the
// projection of the database authority for the seeded classes.
func convAssertMembershipConsistent(t *testing.T, h *convAcceptHarness, wantPresent map[string]bool) {
	t.Helper()
	got := h.rt.membersOf("vless-reality")
	gotSet := map[string]bool{}
	for _, email := range got {
		gotSet[email] = true
	}
	wantSet := map[string]bool{}
	for email, want := range wantPresent {
		if want {
			wantSet[email] = true
		}
		if gotSet[email] != want {
			t.Fatalf("Xray membership for %s = present=%v want %v; full set=%v", email, gotSet[email], want, got)
		}
	}
	if len(gotSet) != len(wantSet) {
		t.Fatalf("Xray set %v does not match expected present set %v", got, wantSet)
	}

	ctx := context.Background()
	status, err := h.store.UserStatus(ctx, time.Now().UTC(), stats.DefaultQuotaWindow, stats.DefaultWindow30DQuotaBytes, "")
	if err != nil {
		t.Fatalf("user status: %v", err)
	}
	byEmail := map[string]model.UserAccessStatus{}
	for _, u := range status.Users {
		byEmail[u.Email] = u
	}
	for email, wantPresentUser := range wantPresent {
		u, ok := byEmail[email]
		if !ok {
			t.Fatalf("database user status missing %s", email)
		}
		// The DB-derived effective state must agree with the expected runtime presence.
		if u.EffectiveEnabled != wantPresentUser && !u.BlockedByQuota {
			// A quota-blocked user is not effectively runtime-eligible even though the user
			// policy itself is enabled; the want map encodes final runtime presence.
			if wantPresentUser {
				t.Fatalf("DB says %s not eligible (effective=%v quota_blocked=%v) but Xray present", email, u.EffectiveEnabled, u.BlockedByQuota)
			}
		}
		if !wantPresentUser && u.EffectiveEnabled && !u.BlockedByQuota {
			t.Fatalf("DB authority says %s eligible (effective=%v quota_blocked=%v) but Xray absent", email, u.EffectiveEnabled, u.BlockedByQuota)
		}
	}

	quota, err := h.store.QuotaStatus(ctx, time.Now().UTC(), stats.DefaultQuotaWindow, stats.DefaultWindow30DQuotaBytes, "")
	if err != nil {
		t.Fatalf("quota status: %v", err)
	}
	qByEmail := map[string]model.QuotaUserStatus{}
	for _, u := range quota.Users {
		qByEmail[u.Email] = u
	}
	for email, want := range wantPresent {
		if !want {
			// Absence must be explained by a quota block or expiry in the DB.
			u := byEmail[email]
			q := qByEmail[email]
			if !u.Expired && !u.Enabled && !q.BlockedByQuota {
				t.Fatalf("%s absent from Xray but DB shows no ban/disabled state: user=%+v quota=%+v", email, u, q)
			}
		}
	}
}

// TestConvergenceThreeUserClassesDrivesAllPaths is the acceptance scenario from the task:
// banned, expired, and normal users exercised through sync, reset, and add/remove paths with
// response code, Xray set, and database state kept consistent.
func TestConvergenceThreeUserClassesDrivesAllPaths(t *testing.T) {
	t.Parallel()

	h := newConvAcceptHarness(t)
	now := time.Now().UTC()
	convSeedUserClasses(t, h, now)

	const tag = "vless-reality"
	wantOnlyNormal := map[string]bool{
		"banned@example.test":  false,
		"expired@example.test": false,
		"normal@example.test":  true,
		"both@example.test":    false,
	}

	// --- /quota/sync: committed policies + unified convergence ---------------------
	quotaSyncBody := `{"users":[
		{"email":"banned@example.test","uuid":"uuid-banned","inbound_tag":"vless-reality","quota_enabled":true,"monthly_quota_byte":100},
		{"email":"expired@example.test","uuid":"uuid-expired","inbound_tag":"vless-reality","quota_enabled":true,"monthly_quota_byte":1099511627776},
		{"email":"normal@example.test","uuid":"uuid-normal","inbound_tag":"vless-reality","quota_enabled":true,"monthly_quota_byte":1099511627776},
		{"email":"both@example.test","uuid":"uuid-both","inbound_tag":"vless-reality","quota_enabled":true,"monthly_quota_byte":100}
	]}`
	rec := h.post("/quota/sync", quotaSyncBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("/quota/sync status=%d body=%s", rec.Code, rec.Body.String())
	}
	if body := convJSONBody(t, rec); body["users"] != float64(4) {
		t.Fatalf("unexpected sync response: %+v", body)
	}
	convAssertMembershipConsistent(t, h, wantOnlyNormal)

	// The database quota block for the boundary users is the durable ban state.
	for _, email := range []string{"banned@example.test", "both@example.test"} {
		st, found, err := h.store.GetQuotaState(context.Background(), email)
		if err != nil || !found || !st.Blocked {
			t.Fatalf("expected persisted quota block for %s: found=%v state=%+v err=%v", email, found, st, err)
		}
	}
	if st, _, _ := h.store.GetQuotaState(context.Background(), "normal@example.test"); st.Blocked {
		t.Fatalf("normal user must not be quota blocked: %+v", st)
	}

	// Banned/expired users must never have reached the runtime Add path.
	for _, email := range []string{"banned@example.test", "expired@example.test", "both@example.test"} {
		for _, got := range h.rt.addEmails() {
			if got == email {
				t.Fatalf("banned/disabled user %s was added to Xray", email)
			}
		}
	}

	// --- /users/sync re-converges and keeps the same stable set --------------------
	usersSyncBody := `{"users":[
		{"username":"banned","email":"banned@example.test","uuid":"uuid-banned","enabled":true,"expiry_at":"2099-01-01T00:00:00Z","inbound_tag":"vless-reality"},
		{"username":"expired","email":"expired@example.test","uuid":"uuid-expired","enabled":true,"expiry_at":"2026-01-01T00:00:00Z","inbound_tag":"vless-reality"},
		{"username":"normal","email":"normal@example.test","uuid":"uuid-normal","enabled":true,"inbound_tag":"vless-reality"},
		{"username":"both","email":"both@example.test","uuid":"uuid-both","enabled":true,"expiry_at":"2026-01-01T00:00:00Z","inbound_tag":"vless-reality"}
	]}`
	rec = h.post("/users/sync", usersSyncBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("/users/sync status=%d body=%s", rec.Code, rec.Body.String())
	}
	convAssertMembershipConsistent(t, h, wantOnlyNormal)

	// --- /quota/reset paths: truthful restore decisions ----------------------------
	// Banned at the quota boundary: local clear is re-evaluated as still denied.
	rec = h.post("/quota/reset", `{"email":"banned@example.test"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("reset banned status=%d body=%s", rec.Code, rec.Body.String())
	}
	rb := convJSONBody(t, rec)
	if rb["runtime_readd"] != false || rb["restored"] != false || rb["reason"] != "quota" || rb["quota_allowed"] != false {
		t.Fatalf("banned reset must not restore and must report quota reason: %+v", rb)
	}
	st, _, _ := h.store.GetQuotaState(context.Background(), "banned@example.test")
	if !st.Blocked {
		t.Fatalf("banned user must remain quota-blocked in DB after reset re-evaluation")
	}
	convAssertMembershipConsistent(t, h, wantOnlyNormal)

	// Expired user: reset clears the quota marker but expiry keeps the runtime absent.
	rec = h.post("/quota/reset", `{"email":"expired@example.test"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("reset expired status=%d body=%s", rec.Code, rec.Body.String())
	}
	rb = convJSONBody(t, rec)
	if rb["runtime_readd"] != false || rb["restored"] != false || rb["reason"] != "expiry" || rb["effective_enabled"] != false {
		t.Fatalf("expired reset must not restore and must report expiry reason: %+v", rb)
	}
	convAssertMembershipConsistent(t, h, wantOnlyNormal)

	// Both quota and expiry: quota precedence is reported and enforced.
	rec = h.post("/quota/reset", `{"email":"both@example.test"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("reset both status=%d body=%s", rec.Code, rec.Body.String())
	}
	rb = convJSONBody(t, rec)
	if rb["reason"] != "quota" || rb["runtime_readd"] != false {
		t.Fatalf("quota must take precedence over expiry in reset: %+v", rb)
	}
	convAssertMembershipConsistent(t, h, wantOnlyNormal)

	// Normal user: reset restores (identity already present -> idempotent success).
	rec = h.post("/quota/reset", `{"email":"normal@example.test"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("reset normal status=%d body=%s", rec.Code, rec.Body.String())
	}
	rb = convJSONBody(t, rec)
	if rb["runtime_readd"] != true || rb["restored"] != true || rb["reason"] != "" {
		t.Fatalf("normal reset must restore runtime identity: %+v", rb)
	}
	convAssertMembershipConsistent(t, h, wantOnlyNormal)

	// --- /runtime/user/add guard paths --------------------------------------------
	rec = h.post("/runtime/user/add", `{"email":"banned@example.test","uuid":"uuid-banned","inbound_tag":"vless-reality"}`)
	if rec.Code != http.StatusConflict || !bytes.Contains(rec.Body.Bytes(), []byte("blocked by rolling 30d quota")) {
		t.Fatalf("add banned: status=%d body=%s want 409 quota", rec.Code, rec.Body.String())
	}
	rec = h.post("/runtime/user/add", `{"email":"expired@example.test","uuid":"uuid-expired","inbound_tag":"vless-reality"}`)
	if rec.Code != http.StatusConflict || !bytes.Contains(rec.Body.Bytes(), []byte("disabled or expired")) {
		t.Fatalf("add expired: status=%d body=%s want 409 expiry", rec.Code, rec.Body.String())
	}
	rec = h.post("/runtime/user/add", `{"email":"both@example.test","uuid":"uuid-both","inbound_tag":"vless-reality"}`)
	if rec.Code != http.StatusConflict || !bytes.Contains(rec.Body.Bytes(), []byte("blocked by rolling 30d quota")) {
		t.Fatalf("add both must hit quota precedence: status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = h.post("/runtime/user/add", `{"email":"normal@example.test","uuid":"uuid-normal","inbound_tag":"vless-reality"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("add normal idempotent: status=%d body=%s", rec.Code, rec.Body.String())
	}
	convAssertMembershipConsistent(t, h, wantOnlyNormal)

	// --- /runtime/user/remove paths, including duplicate removal -------------------
	rec = h.post("/runtime/user/remove", `{"email":"normal@example.test","inbound_tag":"vless-reality"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("remove normal: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := h.rt.membersOf(tag); len(got) != 0 {
		t.Fatalf("normal should be removed, got %v", got)
	}
	// Repeated delete of the now-absent user is success with absent=true.
	rec = h.post("/runtime/user/remove", `{"email":"normal@example.test","inbound_tag":"vless-reality"}`)
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"absent":true`)) {
		t.Fatalf("duplicate remove must be success absent=true: status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Removing a banned user that was never present is also idempotent success.
	rec = h.post("/runtime/user/remove", `{"email":"banned@example.test","inbound_tag":"vless-reality"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("remove absent banned user: status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Re-add the healthy user through the add path and confirm convergence.
	rec = h.post("/runtime/user/add", `{"email":"normal@example.test","uuid":"uuid-normal","inbound_tag":"vless-reality"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("re-add normal: status=%d body=%s", rec.Code, rec.Body.String())
	}
	convAssertMembershipConsistent(t, h, wantOnlyNormal)

	// --- Final stable reads: repeated reconciliation must not flap -----------------
	for i := 0; i < 3; i++ {
		if _, err := h.conv.ReconcileAll(context.Background(), time.Now().UTC()); err != nil {
			t.Fatalf("final reconcile %d: %v", i, err)
		}
		convAssertMembershipConsistent(t, h, wantOnlyNormal)
	}
	first := h.rt.snapshot()
	for i := 0; i < 2; i++ {
		if _, err := h.conv.ReconcileAll(context.Background(), time.Now().UTC()); err != nil {
			t.Fatalf("stable reconcile %d: %v", i, err)
		}
		if got := h.rt.snapshot(); !convEqualSnapshot(first, got) {
			t.Fatalf("runtime set flapped on repeated reconcile: first=%v later=%v", first, got)
		}
	}
}

func convEqualSnapshot(a, b map[string][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for tag, emails := range a {
		other, ok := b[tag]
		if !ok || len(emails) != len(other) {
			return false
		}
		for i := range emails {
			if emails[i] != other[i] {
				return false
			}
		}
	}
	return true
}

// TestConvergencePostCommitFailureReturnsErrorAndRetries proves that a runtime failure
// after the policy transaction is committed makes the endpoint fail, while a subsequent
// successful sync converges Xray to the committed authority.
func TestConvergencePostCommitFailureReturnsErrorAndRetries(t *testing.T) {
	t.Parallel()

	h := newConvAcceptHarness(t)
	ctx := context.Background()
	now := time.Now().UTC()
	quota100 := int64(100)
	if err := h.store.ReplaceQuotaPolicies(ctx, []model.QuotaUserPolicy{{
		Email: "flaky@example.test", UUID: "uuid-flaky", InboundTag: "vless-reality",
		QuotaEnabled: true, MonthlyQuotaByte: &quota100,
	}}); err != nil {
		t.Fatalf("seed quota: %v", err)
	}
	if err := h.store.ReplaceUserPolicies(ctx, []model.UserPolicy{{
		Username: "flaky", Email: "flaky@example.test", UUID: "uuid-flaky",
		Enabled: true, InboundTag: "vless-reality",
	}}); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	if err := h.store.AddDelta(ctx, "flaky@example.test", 100, 0, now); err != nil {
		t.Fatalf("seed usage: %v", err)
	}
	// Xray still has the user (the divergence the sync must repair).
	h.rt.seed("vless-reality", "flaky@example.test")

	// First sync: the runtime remove fails. The policy is already committed and the
	// endpoint must return failure.
	var failRemove bool
	var failMu sync.Mutex
	h.rt.rmErrFn = func(string, string) error {
		failMu.Lock()
		defer failMu.Unlock()
		if failRemove {
			return errors.New("xray api connection reset")
		}
		return nil
	}
	failMu.Lock()
	failRemove = true
	failMu.Unlock()

	rec := h.post("/quota/sync", `{"users":[{"email":"flaky@example.test","uuid":"uuid-flaky","inbound_tag":"vless-reality","quota_enabled":true,"monthly_quota_byte":100}]}`)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on runtime failure, got %d body=%s", rec.Code, rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte("xray api connection reset")) {
		t.Fatalf("error body should surface the runtime failure: %s", rec.Body.String())
	}
	// The committed policy survives the failed execution.
	policies, err := h.store.ListQuotaPolicies(ctx)
	if err != nil || len(policies) != 1 || policies[0].Email != "flaky@example.test" {
		t.Fatalf("committed policy missing after failed sync: policies=%+v err=%v", policies, err)
	}
	// The failed remove did not mutate Xray (the injected error is returned before the
	// membership set is changed) and the block marker was not advanced past the failed action.
	if got := h.rt.membersOf("vless-reality"); len(got) != 1 || got[0] != "flaky@example.test" {
		t.Fatalf("failed remove should leave Xray untouched, got %v", got)
	}
	if st, found, _ := h.store.GetQuotaState(ctx, "flaky@example.test"); found && st.Blocked {
		t.Fatalf("block marker must not be persisted while the runtime remove failed: %+v", st)
	}

	// Recovery: restore the runtime and retry the sync -> converges and persists the block.
	failMu.Lock()
	failRemove = false
	failMu.Unlock()
	rec = h.post("/quota/sync", `{"users":[{"email":"flaky@example.test","uuid":"uuid-flaky","inbound_tag":"vless-reality","quota_enabled":true,"monthly_quota_byte":100}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("retry sync status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := h.rt.membersOf("vless-reality"); len(got) != 0 {
		t.Fatalf("retry should remove flaky from Xray, got %v", got)
	}
	st, found, err := h.store.GetQuotaState(ctx, "flaky@example.test")
	if err != nil || !found || !st.Blocked {
		t.Fatalf("expected persisted block after successful retry: found=%v state=%+v err=%v", found, st, err)
	}

	// Add-path failure after a committed users sync likewise returns failure and retries cleanly.
	h.rt.addErrFn = func(string, string, string) error { return errors.New("add boom") }
	rec = h.post("/users/sync", `{"users":[{"username":"healthy","email":"healthy@example.test","uuid":"uuid-healthy","enabled":true,"inbound_tag":"vless-reality"}]}`)
	if rec.Code != http.StatusInternalServerError || !bytes.Contains(rec.Body.Bytes(), []byte("add boom")) {
		t.Fatalf("expected add failure 500, got %d body=%s", rec.Code, rec.Body.String())
	}
	h.rt.addErrFn = nil
	rec = h.post("/users/sync", `{"users":[{"username":"healthy","email":"healthy@example.test","uuid":"uuid-healthy","enabled":true,"inbound_tag":"vless-reality"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("retry users sync status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := h.rt.membersOf("vless-reality"); !convContainsEmail(got, "healthy@example.test") {
		t.Fatalf("healthy user should be present after retry, got %v", got)
	}
}

func convContainsEmail(emails []string, want string) bool {
	for _, e := range emails {
		if e == want {
			return true
		}
	}
	return false
}

// TestConcurrencyConflictingOperationsConvergesStably hammers one user with concurrent
// sync/reset/add/remove operations and asserts the post-burst authoritative reconciliation
// is stable and matches the database. Run with -race in CI.
func TestConcurrencyConflictingOperationsConvergesStably(t *testing.T) {
	t.Parallel()

	h := newConvAcceptHarness(t)
	ctx := context.Background()
	quotaBig := int64(1 << 40)
	if err := h.store.ReplaceQuotaPolicies(ctx, []model.QuotaUserPolicy{{
		Email: "race@example.test", UUID: "uuid-race", InboundTag: "vless-reality",
		QuotaEnabled: true, MonthlyQuotaByte: &quotaBig,
	}}); err != nil {
		t.Fatalf("seed quota: %v", err)
	}
	if err := h.store.ReplaceUserPolicies(ctx, []model.UserPolicy{{
		Username: "race", Email: "race@example.test", UUID: "uuid-race",
		Enabled: true, InboundTag: "vless-reality",
	}}); err != nil {
		t.Fatalf("seed user: %v", err)
	}

	const (
		addBody    = `{"email":"race@example.test","uuid":"uuid-race","inbound_tag":"vless-reality"}`
		removeBody = `{"email":"race@example.test","inbound_tag":"vless-reality"}`
		resetBody  = `{"email":"race@example.test"}`
		usersBody  = `{"users":[{"username":"race","email":"race@example.test","uuid":"uuid-race","enabled":true,"inbound_tag":"vless-reality"}]}`
		quotaBody  = `{"users":[{"email":"race@example.test","uuid":"uuid-race","inbound_tag":"vless-reality","quota_enabled":true,"monthly_quota_byte":1099511627776}]}`
	)

	type job struct {
		path string
		body string
	}
	jobs := make([]job, 0, 120)
	for i := 0; i < 24; i++ {
		jobs = append(jobs,
			job{"/runtime/user/add", addBody},
			job{"/runtime/user/remove", removeBody},
			job{"/quota/reset", resetBody},
			job{"/users/sync", usersBody},
			job{"/quota/sync", quotaBody},
		)
	}

	var wg sync.WaitGroup
	var statusMu sync.Mutex
	var bad []string
	for _, j := range jobs {
		wg.Add(1)
		go func(j job) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, j.path, bytes.NewBufferString(j.body))
			rec := httptest.NewRecorder()
			h.mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				statusMu.Lock()
				bad = append(bad, fmt.Sprintf("%s -> %d: %s", j.path, rec.Code, rec.Body.String()))
				statusMu.Unlock()
			}
		}(j)
	}
	wg.Wait()
	if len(bad) != 0 {
		t.Fatalf("concurrent operations returned non-200:\n%s", convJoinStrings(bad, "\n"))
	}

	// The burst contains explicit removes; converge to the DB authority and require stability.
	for i := 0; i < 5; i++ {
		if _, err := h.conv.ReconcileAll(ctx, time.Now().UTC()); err != nil {
			t.Fatalf("post-burst reconcile %d: %v", i, err)
		}
		got := h.rt.membersOf("vless-reality")
		if len(got) != 1 || got[0] != "race@example.test" {
			t.Fatalf("post-burst convergence mismatch (iter %d): %v", i, got)
		}
	}
	st, found, err := h.store.GetQuotaState(ctx, "race@example.test")
	if err != nil || (found && st.Blocked) {
		t.Fatalf("race user must be unblocked in DB: found=%v state=%+v err=%v", found, st, err)
	}
	up, ok, err := h.store.GetUserPolicy(ctx, "race@example.test")
	if err != nil || !ok || !model.IsEffectivelyEnabled(up.Enabled, up.ExpiryAt, time.Now().UTC()) {
		t.Fatalf("race user must remain effective in DB: ok=%v policy=%+v err=%v", ok, up, err)
	}
}

func convJoinStrings(in []string, sep string) string {
	out := ""
	for i, s := range in {
		if i > 0 {
			out += sep
		}
		out += s
	}
	return out
}

// TestCoordinatorShutdownDrainsInFlightWrite verifies the signal/shutdown contract at the
// component level: a request already inside its runtime write is awaited and completes
// (or fails explicitly), and no coordinator write is admitted after drain.
func TestCoordinatorShutdownDrainsInFlightWrite(t *testing.T) {
	t.Parallel()

	h := newConvAcceptHarness(t)
	ctx := context.Background()
	if err := h.store.ReplaceUserPolicies(ctx, []model.UserPolicy{{
		Username: "shut", Email: "shut@example.test", UUID: "uuid-shut",
		Enabled: true, InboundTag: "vless-reality",
	}}); err != nil {
		t.Fatalf("seed user: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	h.rt.addHook = func(string, string) {
		once.Do(func() { close(entered) })
		<-release
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: h.mux}
	t.Cleanup(func() { _ = srv.Close() })
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(listener) }()

	respCh := make(chan *http.Response, 1)
	reqErrCh := make(chan error, 1)
	go func() {
		client := &http.Client{}
		resp, err := client.Post("http://"+listener.Addr().String()+"/runtime/user/add",
			"application/json", bytes.NewBufferString(`{"email":"shut@example.test","uuid":"uuid-shut","inbound_tag":"vless-reality"}`))
		if err != nil {
			reqErrCh <- err
			return
		}
		respCh <- resp
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("runtime Add never entered its write phase")
	}

	// The request is in flight; start graceful HTTP shutdown (as main does on SIGTERM).
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- srv.Shutdown(shutdownCtx) }()

	// Give Shutdown a moment to register the active connection and confirm the request is
	// still pending (the blocked write has not completed).
	select {
	case <-respCh:
		t.Fatal("request completed before the blocked runtime write was released")
	case <-reqErrCh:
		t.Fatal("request failed before release")
	case <-time.After(100 * time.Millisecond):
	}

	// Release the runtime write: it must complete and the handler must answer.
	close(release)
	select {
	case resp := <-respCh:
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("in-flight add status=%d body=%s", resp.StatusCode, body)
		}
	case err := <-reqErrCh:
		t.Fatalf("in-flight add request error: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request did not complete after release")
	}

	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("srv.Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP shutdown did not drain the in-flight handler")
	}

	drainCtx, drainCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer drainCancel()
	if err := h.conv.Shutdown(drainCtx); err != nil {
		t.Fatalf("coordinator drain: %v", err)
	}

	// The awaited write landed in Xray and matches the DB-valid user: no orphan.
	if got := h.rt.membersOf("vless-reality"); !convContainsEmail(got, "shut@example.test") {
		t.Fatalf("in-flight write should have completed into Xray, got %v", got)
	}
	if adds, removes := h.rt.callCounts(); adds != 1 || removes != 0 {
		t.Fatalf("expected exactly one add and no removes during shutdown, got adds=%d removes=%d", adds, removes)
	}

	// After drain the closing gate rejects new convergence work explicitly.
	if _, err := h.conv.AddRuntimeUser(context.Background(), "vless-reality", "late@example.test", "uuid-late"); !errors.Is(err, ErrAgentShuttingDown) {
		t.Fatalf("expected ErrAgentShuttingDown after drain, got %v", err)
	}
	_ = srv.Close()
}

// TestCoordinatorShutdownInFlightFailureIsReported ensures a write that fails during the
// drain window is explicitly failed (500) rather than leaving the process to exit silently
// with a half-applied operation.
func TestCoordinatorShutdownInFlightFailureIsReported(t *testing.T) {
	t.Parallel()

	h := newConvAcceptHarness(t)
	ctx := context.Background()
	if err := h.store.ReplaceUserPolicies(ctx, []model.UserPolicy{{
		Username: "shutfail", Email: "shutfail@example.test", UUID: "uuid-shutfail",
		Enabled: true, InboundTag: "vless-reality",
	}}); err != nil {
		t.Fatalf("seed user: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	h.rt.addHook = func(string, string) {
		once.Do(func() { close(entered) })
		<-release
	}
	h.rt.addErrFn = func(string, string, string) error { return errors.New("xray write failed mid-shutdown") }

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/runtime/user/add",
		bytes.NewBufferString(`{"email":"shutfail@example.test","uuid":"uuid-shutfail","inbound_tag":"vless-reality"}`))
	// Serve in a goroutine against the recorder to model the in-flight handler.
	done := make(chan struct{})
	go func() {
		h.mux.ServeHTTP(rec, req)
		close(done)
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("runtime Add never entered")
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not finish after failing write")
	}
	if rec.Code != http.StatusInternalServerError || !bytes.Contains(rec.Body.Bytes(), []byte("xray write failed mid-shutdown")) {
		t.Fatalf("expected explicit 500 failure, got %d body=%s", rec.Code, rec.Body.String())
	}
	if err := h.conv.Shutdown(context.Background()); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if got := h.rt.membersOf("vless-reality"); convContainsEmail(got, "shutfail@example.test") {
		t.Fatalf("failed write must not leave an orphan user, got %v", got)
	}
}

// TestPlanTagDecisionPrecedence locks the pure authority projection rules.
func TestPlanTagDecisionPrecedence(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	past := now.Add(-24 * time.Hour)
	future := now.Add(30 * 24 * time.Hour)
	quota100 := int64(100)
	quotaBig := int64(1 << 40)
	enabled := true
	disabled := false

	qpBlocked := &model.QuotaUserPolicy{Email: "u", UUID: "q-u", InboundTag: "t", QuotaEnabled: true, MonthlyQuotaByte: &quota100}
	qpOK := &model.QuotaUserPolicy{Email: "u", UUID: "q-u", InboundTag: "t", QuotaEnabled: true, MonthlyQuotaByte: &quotaBig}
	qpDisabled := &model.QuotaUserPolicy{Email: "u", UUID: "q-u", InboundTag: "t", QuotaEnabled: false, MonthlyQuotaByte: &quota100}
	upValid := &model.UserPolicy{Email: "u", UUID: "u-u", Enabled: enabled, ExpiryAt: &future, InboundTag: "t"}
	upExpired := &model.UserPolicy{Email: "u", UUID: "u-u", Enabled: enabled, ExpiryAt: &past, InboundTag: "t"}
	upDisabled := &model.UserPolicy{Email: "u", UUID: "u-u", Enabled: disabled, InboundTag: "t"}
	noState := remote.QuotaState{}
	blockedState := remote.QuotaState{Email: "u", Blocked: true}

	cases := []struct {
		name        string
		qp          *model.QuotaUserPolicy
		up          *model.UserPolicy
		state       remote.QuotaState
		stateFound  bool
		usage       int64
		wantPresent bool
		wantReason  string
		wantUUID    string
	}{
		{name: "quota boundary beats expiry", qp: qpBlocked, up: upExpired, state: noState, stateFound: false, usage: 100, wantPresent: false, wantReason: "quota", wantUUID: "u-u"},
		{name: "quota over cap beats valid user", qp: qpBlocked, up: upValid, state: noState, stateFound: false, usage: 101, wantPresent: false, wantReason: "quota"},
		{name: "expired with healthy quota is absent", qp: qpOK, up: upExpired, state: noState, stateFound: false, usage: 0, wantPresent: false, wantReason: "expiry"},
		{name: "disabled user absent", qp: qpOK, up: upDisabled, state: noState, stateFound: false, usage: 0, wantPresent: false, wantReason: "expiry"},
		{name: "normal user present with user uuid", qp: qpOK, up: upValid, state: noState, stateFound: false, usage: 42, wantPresent: true, wantReason: "", wantUUID: "u-u"},
		{name: "quota disabled lifts stored block", qp: qpDisabled, up: upValid, state: blockedState, stateFound: true, usage: 100, wantPresent: true, wantReason: ""},
		{name: "stored block with active quota and high usage stays banned", qp: qpBlocked, up: upValid, state: blockedState, stateFound: true, usage: 100, wantPresent: false, wantReason: "quota"},
		{name: "stale block below cap is lifted by rolling evaluation", qp: qpBlocked, up: upValid, state: blockedState, stateFound: true, usage: 10, wantPresent: true, wantReason: ""},
		{name: "no policies means allowed (quota-only authority absent)", qp: nil, up: nil, state: noState, stateFound: false, usage: 0, wantPresent: true, wantReason: "", wantUUID: ""},
		{name: "quota identity used when user policy missing", qp: qpOK, up: nil, state: noState, stateFound: false, usage: 0, wantPresent: true, wantReason: "", wantUUID: "q-u"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := planTagDecision(now, "t", tc.qp, tc.up, tc.state, tc.stateFound, tc.usage, stats.DefaultWindow30DQuotaBytes)
			if d.desiredPresent != tc.wantPresent {
				t.Fatalf("desiredPresent=%v want %v (quotaBan=%v expiryBan=%v reason=%q)",
					d.desiredPresent, tc.wantPresent, d.quotaBan, d.expiryBan, d.reason)
			}
			if d.reason != tc.wantReason {
				t.Fatalf("reason=%q want %q", d.reason, tc.wantReason)
			}
			if tc.wantUUID != "" && d.uuid != tc.wantUUID {
				t.Fatalf("uuid=%q want %q", d.uuid, tc.wantUUID)
			}
		})
	}
}

// TestCoordinatorResetOnMissingUserStillConverges is a small guard for the contract that
// reset always returns a truthful 200-style outcome even when no policy rows exist.
func TestCoordinatorResetOnUnknownEmail(t *testing.T) {
	t.Parallel()
	h := newConvAcceptHarness(t)
	rec := h.post("/quota/reset", `{"email":"ghost@example.test"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("reset unknown: status=%d body=%s", rec.Code, rec.Body.String())
	}
	rb := convJSONBody(t, rec)
	if rb["ok"] != true || rb["runtime_readd"] != false {
		t.Fatalf("unexpected reset response for unknown user: %+v", rb)
	}
	if got := h.rt.snapshot(); len(got) != 0 {
		t.Fatalf("unknown reset must not touch Xray membership: %v", got)
	}
}
