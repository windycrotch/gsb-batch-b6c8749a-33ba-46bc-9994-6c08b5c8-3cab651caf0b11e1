package handlers

// Reproducible local sample + acceptance tests for the refresh-rotation
// hardening. Everything is in-process — a fake IdP token endpoint and, for
// the Redis variants, an in-process miniredis — so `go test` is the whole
// reproduction (no Docker, no network):
//
//	go test ./handlers -run 'TestAcceptance_' -v
//
// The tests are grouped by the acceptance goals:
//   - Goal 1 (race vs replay): TestAcceptance_RaceGrace_* and
//     TestSample_ThreeRiskCombo.
//   - Goal 2 (transient-release): TestAcceptance_TransientIdPRelease_* and
//     TestAcceptance_ReleaseFailure_NotRetryable_*.
//   - Goal 3 (marker TTL): TestAcceptance_FamilyMarkerTTL_*.
//
// Every Goal-1/Goal-2 test runs over BOTH replay backends (memory, Redis)
// via forEachReplayStore; Goal 3 asserts the persisted Redis TTL directly and
// the memory store's passed TTL via a recording decorator.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/babs/mcp-auth-proxy/config"
	"github.com/babs/mcp-auth-proxy/replay"
	"github.com/babs/mcp-auth-proxy/token"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
)

// newRedisReplayStore spins up an in-process Redis (miniredis) and wires a
// real RedisStore against it, so handler-level acceptance tests exercise the
// exact Lua EVAL the production path uses, not the memory store.
func newRedisReplayStore(t *testing.T) (*replay.RedisStore, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run: %v", err)
	}
	t.Cleanup(mr.Close)
	s, err := replay.NewRedisStore("redis://"+mr.Addr(), "")
	if err != nil {
		t.Fatalf("NewRedisStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, mr
}

// forEachReplayStore runs fn against both replay backends the acceptance
// criterion names, each in its own subtest with a fresh store.
func forEachReplayStore(t *testing.T, fn func(t *testing.T, store replay.Store)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		s := replay.NewMemoryStore()
		t.Cleanup(func() { _ = s.Close() })
		fn(t, s)
	})
	t.Run("redis", func(t *testing.T) {
		s, _ := newRedisReplayStore(t)
		fn(t, s)
	})
}

// sealRaceRefresh mints a refresh token for a chosen family/token id so a
// test can submit and rotate siblings of one lineage.
func sealRaceRefresh(t *testing.T, tm *token.Manager, clientID, familyID string, ttl time.Duration) (string, sealedRefresh) {
	t.Helper()
	return sealRaceRefreshWith(t, tm, clientID, familyID, "", ttl)
}

func sealRaceRefreshWith(t *testing.T, tm *token.Manager, clientID, familyID, idpRT string, ttl time.Duration) (string, sealedRefresh) {
	t.Helper()
	now := time.Now()
	sr := sealedRefresh{
		TokenID:         uuid.New().String(),
		FamilyID:        familyID,
		Subject:         "user-sub",
		Email:           "user@example.com",
		ClientID:        clientID,
		Typ:             token.PurposeRefresh,
		Audience:        testBaseURL,
		IssuedAt:        now,
		FamilyIssuedAt:  now,
		ExpiresAt:       now.Add(ttl),
		IdPRefreshToken: idpRT,
	}
	str, err := tm.SealJSON(sr, token.PurposeRefresh)
	if err != nil {
		t.Fatalf("SealJSON refresh: %v", err)
	}
	return str, sr
}

func postRefreshToken(t *testing.T, h http.HandlerFunc, encClientID, refreshToken string) *httptest.ResponseRecorder {
	t.Helper()
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refreshToken},
		"client_id":     {encClientID},
	}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/token", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	h(rr, req)
	return rr
}

// Goal 1 (benign half): a second submission of the SAME refresh token inside
// the grace window is a 429 + Retry-After, does NOT revoke the family, and the
// rotation that won stays usable.
func TestAcceptance_RaceGrace_RacingIsBenign_BothStores(t *testing.T) {
	forEachReplayStore(t, func(t *testing.T, store replay.Store) {
		tm := newTestTokenManager(t)
		encClientID, clientID := registerClient(t, tm, []string{fwdRedirectURI})
		fam := uuid.New().String()
		rt, _ := sealRaceRefresh(t, tm, clientID, fam, 7*24*time.Hour)
		h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{RefreshRaceGrace: 5 * time.Second})

		first := postRefreshToken(t, h, encClientID, rt)
		if first.Code != http.StatusOK {
			t.Fatalf("first rotation: %d %s", first.Code, first.Body.String())
		}
		_, rotated, _ := decodeTokenResponse(t, first)

		second := postRefreshToken(t, h, encClientID, rt)
		if second.Code != http.StatusTooManyRequests {
			t.Fatalf("racing submit: want 429, got %d: %s", second.Code, second.Body.String())
		}
		if second.Header().Get("Retry-After") == "" {
			t.Error("racing submit: missing Retry-After")
		}
		if body := oauthErrorOf(t, second); body.ErrorCode != codeRefreshConcurrent || body.Error != "invalid_grant" {
			t.Errorf("racing submit: got %+v, want invalid_grant/%s", body, codeRefreshConcurrent)
		}

		if ok, _ := store.Exists(context.Background(), replay.NamespacedKey("refresh_family_revoked", fam)); ok {
			t.Error("benign race revoked the family")
		}
		if again := postRefreshToken(t, h, encClientID, rotated); again.Code != http.StatusOK {
			t.Errorf("winner's rotated token: want 200, got %d: %s", again.Code, again.Body.String())
		}
	})
}

// Goal 1 (benign half) under true concurrency: N simultaneous submissions of
// one token — exactly one winner, the rest 429 with Retry-After, family alive.
func TestAcceptance_RaceGrace_ConcurrentSubmits_BothStores(t *testing.T) {
	forEachReplayStore(t, func(t *testing.T, store replay.Store) {
		tm := newTestTokenManager(t)
		encClientID, clientID := registerClient(t, tm, []string{fwdRedirectURI})
		fam := uuid.New().String()
		rt, _ := sealRaceRefresh(t, tm, clientID, fam, 7*24*time.Hour)
		h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{RefreshRaceGrace: 5 * time.Second})

		const n = 8
		start := make(chan struct{})
		var wg sync.WaitGroup
		recorders := make([]*httptest.ResponseRecorder, n)
		for i := range n {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				recorders[i] = postRefreshToken(t, h, encClientID, rt)
			}(i)
		}
		close(start)
		wg.Wait()

		wins, racing := 0, 0
		var winnerRefresh string
		for i, rr := range recorders {
			switch rr.Code {
			case http.StatusOK:
				wins++
				_, winnerRefresh, _ = decodeTokenResponse(t, rr)
				if rr.Header().Get("Retry-After") != "" {
					t.Error("winner must not carry Retry-After")
				}
			case http.StatusTooManyRequests:
				racing++
				if rr.Header().Get("Retry-After") == "" {
					t.Error("racing submit without Retry-After")
				}
				if body := oauthErrorOf(t, rr); body.ErrorCode != codeRefreshConcurrent {
					t.Errorf("racing submit error_code = %q, want %s", body.ErrorCode, codeRefreshConcurrent)
				}
			default:
				t.Errorf("submit %d: unexpected status %d: %s", i, rr.Code, rr.Body.String())
			}
		}
		if wins != 1 || racing != n-1 {
			t.Fatalf("winners=%d racing=%d, want 1 / %d", wins, racing, n-1)
		}
		if ok, _ := store.Exists(context.Background(), replay.NamespacedKey("refresh_family_revoked", fam)); ok {
			t.Error("concurrent benign race revoked the family")
		}
		if winnerRefresh == "" {
			t.Fatal("winner returned no refresh token")
		}
		if again := postRefreshToken(t, h, encClientID, winnerRefresh); again.Code != http.StatusOK {
			t.Errorf("winner's token must still rotate: got %d", again.Code)
		}
	})
}

// Goal 1 (strict half): a collision past the grace window is reuse —
// invalid_grant / refresh_reuse_detected — the family marker IS persisted, and
// every sibling is refused afterwards.
func TestAcceptance_RaceGrace_PastGrace_ReuseRevokesFamily_BothStores(t *testing.T) {
	forEachReplayStore(t, func(t *testing.T, store replay.Store) {
		tm := newTestTokenManager(t)
		encClientID, clientID := registerClient(t, tm, []string{fwdRedirectURI})
		fam := uuid.New().String()
		rt, sr := sealRaceRefresh(t, tm, clientID, fam, 7*24*time.Hour)
		h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{RefreshRaceGrace: 50 * time.Millisecond})

		if first := postRefreshToken(t, h, encClientID, rt); first.Code != http.StatusOK {
			t.Fatalf("first rotation: %d %s", first.Code, first.Body.String())
		}
		time.Sleep(120 * time.Millisecond) // past the 50ms grace window

		second := postRefreshToken(t, h, encClientID, rt)
		if second.Code != http.StatusBadRequest {
			t.Fatalf("stale reuse: want 400, got %d: %s", second.Code, second.Body.String())
		}
		if body := oauthErrorOf(t, second); body.ErrorCode != codeRefreshReuse || body.Error != "invalid_grant" {
			t.Errorf("stale reuse: got %+v, want invalid_grant/%s", body, codeRefreshReuse)
		}
		if second.Header().Get("Retry-After") != "" {
			t.Error("reuse answer must not invite a retry")
		}

		if ok, _ := store.Exists(context.Background(), replay.NamespacedKey("refresh_family_revoked", sr.FamilyID)); !ok {
			t.Fatal("alreadyClaimed must persist the family marker")
		}

		sibling, _ := sealRaceRefresh(t, tm, clientID, fam, 7*24*time.Hour)
		rr := postRefreshToken(t, h, encClientID, sibling)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("sibling after revocation: want 400, got %d: %s", rr.Code, rr.Body.String())
		}
		if body := oauthErrorOf(t, rr); body.ErrorCode != codeRefreshFamilyRevoked {
			t.Errorf("sibling: error_code = %q, want %s", body.ErrorCode, codeRefreshFamilyRevoked)
		}
	})
}

// Goal 3: the marker a revocation writes must live at least as long as the
// longest possible descendant token (config.MaxRefreshTokenTTL).
func TestAcceptance_FamilyMarkerTTL_CoversMaxDescendant_BothStores(t *testing.T) {
	t.Run("redis_marker_ttl", func(t *testing.T) {
		store, mr := newRedisReplayStore(t)
		tm := newTestTokenManager(t)
		encClientID, clientID := registerClient(t, tm, []string{fwdRedirectURI})
		fam := uuid.New().String()
		rt, _ := sealRaceRefresh(t, tm, clientID, fam, config.MaxRefreshTokenTTL)
		h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{RefreshRaceGrace: 50 * time.Millisecond})

		if postRefreshToken(t, h, encClientID, rt).Code != http.StatusOK {
			t.Fatal("first rotation failed")
		}
		time.Sleep(120 * time.Millisecond)
		if rr := postRefreshToken(t, h, encClientID, rt); rr.Code != http.StatusBadRequest {
			t.Fatalf("expected reuse rejection, got %d", rr.Code)
		}
		ttl := mr.TTL(replay.NamespacedKey("refresh_family_revoked", fam))
		if ttl < config.MaxRefreshTokenTTL {
			t.Errorf("family marker TTL = %s, want >= MaxRefreshTokenTTL (%s)", ttl, config.MaxRefreshTokenTTL)
		}
	})

	t.Run("memory_marker_ttl_recorded", func(t *testing.T) {
		// The memory store has no TTL introspection API, so capture the
		// familyTTL the handler passes to ClaimOrCheckFamily.
		rec := &familyTTLStore{MemoryStore: replay.NewMemoryStore()}
		t.Cleanup(func() { _ = rec.Close() })
		tm := newTestTokenManager(t)
		encClientID, clientID := registerClient(t, tm, []string{fwdRedirectURI})
		fam := uuid.New().String()
		rt, _ := sealRaceRefresh(t, tm, clientID, fam, config.MaxRefreshTokenTTL)
		h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, rec, TokenConfig{RefreshRaceGrace: 50 * time.Millisecond})

		if postRefreshToken(t, h, encClientID, rt).Code != http.StatusOK {
			t.Fatal("first rotation failed")
		}
		time.Sleep(120 * time.Millisecond)
		if rr := postRefreshToken(t, h, encClientID, rt); rr.Code != http.StatusBadRequest {
			t.Fatalf("expected reuse rejection, got %d", rr.Code)
		}
		if len(rec.familyTTLs) == 0 {
			t.Fatal("ClaimOrCheckFamily was never called")
		}
		for _, d := range rec.familyTTLs {
			if d < config.MaxRefreshTokenTTL {
				t.Errorf("family marker TTL = %s, want >= %s", d, config.MaxRefreshTokenTTL)
			}
		}
	})
}

// Goal 2 (first half): a transient IdP failure — 5xx, 429, timeout — and a
// local outbound throttle must each give the single-use claim back, so the
// SAME refresh token retries successfully rather than being read as a replay.
func TestAcceptance_TransientIdPRelease_BothStores(t *testing.T) {
	cases := []struct {
		name    string
		setup   func(t *testing.T, idp *fakeIdP)
		limiter func() *rate.Limiter
		code    string
	}{
		{name: "idp_5xx", setup: func(_ *testing.T, idp *fakeIdP) { idp.fail(http.StatusInternalServerError, "server_error") }, code: codeIdPRefreshUnavailable},
		{name: "idp_429", setup: func(_ *testing.T, idp *fakeIdP) { idp.fail(http.StatusTooManyRequests, "slow_down") }, code: codeIdPRefreshUnavailable},
		{name: "idp_timeout", setup: func(t *testing.T, idp *fakeIdP) {
			block := make(chan struct{})
			t.Cleanup(func() { close(block) })
			idp.respond.Store(func(http.ResponseWriter) { waitOrGiveUp(block) })
		}, code: codeIdPRefreshUnavailable},
		{name: "throttled", setup: func(*testing.T, *fakeIdP) {}, limiter: func() *rate.Limiter { return rate.NewLimiter(0, 0) }, code: codeIdPExchangeThrottled},
	}
	forEachReplayStore(t, func(t *testing.T, store replay.Store) {
		baseTM := newTestTokenManager(t)
		baseTM.SetMaxSealedLen(token.PurposeAccess, token.ForwardingMaxSealedLen)
		encClientID, clientID := registerClient(t, baseTM, []string{fwdRedirectURI})
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				tm := newTestTokenManager(t)
				tm.SetMaxSealedLen(token.PurposeAccess, token.ForwardingMaxSealedLen)
				idp := newFakeIdP(t)
				tc.setup(t, idp)
				cf := TokenConfig{ForwardIdPToken: true, IdPRefresher: idp.refresher(), VerifyIDToken: fakeVerifyIDToken}
				if tc.limiter != nil {
					cf.IdPExchangeLimiter = tc.limiter()
				}
				h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, cf)
				rt, _ := sealRaceRefreshWith(t, tm, clientID, uuid.New().String(), "rt-transient", 7*24*time.Hour)

				rr := postRefreshToken(t, h, encClientID, rt)
				if body := oauthErrorOf(t, rr); rr.Code != http.StatusServiceUnavailable || body.ErrorCode != tc.code {
					t.Fatalf("transient failure: got %d %+v, want 503 %s", rr.Code, body, tc.code)
				}
				if rr.Header().Get("Retry-After") == "" {
					t.Error("transient 503 without Retry-After")
				}

				// IdP recovers; the SAME refresh token must now succeed, proving
				// the claim was released rather than left spent or racing.
				idp.respond.Store(idpAnswer("at-2", "rt-3", "", 3600))
				retryH := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{
					ForwardIdPToken: true, IdPRefresher: idp.refresher(), VerifyIDToken: fakeVerifyIDToken,
				})
				if retry := postRefreshToken(t, retryH, encClientID, rt); retry.Code != http.StatusOK {
					t.Fatalf("retry with same refresh token: %d %s, want 200", retry.Code, retry.Body.String())
				}
			})
		}
	})
}

// Goal 2 (second half): when the claim cannot be given back, the client must
// NOT be told to retry — 400 invalid_grant and no Retry-After.
func TestAcceptance_ReleaseFailure_NotRetryable_BothStores(t *testing.T) {
	forEachReplayStore(t, func(t *testing.T, store replay.Store) {
		failing := releaseFailingStore{store}
		tm := newTestTokenManager(t)
		tm.SetMaxSealedLen(token.PurposeAccess, token.ForwardingMaxSealedLen)
		encClientID, clientID := registerClient(t, tm, []string{fwdRedirectURI})
		rt, _ := sealRaceRefreshWith(t, tm, clientID, uuid.New().String(), "rt-release-fail", 7*24*time.Hour)

		idp := newFakeIdP(t)
		idp.fail(http.StatusServiceUnavailable, "server_error")

		h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, failing, TokenConfig{
			ForwardIdPToken: true, IdPRefresher: idp.refresher(), VerifyIDToken: fakeVerifyIDToken,
		})
		rr := postRefreshToken(t, h, encClientID, rt)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("release failure: want 400, got %d: %s", rr.Code, rr.Body.String())
		}
		if body := oauthErrorOf(t, rr); body.Error != "invalid_grant" || body.ErrorCode != codeIdPRefreshUnavailable {
			t.Errorf("release failure: got %+v, want invalid_grant/%s", body, codeIdPRefreshUnavailable)
		}
		if got := rr.Header().Get("Retry-After"); got != "" {
			t.Errorf("release failure advertised Retry-After %q — client must not retry", got)
		}
	})
}

// TestSample_ThreeRiskCombo is the scenario the acceptance note calls out:
// two tabs refreshing the same token at once, an IdP that flaps (fails then
// recovers), and a stale replay — composed on one lineage and one store, over
// both backends. It asserts the three properties together:
//
//   - the concurrent pair is a benign race: one winner, the loser 429 +
//     Retry-After, family alive;
//   - a transient IdP failure releases the claim so the same token retries
//     successfully once the IdP recovers, instead of being read as a replay;
//   - a stale submit past the grace window is reuse: invalid_grant /
//     refresh_reuse_detected, and the family marker is persisted so a sibling
//     is refused.
func TestSample_ThreeRiskCombo(t *testing.T) {
	forEachReplayStore(t, func(t *testing.T, store replay.Store) {
		tm := newTestTokenManager(t)
		tm.SetMaxSealedLen(token.PurposeAccess, token.ForwardingMaxSealedLen)
		encClientID, clientID := registerClient(t, tm, []string{fwdRedirectURI})
		fam := uuid.New().String()
		idp := newSampleIdPFailThenRecover(t)

		// grace stays above the tiny retry latency (Goal 2's release→retry
		// path must not read as racing) but below the deliberate stale sleep.
		const grace = 400 * time.Millisecond
		h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{
			RefreshRaceGrace: grace,
			ForwardIdPToken:  true,
			IdPRefresher:     idp.refresher(),
			VerifyIDToken:    fakeVerifyIDToken,
		})

		// The current live token of the lineage.
		rt, _ := sealRaceRefreshWith(t, tm, clientID, fam, "rt-live", 7*24*time.Hour)

		// --- Phase A: two concurrent tabs, IdP down. -----------------------
		// Both submissions hit a transient failure and have their claim
		// released. Depending on interleaving one tab may instead observe the
		// other's still-held claim and be told it is a benign race (429) — a
		// released-then-retried claim is never mistaken for a replay. Either
		// way the family must survive.
		idp.fail(http.StatusInternalServerError, "server_error")
		const tabs = 2
		start := make(chan struct{})
		var wg sync.WaitGroup
		recorders := make([]*httptest.ResponseRecorder, tabs)
		for i := range tabs {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				recorders[i] = postRefreshToken(t, h, encClientID, rt)
			}(i)
		}
		close(start)
		wg.Wait()
		released, raced := 0, 0
		for i, rr := range recorders {
			body := oauthErrorOf(t, rr)
			switch {
			case rr.Code == http.StatusServiceUnavailable && body.ErrorCode == codeIdPRefreshUnavailable:
				released++
			case rr.Code == http.StatusTooManyRequests && body.ErrorCode == codeRefreshConcurrent:
				raced++
			default:
				t.Fatalf("phase A tab %d: got %d %+v, want 503 %s or 429 %s",
					i, rr.Code, body, codeIdPRefreshUnavailable, codeRefreshConcurrent)
			}
			if rr.Header().Get("Retry-After") == "" {
				t.Errorf("phase A tab %d: retryable answer without Retry-After", i)
			}
		}
		if released == 0 {
			t.Fatalf("phase A: expected at least one transient release, got released=%d raced=%d", released, raced)
		}
		if ok, _ := store.Exists(context.Background(), replay.NamespacedKey("refresh_family_revoked", fam)); ok {
			t.Fatal("phase A: transient IdP failure revoked the family")
		}

		// --- Phase B: IdP recovers; the tabs retry the SAME token at once. --
		// Exactly one wins; the other is a benign race (429), and the family
		// survives. Neither tab is mistaken for a replay.
		idp.respond.Store(idpAnswer("at-live", "rt-rotated", "", 3600))
		start2 := make(chan struct{})
		var wg2 sync.WaitGroup
		recorders2 := make([]*httptest.ResponseRecorder, tabs)
		for i := range tabs {
			wg2.Add(1)
			go func(i int) {
				defer wg2.Done()
				<-start2
				recorders2[i] = postRefreshToken(t, h, encClientID, rt)
			}(i)
		}
		close(start2)
		wg2.Wait()
		wins, races := 0, 0
		var rotated string
		for _, rr := range recorders2 {
			switch rr.Code {
			case http.StatusOK:
				wins++
				_, rotated, _ = decodeTokenResponse(t, rr)
			case http.StatusTooManyRequests:
				races++
				if rr.Header().Get("Retry-After") == "" {
					t.Error("phase B racing tab without Retry-After")
				}
			default:
				t.Fatalf("phase B tab: unexpected %d: %s", rr.Code, rr.Body.String())
			}
		}
		if wins != 1 || races != tabs-1 {
			t.Fatalf("phase B: winners=%d races=%d, want 1 / %d", wins, races, tabs-1)
		}
		if ok, _ := store.Exists(context.Background(), replay.NamespacedKey("refresh_family_revoked", fam)); ok {
			t.Fatal("phase B: benign race revoked the family")
		}
		if rotated == "" {
			t.Fatal("phase B winner returned no rotated refresh token")
		}

		// --- Phase C: stale replay of the ORIGINAL token past the grace. ---
		// Reuse is detected: invalid_grant, family marker persisted, and the
		// freshly-rotated sibling is refused afterwards.
		time.Sleep(grace + 200*time.Millisecond)
		stale := postRefreshToken(t, h, encClientID, rt)
		if body := oauthErrorOf(t, stale); stale.Code != http.StatusBadRequest || body.ErrorCode != codeRefreshReuse {
			t.Fatalf("phase C: stale replay got %d %+v, want 400 %s", stale.Code, body, codeRefreshReuse)
		}
		if ok, _ := store.Exists(context.Background(), replay.NamespacedKey("refresh_family_revoked", fam)); !ok {
			t.Fatal("phase C: reuse must persist the family marker")
		}
		sibling := postRefreshToken(t, h, encClientID, rotated)
		if body := oauthErrorOf(t, sibling); sibling.Code != http.StatusBadRequest || body.ErrorCode != codeRefreshFamilyRevoked {
			t.Fatalf("phase C: live sibling got %d %+v, want 400 %s", sibling.Code, body, codeRefreshFamilyRevoked)
		}
	})
}

// newSampleIdPFailThenRecover wraps newFakeIdP so the scenario reads as
// "flapping IdP"; the recover step is just idp.succeed.
func newSampleIdPFailThenRecover(t *testing.T) *fakeIdP { return newFakeIdP(t) }

// TestAcceptance_AuthCodeSingleUseAndPKCE_Unchanged_BothStores is the
// "nothing else regressed" guard the acceptance note asks for: the
// authorization_code grant keeps its single-use claim and PKCE check, over
// both replay backends, independent of the refresh-rotation changes.
func TestAcceptance_AuthCodeSingleUseAndPKCE_Unchanged_BothStores(t *testing.T) {
	const verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	redirectURI := fwdRedirectURI
	forEachReplayStore(t, func(t *testing.T, store replay.Store) {
		tm := newTestTokenManager(t)
		encClientID, clientID := registerClient(t, tm, []string{redirectURI})
		code := sealCode(t, tm, clientID, redirectURI, pkceChallenge(verifier), "user-sub", "user@example.com")
		h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{})

		post := func(verifierValue string) *httptest.ResponseRecorder {
			form := url.Values{
				"grant_type":    {"authorization_code"},
				"code":          {code},
				"redirect_uri":  {redirectURI},
				"client_id":     {encClientID},
				"code_verifier": {verifierValue},
			}
			req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/token", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rr := httptest.NewRecorder()
			h(rr, req)
			return rr
		}

		// Wrong verifier (correct 43+ char shape, wrong value): PKCE fails with
		// invalid_grant, and the wrong attempt does NOT burn the code (claim
		// happens after PKCE validation).
		const wrongVerifier = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
		if body := oauthErrorOf(t, post(wrongVerifier)); body.ErrorCode != "" || body.Error != "invalid_grant" {
			t.Errorf("wrong PKCE: got %+v, want invalid_grant", body)
		}
		// Correct verifier: succeeds once.
		if got := post(verifier).Code; got != http.StatusOK {
			t.Fatalf("correct PKCE: want 200, got %d", got)
		}
		// Replay of the same (now spent) code: still single-use.
		if body := oauthErrorOf(t, post(verifier)); body.ErrorCode != codeCodeReplay || body.Error != "invalid_grant" {
			t.Errorf("code replay: got %+v, want invalid_grant/%s", body, codeCodeReplay)
		}
	})
}

// TestAcceptance_RaceGrace_RetryAfterStaysInsideGrace_BothStores pins the
// fix for the "legit session killed" failure: a client that honours the
// Retry-After on the benign 429 (and still holds only the OLD token) must
// land back INSIDE the grace window, so its same-token retry is again benign
// rather than read as replay. Before the fix Retry-After was a fixed "2",
// which collided with the default 2s grace: the retry fell one instant past
// the window and revoked the family. Asserted on the smallest grace that
// still exercises real seconds, to keep the test fast.
func TestAcceptance_RaceGrace_RetryAfterStaysInsideGrace_BothStores(t *testing.T) {
	forEachReplayStore(t, func(t *testing.T, store replay.Store) {
		tm := newTestTokenManager(t)
		encClientID, clientID := registerClient(t, tm, []string{fwdRedirectURI})
		fam := uuid.New().String()
		rt, _ := sealRaceRefreshWith(t, tm, clientID, fam, "", 7*24*time.Hour)
		// 6s grace => advertised Retry-After should be <= 5s (80%), so a
		// client retrying at the advertised instant is still well inside.
		const grace = 6 * time.Second
		h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{RefreshRaceGrace: grace})

		if first := postRefreshToken(t, h, encClientID, rt); first.Code != http.StatusOK {
			t.Fatalf("first rotation: %d", first.Code)
		}
		racing := postRefreshToken(t, h, encClientID, rt)
		if racing.Code != http.StatusTooManyRequests {
			t.Fatalf("racing submit: want 429, got %d", racing.Code)
		}
		ra := racing.Header().Get("Retry-After")
		secs, err := time.ParseDuration(ra + "s")
		if err != nil || secs <= 0 {
			t.Fatalf("Retry-After = %q, want a positive whole number of seconds", ra)
		}
		if secs >= grace {
			t.Fatalf("Retry-After %s >= grace %s: a compliant retry would land outside the window and trip reuse", secs, grace)
		}
		// A client that waits the advertised time is still benign on retry.
		time.Sleep(secs + 50*time.Millisecond)
		again := postRefreshToken(t, h, encClientID, rt)
		if again.Code != http.StatusTooManyRequests {
			t.Fatalf("compliant retry inside grace: want another benign 429, got %d: %s", again.Code, again.Body.String())
		}
		if body := oauthErrorOf(t, again); body.ErrorCode != codeRefreshConcurrent {
			t.Fatalf("compliant retry error_code = %q, want %s (reuse would be %s)", body.ErrorCode, codeRefreshConcurrent, codeRefreshReuse)
		}
		if ok, _ := store.Exists(context.Background(), replay.NamespacedKey("refresh_family_revoked", fam)); ok {
			t.Fatal("a compliant retry at the advertised Retry-After must not revoke the family")
		}
	})
}
