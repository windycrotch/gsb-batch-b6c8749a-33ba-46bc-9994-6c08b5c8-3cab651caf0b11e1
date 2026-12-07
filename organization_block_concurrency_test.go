package charon_test

import (
	"crypto/sha256"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/tozd/go/errors"
	"gitlab.com/tozd/identifier"
	"gitlab.com/tozd/waf"

	"gitlab.com/charon/charon"
)

// blockConvPrepareFinishReady drives a victim organization OIDC flow through
// password sign-in and identity selection and marks it finish-ready, but does
// NOT perform the page GET that runs completeOIDCAuthorize. It returns the
// completion page URL, the PKCE verifier and the organization-scoped member ID.
func blockConvPrepareFinishReady(
	t *testing.T, ts *httptest.Server, service *charon.Service,
	username, clientID string, organizationID identifier.Identifier,
) (string, string, identifier.Identifier) {
	t.Helper()

	state := identifier.New().String()
	codeVerifier := identifier.New().String() + identifier.New().String() + identifier.New().String()
	challengeHash := sha256.Sum256([]byte(codeVerifier))
	codeChallenge := base64.RawURLEncoding.EncodeToString(challengeHash[:])
	nonce := identifier.New().String()

	qs := url.Values{
		"client_id":             {clientID},
		"redirect_uri":          {"https://example.com/redirect"},
		"scope":                 {"openid profile email offline_access"},
		"response_type":         {"code"},
		"response_mode":         {"query"},
		"code_challenge_method": {"S256"},
		"code_challenge":        {codeChallenge},
		"state":                 {state},
		"nonce":                 {nonce},
	}
	authorizeRoute, errE := service.Reverse("OIDCAuthorize", nil, qs)
	require.NoError(t, errE, "% -+#.1v", errE)

	resp, err := ts.Client().Get(ts.URL + authorizeRoute) //nolint:noctx,bodyclose
	require.NoError(t, err)
	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusSeeOther, resp.StatusCode, string(out))
	resp.Body.Close() //nolint:errcheck,gosec

	location := resp.Header.Get("Location")
	require.NotEmpty(t, location)
	route, errE := service.GetRoute(location, http.MethodGet)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.Equal(t, "AuthFlowGet", route.Name)
	flowID, errE := identifier.MaybeString(route.Params["id"])
	require.NoError(t, errE, "% -+#.1v", errE)

	signinResp := startPasswordSignin(
		t, ts, service, username, []byte("test1234"), &organizationID, flowID,
		"Test organization", "Test application",
	)
	assertSignedUser(t, charon.CompletedSignin, flowID, signinResp)

	// The environment's first organization flow already created the flow-owned
	// "username" identity (the one which holds the organization membership), so
	// there are two identities for the account; selecting the "username" one
	// reuses the same organization-scoped member ID as the environment.
	memberID := chooseIdentity(
		t, ts, service, organizationID, flowID, "Test organization", "Test application",
		charon.CompletedSignin, []charon.Provider{charon.ProviderPassword}, 2, "username",
	)

	redirectRoute, errE := service.ReverseAPI("AuthFlowRedirect", waf.Params{"id": flowID.String()}, nil)
	require.NoError(t, errE, "% -+#.1v", errE)
	redirectResp, err := ts.Client().Post(
		ts.URL+redirectRoute, "application/json", strings.NewReader(`{}`),
	) //nolint:noctx,bodyclose
	require.NoError(t, err)
	redirectBody, err := io.ReadAll(redirectResp.Body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, redirectResp.StatusCode, string(redirectBody))
	redirectResp.Body.Close() //nolint:errcheck,gosec

	pageRoute, errE := service.Reverse("AuthFlowGet", waf.Params{"id": flowID.String()}, nil)
	require.NoError(t, errE, "% -+#.1v", errE)

	return ts.URL + pageRoute, codeVerifier, memberID
}

// TestOrganizationMemberBlockLoginInterleaving covers A4 with a deterministic
// interleaving: the login completion's final block gate has passed and holds the
// block read lock while the block commit waits; the gate then releases and the
// login grant is persisted first, after which the block commits. The code issued
// in that ordering must still not be exchangeable for tokens because the token
// endpoint re-checks the now-committed block.
func TestOrganizationMemberBlockLoginInterleaving(t *testing.T) {
	t.Parallel()

	env := blockConvNewEnv(t)
	ts, service := env.ts, env.service

	pageURL, codeVerifier, memberID := blockConvPrepareFinishReady(
		t, ts, service, env.victimName, env.clientID, env.orgID,
	)
	assert.Equal(t, env.victimOrgIdentityID, memberID)

	gateEntered := make(chan struct{})
	releaseGate := make(chan struct{})
	var gateOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseGate) }) }

	service.TestingSetAuthorizationGateHook(func() {
		gateOnce.Do(func() { close(gateEntered) })
		<-releaseGate
	})
	t.Cleanup(func() {
		service.TestingSetAuthorizationGateHook(nil)
		release()
	})

	type completionResult struct {
		status   int
		location string
	}
	completionCh := make(chan completionResult, 1)
	go func() {
		resp, err := ts.Client().Get(pageURL) //nolint:noctx
		if err != nil {
			completionCh <- completionResult{status: -1}
			return
		}
		defer resp.Body.Close()               //nolint:errcheck,gosec
		_, _ = io.Copy(io.Discard, resp.Body) //nolint:errcheck,gosec
		completionCh <- completionResult{status: resp.StatusCode, location: resp.Header.Get("Location")}
	}()

	select {
	case <-gateEntered:
	case <-time.After(15 * time.Second):
		t.Fatal("authorization completion gate was not reached")
	}

	// The block commit serializes behind the gate's read lock.
	blockErrCh := make(chan errors.E, 1)
	go func() {
		_, errE := service.TestingApplyOrganizationMemberBlock(
			env.orgID, memberID, nil, charon.BlockedUserOnly, "interleaved", "interleaved",
		)
		blockErrCh <- errE
	}()

	// While the gate critical section is held the block must not have committed.
	select {
	case errE := <-blockErrCh:
		t.Fatalf("block committed before the login gate released: %v", errE)
	case <-time.After(300 * time.Millisecond):
	}

	// Let the login completion persist its grant and release the lock; the block
	// commit then proceeds and becomes the last successful state transition.
	release()

	var completion completionResult
	select {
	case completion = <-completionCh:
	case <-time.After(15 * time.Second):
		t.Fatal("login completion did not return")
	}
	require.Equal(t, http.StatusSeeOther, completion.status)

	redirectLocation, err := url.Parse(completion.location)
	require.NoError(t, err)
	code := redirectLocation.Query().Get("code")
	require.NotEmpty(t, code, "login that won the ordering race should still receive a code")
	assert.Empty(t, redirectLocation.Query().Get("error"))

	select {
	case errE := <-blockErrCh:
		require.NoError(t, errE, "% -+#.1v", errE)
	case <-time.After(15 * time.Second):
		t.Fatal("block commit did not finish after gate release")
	}

	// The block is committed before the code exchange: the token endpoint's
	// final gate must refuse to grant the organization access.
	exchangeStatus := blockConvExchangeCodeStatus(t, ts, service, env.clientID, code, codeVerifier)
	assert.Equal(t, http.StatusForbidden, exchangeStatus)

	// The member's pre-block access token is rejected as well.
	assert.Equal(
		t, http.StatusUnauthorized,
		blockConvUserInfoStatus(t, ts, service, env.accessToken),
	)
}

// TestOrganizationMemberBlockBeforeLoginCompletionDenied covers the other A4
// ordering: the block is committed before the paused login completion runs, so
// the authorize endpoint denies the request with access_denied and issues no
// code.
func TestOrganizationMemberBlockBeforeLoginCompletionDenied(t *testing.T) {
	t.Parallel()

	env := blockConvNewEnv(t)
	ts, service := env.ts, env.service

	pageURL, _, memberID := blockConvPrepareFinishReady(
		t, ts, service, env.victimName, env.clientID, env.orgID,
	)

	statusCode, body := blockConvPostBlock(
		t, ts, service, env.adminToken, env.orgID.String(), memberID.String(),
		charon.OrganizationBlockRequest{Type: charon.BlockedUserOnly},
	)
	require.Equal(t, http.StatusOK, statusCode, string(body))

	resp, err := ts.Client().Get(pageURL) //nolint:noctx,bodyclose
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck,gosec
	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Equal(t, http.StatusSeeOther, resp.StatusCode, string(out))
	redirectLocation, err := url.Parse(resp.Header.Get("Location"))
	require.NoError(t, err)
	assert.Empty(t, redirectLocation.Query().Get("code"), "blocked login must not receive an authorization code")
	assert.Equal(t, "access_denied", redirectLocation.Query().Get("error"))
}

// TestOrganizationMemberBlockTransitionOrdering verifies the state machine's
// idempotent change reporting and the block/unblock/re-block lifecycle at the
// transition level, including the account-layer semantics and A7 last-write
// wins ordering.
func TestOrganizationMemberBlockTransitionOrdering(t *testing.T) {
	t.Parallel()

	_, service, _, _, _ := startTestServer(t) //nolint:dogsled
	ctx := t.Context()

	organizationID := identifier.New()
	memberID := identifier.New()
	otherMemberID := identifier.New()
	accountID := identifier.New()

	blocked, errE := service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.False(t, blocked)

	// First block reports a state change; the identical repeat does not.
	change, errE := service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID, nil, charon.BlockedUserOnly, "first", "first",
	)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, change.IdentityBlocked)
	assert.False(t, change.IdentityUnblocked)

	change, errE = service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID, nil, charon.BlockedUserOnly, "second", "second",
	)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.False(t, change.IdentityBlocked)

	blocked, errE = service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, blocked)

	// Repeated unblock converges to the same state and only the first reports removal.
	change, errE = service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID, nil, charon.BlockedUserNotBlocked, "", "",
	)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, change.IdentityUnblocked)

	change, errE = service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID, nil, charon.BlockedUserNotBlocked, "", "",
	)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.False(t, change.IdentityUnblocked)

	blocked, errE = service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.False(t, blocked)

	// Unblock followed by block: the last successful submission wins.
	_, errE = service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID, nil, charon.BlockedUserOnly, "", "",
	)
	require.NoError(t, errE, "% -+#.1v", errE)
	_, errE = service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID, nil, charon.BlockedUserNotBlocked, "", "",
	)
	require.NoError(t, errE, "% -+#.1v", errE)
	change, errE = service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID,
		map[identifier.Identifier][][]charon.IdentityRef{accountID: nil},
		charon.BlockedUserAndAccounts, "account block", "account block",
	)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, change.IdentityBlocked)
	require.Len(t, change.AccountsBlocked, 1)
	assert.Equal(t, accountID, change.AccountsBlocked[0].ID)

	// The account-layer block also denies another organization identity of the same account.
	blocked, errE = service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, blocked)
	blocked, errE = service.TestingIsOrganizationMemberBlocked(ctx, organizationID, otherMemberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, blocked, "account-level block must cover all identities of the account")

	// Unblocking the member removes both layers and restores access for the account.
	change, errE = service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID, nil, charon.BlockedUserNotBlocked, "", "",
	)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, change.IdentityUnblocked)
	require.Len(t, change.AccountsUnblocked, 1)
	assert.Equal(t, accountID, change.AccountsUnblocked[0].ID)

	blocked, errE = service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.False(t, blocked)
	blocked, errE = service.TestingIsOrganizationMemberBlocked(ctx, organizationID, otherMemberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.False(t, blocked)
}

// TestOrganizationMemberBlockTransitionFaultRollback verifies at the state
// machine level that a persistence failure leaves no half-block state and that
// a subsequent retry succeeds.
func TestOrganizationMemberBlockTransitionFaultRollback(t *testing.T) {
	t.Parallel()

	_, service, _, _, _ := startTestServer(t) //nolint:dogsled
	ctx := t.Context()

	organizationID := identifier.New()
	memberID := identifier.New()
	accountID := identifier.New()

	// Failure on the first store write: nothing is committed.
	service.TestingSetBlockPersistenceFault(func(store string) errors.E {
		return errors.New("injected failure for " + store)
	})
	_, errE := service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID, nil, charon.BlockedUserOnly, "", "",
	)
	require.Error(t, errE)

	service.TestingSetBlockPersistenceFault(nil)
	blocked, errE := service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.False(t, blocked)

	// Failure on the second store write rolls the first store back.
	service.TestingSetBlockPersistenceFault(func(store string) errors.E {
		if store == "accountsBlocked" {
			return errors.New("injected accounts failure")
		}
		return nil
	})
	_, errE = service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID,
		map[identifier.Identifier][][]charon.IdentityRef{accountID: nil},
		charon.BlockedUserAndAccounts, "", "",
	)
	require.Error(t, errE)

	service.TestingSetBlockPersistenceFault(nil)
	blocked, errE = service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.False(t, blocked, "rolled-back transition must not leave a half-block")

	// The retry after the fault is removed commits the full block.
	change, errE := service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID,
		map[identifier.Identifier][][]charon.IdentityRef{accountID: nil},
		charon.BlockedUserAndAccounts, "", "",
	)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, change.IdentityBlocked)
	require.Len(t, change.AccountsBlocked, 1)

	blocked, errE = service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, accountID)
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, blocked)
}

// TestOrganizationMemberBlockTransitionConcurrent hammers block/unblock
// transitions and reads concurrently to exercise the serialization and the
// race detector; the final committed state is a clean block.
func TestOrganizationMemberBlockTransitionConcurrent(t *testing.T) {
	t.Parallel()

	_, service, _, _, _ := startTestServer(t) //nolint:dogsled
	ctx := t.Context()

	organizationID := identifier.New()
	memberID := identifier.New()

	const goroutines = 32
	const iterations = 50

	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := range goroutines {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := range iterations {
				switch (g + i) % 3 {
				case 0:
					_, _ = service.TestingApplyOrganizationMemberBlock(
						organizationID, memberID, nil, charon.BlockedUserOnly, "n", "u",
					)
				case 1:
					_, _ = service.TestingApplyOrganizationMemberBlock(
						organizationID, memberID, nil, charon.BlockedUserNotBlocked, "", "",
					)
				default:
					_, _ = service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, identifier.New())
				}
			}
		}(g)
	}
	close(start)
	wg.Wait()

	_, errE := service.TestingApplyOrganizationMemberBlock(
		organizationID, memberID, nil, charon.BlockedUserOnly, "final", "final",
	)
	require.NoError(t, errE, "% -+#.1v", errE)

	blocked, errE := service.TestingIsOrganizationMemberBlocked(ctx, organizationID, memberID, identifier.New())
	require.NoError(t, errE, "% -+#.1v", errE)
	assert.True(t, blocked)
}
