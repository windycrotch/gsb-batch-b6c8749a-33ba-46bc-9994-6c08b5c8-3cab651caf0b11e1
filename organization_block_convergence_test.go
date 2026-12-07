package charon_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/tozd/go/errors"
	"gitlab.com/tozd/go/x"
	"gitlab.com/tozd/identifier"
	"gitlab.com/tozd/waf"

	"gitlab.com/charon/charon"
)

// blockConvEnv holds a fully wired organization with an admin and a member who
// has completed an OIDC sign-in into the organization application, together
// with the member's pre-block tokens.
type blockConvEnv struct {
	ts      *httptest.Server
	service *charon.Service

	adminToken string

	org        *charon.Organization
	orgID      identifier.Identifier
	clientID   string
	victimName string

	victimOrgIdentityID identifier.Identifier
	accessToken         string
	refreshToken        string
}

// blockConvNewEnv builds the shared main-path environment: the first Charon user
// is the organization admin, a second user signs up and then signs into the
// organization's backend application via the full OIDC authorization-code flow.
func blockConvNewEnv(t *testing.T) *blockConvEnv {
	t.Helper()

	ts, service, _, _, _ := startTestServer(t) //nolint:dogsled

	adminName := identifier.New().String()
	adminFlowID, adminNonce, adminState, adminPKCE, adminConfig, adminVerifier := createAuthFlow(t, ts, service)
	adminToken, _ := signinUser(
		t, ts, service, adminName, adminName, charon.CompletedSignup,
		adminFlowID, adminNonce, adminState, adminPKCE, adminConfig, adminVerifier,
	)

	days30 := 30 * 24 * time.Hour
	applicationTemplate := createApplicationTemplate(
		t, ts, service, adminToken, charon.AccessTokenHMAC,
		time.Hour, time.Hour, &days30, nil,
	)
	organization := createOrganization(t, ts, service, adminToken, applicationTemplate)

	clientID := organization.Applications[0].ClientsBackend[0].ID.String()

	// The victim has an account with password "test1234" from the Charon
	// dashboard sign-up, so the organization password flow can sign them in.
	victimName := identifier.New().String()
	victimFlowID, victimNonce, victimState, victimPKCE, victimConfig, victimVerifier := createAuthFlow(t, ts, service)
	_, _ = signinUser(
		t, ts, service, victimName, victimName, charon.CompletedSignup,
		victimFlowID, victimNonce, victimState, victimPKCE, victimConfig, victimVerifier,
	)

	scope := "openid profile email offline_access"
	accessToken, _, refreshToken, victimOrgIdentityID, _, _ := doOIDCOrganizationFlow(
		t, ts, service, victimName, clientID, *organization.ID, time.Hour,
		identifier.New().String(), scope, scope,
	)

	env := &blockConvEnv{
		ts:                  ts,
		service:             service,
		adminToken:          adminToken,
		org:                 organization,
		orgID:               *organization.ID,
		clientID:            clientID,
		victimName:          victimName,
		victimOrgIdentityID: victimOrgIdentityID,
		accessToken:         accessToken,
		refreshToken:        refreshToken,
	}

	// Baseline (A8): an unblocked member can use the organization application.
	require.Equal(t, http.StatusOK, blockConvUserInfoStatus(t, ts, service, accessToken))
	require.True(t, blockConvIntrospectActive(t, ts, service, clientID, accessToken))

	return env
}

// blockConvPostBlock posts a block/unblock request and returns the status code
// and raw response body.
func blockConvPostBlock(
	t *testing.T, ts *httptest.Server, service *charon.Service, adminToken string,
	orgID, identityID string, request charon.OrganizationBlockRequest,
) (int, []byte) {
	t.Helper()

	route, errE := service.ReverseAPI("OrganizationBlockUser", waf.Params{
		"id":         orgID,
		"identityId": identityID,
	}, nil)
	require.NoError(t, errE, "% -+#.1v", errE)

	body, errE := x.MarshalWithoutEscapeHTML(request)
	require.NoError(t, errE, "% -+#.1v", errE)

	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+route, bytes.NewReader(body))
	require.NoError(t, err)
	httpReq.Header.Set("Authorization", "Bearer "+adminToken)
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := ts.Client().Do(httpReq) //nolint:bodyclose
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck

	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, out
}

// blockConvBlockStatus fetches the blocked status as the organization admin.
func blockConvBlockStatus(
	t *testing.T, ts *httptest.Server, service *charon.Service, adminToken string,
	orgID, identityID string,
) charon.OrganizationBlockedStatus {
	t.Helper()

	route, errE := service.ReverseAPI("OrganizationBlockedStatus", waf.Params{
		"id":         orgID,
		"identityId": identityID,
	}, nil)
	require.NoError(t, errE, "% -+#.1v", errE)

	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+route, nil)
	require.NoError(t, err)
	httpReq.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := ts.Client().Do(httpReq) //nolint:bodyclose
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck

	require.Equal(t, http.StatusOK, resp.StatusCode)
	var status charon.OrganizationBlockedStatus
	errE = x.DecodeJSONWithoutUnknownFields(resp.Body, &status)
	require.NoError(t, errE, "% -+#.1v", errE)

	return status
}

// blockConvUserInfoStatus calls the OIDC UserInfo endpoint with the bearer token.
func blockConvUserInfoStatus(
	t *testing.T, ts *httptest.Server, service *charon.Service, token string,
) int {
	t.Helper()

	route, errE := service.ReverseAPI("OIDCUserInfo", nil, nil)
	require.NoError(t, errE, "% -+#.1v", errE)

	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+route, nil)
	require.NoError(t, err)
	httpReq.Header.Set("Authorization", "Bearer "+token)

	resp, err := ts.Client().Do(httpReq) //nolint:bodyclose
	require.NoError(t, err)
	defer resp.Body.Close()               //nolint:errcheck
	_, _ = io.Copy(io.Discard, resp.Body) //nolint:errcheck,gosec

	return resp.StatusCode
}

// blockConvIntrospectActive introspects an access token using the organization
// backend client credentials and returns whether the token is reported active.
func blockConvIntrospectActive(
	t *testing.T, ts *httptest.Server, service *charon.Service, clientID, token string,
) bool {
	t.Helper()

	route, errE := service.ReverseAPI("OIDCIntrospect", nil, nil)
	require.NoError(t, errE, "% -+#.1v", errE)

	form := url.Values{"token": {token}}
	httpReq, err := http.NewRequestWithContext(
		t.Context(), http.MethodPost, ts.URL+route, strings.NewReader(form.Encode()),
	)
	require.NoError(t, err)
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	secret := charon.SecretPrefixClientSecret + applicationClientSecret
	httpReq.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(clientID+":"+secret)))

	resp, err := ts.Client().Do(httpReq) //nolint:bodyclose
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var response struct {
		Active bool `json:"active"`
	}
	require.NoError(t, json.Unmarshal(body, &response))

	return response.Active
}

// blockConvRefreshStatus exchanges a refresh token and returns the HTTP status.
func blockConvRefreshStatus(
	t *testing.T, ts *httptest.Server, service *charon.Service, clientID, refreshToken string,
) int {
	t.Helper()

	route, errE := service.ReverseAPI("OIDCToken", nil, nil)
	require.NoError(t, errE, "% -+#.1v", errE)

	form := url.Values{
		"client_id":     {clientID},
		"client_secret": {charon.SecretPrefixClientSecret + applicationClientSecret},
		"grant_type":    {"refresh_token"},
		"refresh_token": {refreshToken},
	}

	resp, err := ts.Client().Post(
		ts.URL+route, "application/x-www-form-urlencoded", strings.NewReader(form.Encode()),
	) //nolint:bodyclose
	require.NoError(t, err)
	defer resp.Body.Close()               //nolint:errcheck
	_, _ = io.Copy(io.Discard, resp.Body) //nolint:errcheck,gosec

	return resp.StatusCode
}

// blockConvExchangeCodeStatus exchanges an authorization code with a PKCE
// verifier and returns the HTTP status.
func blockConvExchangeCodeStatus(
	t *testing.T, ts *httptest.Server, service *charon.Service,
	clientID, code, codeVerifier string,
) int {
	t.Helper()

	route, errE := service.ReverseAPI("OIDCToken", nil, nil)
	require.NoError(t, errE, "% -+#.1v", errE)

	form := url.Values{
		"client_id":     {clientID},
		"client_secret": {charon.SecretPrefixClientSecret + applicationClientSecret},
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"code_verifier": {codeVerifier},
		"redirect_uri":  {"https://example.com/redirect"},
	}

	resp, err := ts.Client().Post(
		ts.URL+route, "application/x-www-form-urlencoded", strings.NewReader(form.Encode()),
	) //nolint:bodyclose
	require.NoError(t, err)
	defer resp.Body.Close()               //nolint:errcheck
	_, _ = io.Copy(io.Discard, resp.Body) //nolint:errcheck,gosec

	return resp.StatusCode
}

// blockConvOrgIdentityStatus calls the OrganizationIdentity API with the given
// token and returns the HTTP status.
func blockConvOrgIdentityStatus(
	t *testing.T, ts *httptest.Server, service *charon.Service,
	token, orgID, identityID string,
) int {
	t.Helper()

	route, errE := service.ReverseAPI("OrganizationIdentity", waf.Params{
		"id":         orgID,
		"identityId": identityID,
	}, nil)
	require.NoError(t, errE, "% -+#.1v", errE)

	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+route, nil)
	require.NoError(t, err)
	httpReq.Header.Set("Authorization", "Bearer "+token)

	resp, err := ts.Client().Do(httpReq) //nolint:bodyclose
	require.NoError(t, err)
	defer resp.Body.Close()               //nolint:errcheck
	_, _ = io.Copy(io.Discard, resp.Body) //nolint:errcheck,gosec

	return resp.StatusCode
}

// blockConvListUserIDs returns the organization member list as the admin sees it.
func blockConvListUserIDs(
	t *testing.T, ts *httptest.Server, service *charon.Service, adminToken, orgID string,
) []identifier.Identifier {
	t.Helper()

	route, errE := service.ReverseAPI("OrganizationUsers", waf.Params{"id": orgID}, nil)
	require.NoError(t, errE, "% -+#.1v", errE)

	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+route, nil)
	require.NoError(t, err)
	httpReq.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := ts.Client().Do(httpReq) //nolint:bodyclose
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var refs []charon.IdentityRef
	errE = x.DecodeJSONWithoutUnknownFields(resp.Body, &refs)
	require.NoError(t, errE, "% -+#.1v", errE)

	ids := make([]identifier.Identifier, 0, len(refs))
	for _, ref := range refs {
		ids = append(ids, ref.ID)
	}

	return ids
}

// blockConvCountActivities counts activities of the given type which reference
// the organization-scoped member identity.
func blockConvCountActivities(
	t *testing.T, service *charon.Service, activityType charon.ActivityType, memberID identifier.Identifier,
) int {
	t.Helper()

	activities, errE := service.TestingListActivities(t.Context())
	require.NoError(t, errE, "% -+#.1v", errE)

	count := 0
	for _, activity := range activities {
		if activity.Type != activityType {
			continue
		}
		for _, ref := range activity.Identities {
			if ref.Identity.ID == memberID {
				count++
				break
			}
		}
	}

	return count
}

// TestOrganizationMemberBlockConvergenceLifecycle verifies the whole block state
// axis through the real HTTP entries: idempotent block, immediate rejection of
// pre-block sessions/tokens, consistent reads across the status page, member
// list, admin identity view and activity log, idempotent unblock, and recovery
// with a fresh sign-in. It covers acceptance checks A1, A2, A5, A6 and A8.
func TestOrganizationMemberBlockConvergenceLifecycle(t *testing.T) {
	t.Parallel()

	env := blockConvNewEnv(t)
	ts, service := env.ts, env.service
	orgID := env.orgID.String()
	memberID := env.victimOrgIdentityID.String()

	blockRequest := charon.OrganizationBlockRequest{
		Type:             charon.BlockedUserOnly,
		OrganizationNote: "policy violation",
		USerNote:         "You are blocked.",
	}

	// A2: repeating the same block submission converges to one state.
	for range 2 {
		status, body := blockConvPostBlock(t, ts, service, env.adminToken, orgID, memberID, blockRequest)
		assert.Equal(t, http.StatusOK, status, string(body))
	}

	// A6: the block status endpoint reads the committed state and notes.
	status := blockConvBlockStatus(t, ts, service, env.adminToken, orgID, memberID)
	assert.Equal(t, charon.BlockedUserOnly, status.Blocked)
	require.Len(t, status.Notes, 1)
	assert.Equal(t, memberID, status.Notes[0].Identity.ID.String())
	assert.Equal(t, "policy violation", status.Notes[0].OrganizationNote)
	assert.Equal(t, "You are blocked.", status.Notes[0].UserNote)

	// A1: every entry that consumes the member's pre-block authorization rejects
	// the old session/token immediately, without waiting for natural expiry.
	assert.Equal(t, http.StatusUnauthorized, blockConvUserInfoStatus(t, ts, service, env.accessToken))
	assert.False(t, blockConvIntrospectActive(t, ts, service, env.clientID, env.accessToken))
	assert.Equal(
		t, http.StatusUnauthorized,
		blockConvOrgIdentityStatus(t, ts, service, env.accessToken, orgID, memberID),
	)
	assert.Equal(
		t, http.StatusForbidden,
		blockConvRefreshStatus(t, ts, service, env.clientID, env.refreshToken),
	)

	// A6: the member list still contains the active membership (block is not a
	// removal) and the admin identity view is served from the same state.
	assert.Contains(t, blockConvListUserIDs(t, ts, service, env.adminToken, orgID), env.victimOrgIdentityID)

	adminIdentityStatus := blockConvOrgIdentityStatus(t, ts, service, env.adminToken, orgID, memberID)
	assert.Equal(t, http.StatusOK, adminIdentityStatus)

	// A2/A6: duplicate block requests produced exactly one block activity.
	assert.Equal(
		t, 1,
		blockConvCountActivities(t, service, charon.ActivityIdentityBlocked, env.victimOrgIdentityID),
	)

	// A2: repeating the same unblock is idempotent.
	unblockRequest := charon.OrganizationBlockRequest{Type: charon.BlockedUserNotBlocked}
	for range 2 {
		statusCode, body := blockConvPostBlock(t, ts, service, env.adminToken, orgID, memberID, unblockRequest)
		assert.Equal(t, http.StatusOK, statusCode, string(body))
	}

	// A6: after refresh the status reads notBlocked with no notes.
	status = blockConvBlockStatus(t, ts, service, env.adminToken, orgID, memberID)
	assert.Equal(t, charon.BlockedUserNotBlocked, status.Blocked)
	assert.Empty(t, status.Notes)

	// Exactly one unblock activity was recorded despite the repeated request.
	assert.Equal(
		t, 1,
		blockConvCountActivities(t, service, charon.ActivityIdentityUnblocked, env.victimOrgIdentityID),
	)

	// A5: the member signs in again and can enter the organization application.
	scope := "openid profile email offline_access"
	newAccessToken, _, _, newMemberID, _, _ := doOIDCOrganizationFlow(
		t, ts, service, env.victimName, env.clientID, env.orgID, time.Hour,
		identifier.New().String(), scope, scope,
	)
	assert.Equal(t, env.victimOrgIdentityID, newMemberID)
	assert.Equal(t, http.StatusOK, blockConvUserInfoStatus(t, ts, service, newAccessToken))
	assert.True(t, blockConvIntrospectActive(t, ts, service, env.clientID, newAccessToken))
}

// TestOrganizationMemberBlockWriteFailureRollback verifies A3: when persisting
// the block state fails, the member stays in the pre-block available state with
// no half-block records, the old token keeps working, and a retry after the
// fault is removed succeeds.
func TestOrganizationMemberBlockWriteFailureRollback(t *testing.T) {
	t.Parallel()

	env := blockConvNewEnv(t)
	ts, service := env.ts, env.service
	orgID := env.orgID.String()
	memberID := env.victimOrgIdentityID.String()

	// Fail the second store write (accountsBlocked) of an identity-and-accounts
	// transition; the identity store write must be rolled back.
	service.TestingSetBlockPersistenceFault(func(store string) errors.E {
		if store == "accountsBlocked" {
			return errors.New("injected accounts block persistence failure")
		}
		return nil
	})
	t.Cleanup(func() { service.TestingSetBlockPersistenceFault(nil) })

	request := charon.OrganizationBlockRequest{
		Type:             charon.BlockedUserAndAccounts,
		OrganizationNote: "should not persist",
		USerNote:         "should not persist",
	}
	statusCode, body := blockConvPostBlock(t, ts, service, env.adminToken, orgID, memberID, request)
	assert.Equal(t, http.StatusInternalServerError, statusCode, string(body))

	// No half-block: the status reads notBlocked and the pre-block token still works.
	status := blockConvBlockStatus(t, ts, service, env.adminToken, orgID, memberID)
	assert.Equal(t, charon.BlockedUserNotBlocked, status.Blocked)
	assert.Empty(t, status.Notes)
	assert.Equal(t, http.StatusOK, blockConvUserInfoStatus(t, ts, service, env.accessToken))
	assert.True(t, blockConvIntrospectActive(t, ts, service, env.clientID, env.accessToken))

	// The failed attempt recorded no block activity.
	assert.Equal(
		t, 0,
		blockConvCountActivities(t, service, charon.ActivityIdentityBlocked, env.victimOrgIdentityID),
	)

	// Once the fault is removed the same block succeeds and takes effect.
	service.TestingSetBlockPersistenceFault(nil)
	statusCode, body = blockConvPostBlock(t, ts, service, env.adminToken, orgID, memberID, charon.OrganizationBlockRequest{
		Type:             charon.BlockedUserOnly,
		OrganizationNote: "retry",
		USerNote:         "retry",
	})
	assert.Equal(t, http.StatusOK, statusCode, string(body))
	status = blockConvBlockStatus(t, ts, service, env.adminToken, orgID, memberID)
	assert.Equal(t, charon.BlockedUserOnly, status.Blocked)
	assert.Equal(t, http.StatusUnauthorized, blockConvUserInfoStatus(t, ts, service, env.accessToken))
}
