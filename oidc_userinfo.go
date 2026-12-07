package charon

import (
	"context"
	"fmt"
	"io"
	"net/http"

	"github.com/ory/fosite"
	"gitlab.com/tozd/go/errors"
	"gitlab.com/tozd/waf"
)

// oidcUserInfo provides ID token contents based on provided access token.
//
// Based on getOidcUserInfo handler from Hydra.
// See: https://github.com/ory/hydra/blob/master/oauth2/handler.go
func (s *Service) oidcUserInfo(w http.ResponseWriter, req *http.Request) {
	defer req.Body.Close()              //nolint:errcheck
	defer io.Copy(io.Discard, req.Body) //nolint:errcheck

	// OIDC GetClient requires ctx with serviceContextKey set.
	ctx := context.WithValue(req.Context(), serviceContextKey, s)
	oidc := s.oidc()

	// Create an empty session object which serves as a prototype of the reconstructed session object.
	session := new(OIDCSession)

	tokenType, ar, err := oidc.IntrospectToken(ctx, fosite.AccessTokenFromRequest(req), fosite.AccessToken, session)
	if err != nil {
		rfcerr := fosite.ErrorToRFC6749Error(err)
		if rfcerr.StatusCode() == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer error="%s",error_description="%s"`, rfcerr.ErrorField, rfcerr.GetDescription()))
		}
		s.WithError(ctx, withFositeError(rfcerr))
		waf.Error(w, req, rfcerr.StatusCode())
		return
	}

	if tokenType != fosite.AccessToken {
		errE := errors.New("only access tokens are allowed in the authorization header")
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer error="invalid_token",error_description="%s"`, errE.Error()))
		s.WithError(ctx, errE)
		waf.Error(w, req, http.StatusUnauthorized)
		return
	}

	oidcSession := ar.GetSession().(*OIDCSession) //nolint:errcheck,forcetypeassert

	// A member blocked in the organization that issued the token must not be
	// able to use a token obtained before the block. The block state is read on
	// every request, so the old session/authorization is rejected immediately
	// instead of waiting for the token to expire.
	if s.rejectIfOrganizationMemberBlocked(w, req, ctx, oidcSession) {
		return
	}

	interim := oidcSession.IDTokenClaims().ToMap()
	keysToDelete := []string{"aud", "auth_time", "exp", "iat", "iss", "jti", "nonce", "rat", "at_hash", "c_hash", "sid", "client_id"}
	for _, key := range keysToDelete {
		delete(interim, key)
	}

	s.WriteJSON(w, req, interim, nil)
}

// OIDCUserInfoGetAPI is the API handler for getting the user info for the access token, GET request.
func (s *Service) OIDCUserInfoGetAPI(w http.ResponseWriter, req *http.Request, _ waf.Params) {
	s.oidcUserInfo(w, req)
}

// OIDCUserInfoPostAPI is the API handler for getting the user info for the access token, POST request.
func (s *Service) OIDCUserInfoPostAPI(w http.ResponseWriter, req *http.Request, _ waf.Params) {
	s.oidcUserInfo(w, req)
}
