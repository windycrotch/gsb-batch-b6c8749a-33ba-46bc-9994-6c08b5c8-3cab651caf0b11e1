package provider

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/zitadel/logging"

	"github.com/zitadel/saml/pkg/provider/models"
	"github.com/zitadel/saml/pkg/provider/xml/samlp"
)

func (p *IdentityProvider) callbackHandleFunc(w http.ResponseWriter, r *http.Request) {
	response := &Response{
		PostTemplate: p.postTemplate,
		ErrorFunc: func(err error) {
			http.Error(w, fmt.Errorf("failed to send response: %w", err).Error(), http.StatusInternalServerError)
		},
		Issuer: p.GetEntityID(r.Context()),
	}

	if err := r.ParseForm(); err != nil {
		logging.Error(err)
		http.Error(w, fmt.Errorf("failed to parse form: %w", err).Error(), http.StatusInternalServerError)
		return
	}

	requestID := r.Form.Get("id")
	if requestID == "" {
		err := fmt.Errorf("no requestID provided")
		logging.Error(err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	authRequest, err := p.storage.AuthRequestByID(r.Context(), requestID)
	if err != nil {
		logging.Error(err)
		response.sendBackResponse(r, w, p.errorResponse(response, callbackErrorStatus(err), fmt.Errorf("failed to get request: %w", err).Error()))
		return
	}
	if authRequest == nil {
		// A storage that reports no error but no request still has nothing this
		// callback may answer.
		response.sendBackResponse(r, w, p.errorResponse(response, StatusCodeRequestDenied, "request not found"))
		return
	}
	response.RequestID = authRequest.GetAuthRequestID()
	response.RelayState = authRequest.GetRelayState()
	response.ProtocolBinding = authRequest.GetBindingType()
	response.AcsUrl = authRequest.GetAccessConsumerServiceURL()

	// A request that is expired or was already answered must not be issued
	// again, so reject it before touching user data or creating a response.
	if err := p.checkAuthRequestState(requestID, authRequest, time.Now()); err != nil {
		logging.Error(err)
		response.sendBackResponse(r, w, response.makeFailedResponse(callbackErrorStatus(err), err.Error(), p.TimeFormat))
		return
	}

	entityID, err := p.storage.GetEntityIDByAppID(r.Context(), authRequest.GetApplicationID())
	if err != nil {
		logging.Error(err)
		http.Error(w, fmt.Errorf("failed to get entityID: %w", err).Error(), http.StatusInternalServerError)
		return
	}
	// The persisted issuer identifies the service provider whose request is
	// answered. Resolve it with the same lookup the attribute query uses, so
	// both entries agree on which SP a request belongs to.
	if persistedIssuer := authRequest.GetIssuer(); persistedIssuer != "" {
		if _, err := p.serviceProviderForIssuer(r.Context(), persistedIssuer); err != nil {
			logging.Error(err)
			response.sendBackResponse(r, w, response.makeFailedResponse(StatusCodeRequestDenied, fmt.Errorf("failed to find registered serviceprovider: %w", err).Error(), p.TimeFormat))
			return
		}
	}
	response.Audience = entityID

	// Claim the request atomically so concurrent callbacks cannot both issue an
	// assertion; exactly one of them proceeds past this point.
	if err := p.claimAuthRequest(r.Context(), requestID, authRequest, time.Now()); err != nil {
		logging.Error(err)
		response.sendBackResponse(r, w, response.makeFailedResponse(callbackErrorStatus(err), err.Error(), p.TimeFormat))
		return
	}

	samlResponse, err := p.loginResponse(r.Context(), authRequest, response)
	if err != nil {
		p.releaseAuthRequest(requestID, authRequest)
		response.sendBackResponse(r, w, response.makeFailedResponse(err.Error(), "failed to create response", p.TimeFormat))
		return
	}
	p.trackIssuedRequest(r.Context(), requestID, authRequest)

	response.sendBackResponse(r, w, samlResponse)
	return
}

func (p *IdentityProvider) loginResponse(ctx context.Context, authRequest models.AuthRequestInt, response *Response) (*samlp.ResponseType, error) {
	if !authRequest.Done() {
		logging.Error(StatusCodeAuthNFailed)
		return nil, errors.New(StatusCodeAuthNFailed)
	}

	attrs := &Attributes{}
	if err := p.storage.SetUserinfoWithUserID(ctx, authRequest.GetApplicationID(), attrs, authRequest.GetUserID(), []int{}); err != nil {
		logging.Error(err)
		return nil, errors.New(StatusCodeInvalidAttrNameOrValue)
	}

	cert, key, err := getResponseCert(ctx, p.storage)
	if err != nil {
		logging.Error(err)
		return nil, errors.New(StatusCodeInvalidAttrNameOrValue)
	}

	samlResponse := response.makeSuccessfulResponse(attrs, p.TimeFormat, p.Expiration)
	if err := createSignature(response, samlResponse, key, cert, p.conf.SignatureAlgorithm); err != nil {
		logging.Error(err)
		return nil, errors.New(StatusCodeResponder)
	}
	return samlResponse, nil
}

func (p *IdentityProvider) errorResponse(response *Response, reason string, description string) *samlp.ResponseType {
	return response.makeFailedResponse(reason, description, p.TimeFormat)
}

// callbackErrorStatus maps a lifecycle error to the SAML status value the SP
// receives, so a missing, expired and already answered request are
// distinguishable by the status alone.
func callbackErrorStatus(err error) string {
	switch {
	case errors.Is(err, ErrAuthRequestIssued):
		return StatusCodeAuthNFailed
	case errors.Is(err, ErrAuthRequestExpired):
		return StatusCodeRequestUnsupported
	case errors.Is(err, ErrAuthRequestNotFound):
		return StatusCodeRequestDenied
	default:
		return StatusCodeRequestDenied
	}
}
