package provider

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/beevik/etree"
	dsig "github.com/russellhaering/goxmldsig"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zitadel/saml/pkg/provider/key"
	"github.com/zitadel/saml/pkg/provider/models"
	"github.com/zitadel/saml/pkg/provider/serviceprovider"
	providerxml "github.com/zitadel/saml/pkg/provider/xml"
	"github.com/zitadel/saml/pkg/provider/xml/samlp"
)

const (
	lifecycleIssuer   = "http://localhost:50002"
	lifecycleSPEntity = "http://localhost:8000/saml/metadata"
	lifecycleSPAppID  = "app-1"
	lifecycleLoginURL = "http://localhost:8000/saml/login"
)

// memoryAuthRequestStore is an in-memory AuthStorage that keeps the lifecycle
// state the way a real storage would: a request carries an expiration and
// remembers whether an assertion was issued.
type memoryAuthRequestStore struct {
	mu       sync.Mutex
	requests map[string]*memoryAuthRequest
}

type memoryAuthRequest struct {
	id            string
	samlID        string
	applicationID string
	relayState    string
	acsURL        string
	binding       string
	issuer        string
	destination   string
	expiresAt     time.Time
	issued        bool
}

func (r *memoryAuthRequest) GetID() string                       { return r.id }
func (r *memoryAuthRequest) GetApplicationID() string            { return r.applicationID }
func (r *memoryAuthRequest) GetRelayState() string               { return r.relayState }
func (r *memoryAuthRequest) GetAccessConsumerServiceURL() string { return r.acsURL }
func (r *memoryAuthRequest) GetBindingType() string              { return r.binding }
func (r *memoryAuthRequest) GetAuthRequestID() string            { return r.samlID }
func (r *memoryAuthRequest) GetIssuer() string                   { return r.issuer }
func (r *memoryAuthRequest) GetDestination() string              { return r.destination }
func (r *memoryAuthRequest) GetUserID() string                   { return "user-1" }
func (r *memoryAuthRequest) Done() bool                          { return true }
func (r *memoryAuthRequest) Expired(now time.Time) bool          { return !now.Before(r.expiresAt) }
func (r *memoryAuthRequest) Issued() bool                        { return r.issued }

func (s *memoryAuthRequestStore) CreateAuthRequest(_ context.Context, req *samlp.AuthnRequestType, acsURL, binding, relayState, applicationID string) (models.AuthRequestInt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := NewID()
	r := &memoryAuthRequest{
		id:            id,
		samlID:        req.Id,
		applicationID: applicationID,
		relayState:    relayState,
		acsURL:        acsURL,
		binding:       binding,
		issuer:        req.Issuer.Text,
		destination:   req.Destination,
		expiresAt:     time.Now().Add(DefaultExpiration),
	}
	s.requests[id] = r
	return r, nil
}

func (s *memoryAuthRequestStore) AuthRequestByID(_ context.Context, id string) (models.AuthRequestInt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.requests[id]
	if !ok {
		return nil, ErrAuthRequestNotFound
	}
	return r, nil
}

// MarkAuthRequestIssued persists that an assertion was issued for the request.
func (s *memoryAuthRequestStore) MarkAuthRequestIssued(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.requests[id]; ok {
		r.issued = true
	}
	return nil
}

// Count reports how many requests are persisted and how many were issued.
func (s *memoryAuthRequestStore) Count() (total, issued int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.requests {
		total++
		if r.issued {
			issued++
		}
	}
	return total, issued
}

func (s *memoryAuthRequestStore) lookup(id string) *memoryAuthRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests[id]
}

// lifecycleStorage implements the full Storage used by the identity provider.
type lifecycleStorage struct {
	*memoryAuthRequestStore
	idpKey      *key.CertificateAndKey
	sp          *serviceprovider.ServiceProvider
	entityID    string
	userinfoErr error
}

func (s *lifecycleStorage) GetEntityByID(_ context.Context, entityID string) (*serviceprovider.ServiceProvider, error) {
	if entityID != s.sp.GetEntityID() {
		return nil, ErrAuthRequestNotFound
	}
	return s.sp, nil
}

func (s *lifecycleStorage) GetEntityIDByAppID(_ context.Context, applicationID string) (string, error) {
	return s.entityID, nil
}

func (s *lifecycleStorage) GetResponseSigningKey(context.Context) (*key.CertificateAndKey, error) {
	return s.idpKey, nil
}

func (s *lifecycleStorage) GetCA(context.Context) (*key.CertificateAndKey, error) {
	return s.idpKey, nil
}
func (s *lifecycleStorage) GetMetadataSigningKey(context.Context) (*key.CertificateAndKey, error) {
	return s.idpKey, nil
}

func (s *lifecycleStorage) SetUserinfoWithUserID(_ context.Context, _ string, attrs models.AttributeSetter, _ string, _ []int) error {
	if s.userinfoErr != nil {
		return s.userinfoErr
	}
	attrs.SetUserID("user-1")
	attrs.SetUsername("victim@example.com")
	return nil
}

func (s *lifecycleStorage) SetUserinfoWithLoginName(context.Context, models.AttributeSetter, string, []int) error {
	return nil
}

func (s *lifecycleStorage) Health(context.Context) error { return nil }

// lifecycleFixture builds an identity provider wired to an in-memory storage.
type lifecycleFixture struct {
	t       *testing.T
	idp     *IdentityProvider
	storage *lifecycleStorage
	spKey   aqKeyPair
}

func newLifecycleFixture(t *testing.T) *lifecycleFixture {
	t.Helper()
	idpKP := newAQKeyPair(t)
	spKP := newAQKeyPair(t)
	sp, err := serviceprovider.NewServiceProvider(lifecycleSPAppID, &serviceprovider.Config{Metadata: []byte(spKP.spMetadata())}, func(id string) string {
		return lifecycleLoginURL + "?id=" + id
	})
	require.NoError(t, err)

	storage := &lifecycleStorage{
		memoryAuthRequestStore: &memoryAuthRequestStore{requests: make(map[string]*memoryAuthRequest)},
		idpKey:                 &key.CertificateAndKey{Certificate: idpKP.certDER, Key: idpKP.key},
		sp:                     sp,
		entityID:               lifecycleSPEntity,
	}
	idp, err := NewIdentityProvider(NewEndpoint("/saml/metadata"), &IdentityProviderConfig{
		SignatureAlgorithm: dsig.RSASHA256SignatureMethod,
		MetadataIDPConfig:  &MetadataIDPConfig{},
	}, storage)
	require.NoError(t, err)
	return &lifecycleFixture{t: t, idp: idp, storage: storage, spKey: spKP}
}

// signedPostRequest builds a POST-binding AuthnRequest signed by the SP key.
func (f *lifecycleFixture) signedPostRequest(id string) string {
	f.t.Helper()
	el := f.authnRequestElement(id)
	ctx := dsig.NewDefaultSigningContext(dsig.TLSCertKeyStore(tls.Certificate{Certificate: [][]byte{f.spKey.certDER}, PrivateKey: f.spKey.key}))
	ctx.Canonicalizer = dsig.MakeC14N10ExclusiveCanonicalizerWithPrefixList("")
	signed, err := ctx.SignEnveloped(el)
	require.NoError(f.t, err)
	doc := etree.NewDocument()
	doc.SetRoot(signed)
	out, err := doc.WriteToString()
	require.NoError(f.t, err)
	return base64.StdEncoding.EncodeToString([]byte(out))
}

func (f *lifecycleFixture) authnRequestElement(id string) *etree.Element {
	f.t.Helper()
	ssoURL := NewEndpoint(DefaultSingleSignOnEndpoint).Absolute(lifecycleIssuer)
	doc := etree.NewDocument()
	require.NoError(f.t, doc.ReadFromString(
		`<samlp:AuthnRequest xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="`+id+`" Version="2.0" IssueInstant="`+time.Now().UTC().Format(DefaultTimeFormat)+`" Destination="`+ssoURL+`" ProtocolBinding="`+PostBinding+`" AssertionConsumerServiceURL="http://localhost:8000/saml/acs">`+
			`<saml:Issuer>`+lifecycleSPEntity+`</saml:Issuer>`+
			`<samlp:NameIDPolicy Format="urn:oasis:names:tc:SAML:2.0:nameid-format:persistent" AllowCreate="true"/>`+
			`</samlp:AuthnRequest>`))
	return doc.Root()
}

// postSSO submits the signed request to the SSO endpoint.
func (f *lifecycleFixture) postSSO(samlRequest string) *httptest.ResponseRecorder {
	f.t.Helper()
	form := url.Values{}
	form.Set("SAMLRequest", samlRequest)
	req := httptest.NewRequest(http.MethodPost, NewEndpoint(DefaultSingleSignOnEndpoint).Relative(), strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	callHandlerFuncWithIssuerInterceptor(lifecycleIssuer, w, req, f.idp.ssoHandleFunc)
	return w
}

// callback calls the login callback for requestID.
func (f *lifecycleFixture) callback(requestID string) *httptest.ResponseRecorder {
	f.t.Helper()
	req := httptest.NewRequest(http.MethodGet, NewEndpoint(DefaultCallbackEndpoint).Relative()+"?id="+url.QueryEscape(requestID), nil)
	w := httptest.NewRecorder()
	callHandlerFuncWithIssuerInterceptor(lifecycleIssuer, w, req, f.idp.callbackHandleFunc)
	return w
}

func (f *lifecycleFixture) redirectRequestID(w *httptest.ResponseRecorder) string {
	f.t.Helper()
	location := w.Header().Get("Location")
	require.Contains(f.t, location, lifecycleLoginURL, "SSO must redirect to the SP login url")
	u, err := url.Parse(location)
	require.NoError(f.t, err)
	return u.Query().Get("id")
}

// decodeResponse extracts the SAML response from a POST form or a bare XML body.
func decodeResponse(t *testing.T, body []byte) *samlp.ResponseType {
	t.Helper()
	s := html.UnescapeString(string(body))
	if strings.Contains(s, "SAMLResponse") {
		idx := strings.Index(s, `name="SAMLResponse"`)
		require.Greater(t, idx, -1)
		rest := s[idx:]
		valueIdx := strings.Index(rest, "value=\"")
		require.Greater(t, valueIdx, -1)
		rest = rest[valueIdx+len("value=\""):]
		end := strings.Index(rest, "\"")
		require.Greater(t, end, -1)
		b64 := strings.TrimSpace(rest[:end])
		data, err := base64.StdEncoding.DecodeString(b64)
		require.NoError(t, err)
		s = string(data)
	}
	resp, err := xmlDecodeResponse(s)
	require.NoError(t, err)
	return resp
}

func xmlDecodeResponse(s string) (*samlp.ResponseType, error) {
	return providerxml.DecodeResponse("", false, s)
}

func assertionStatus(resp *samlp.ResponseType) string {
	return resp.Status.StatusCode.Value
}

func assertionNameID(t *testing.T, resp *samlp.ResponseType) string {
	t.Helper()
	if resp.Assertion.Subject == nil || resp.Assertion.Subject.NameID == nil {
		return ""
	}
	return resp.Assertion.Subject.NameID.Text
}

// -----------------------------------------------------------------------------
// Acceptance scenarios
// -----------------------------------------------------------------------------

func TestLifecycle_SSOToCallbackIssuesOnce(t *testing.T) {
	f := newLifecycleFixture(t)
	samlRequest := f.signedPostRequest("_req-1")

	w := f.postSSO(samlRequest)
	require.Equal(t, http.StatusSeeOther, w.Code, w.Body.String())
	requestID := f.redirectRequestID(w)

	cb := f.callback(requestID)
	resp := decodeResponse(t, cb.Body.Bytes())
	assert.Equal(t, StatusCodeSuccess, assertionStatus(resp))
	assert.Equal(t, "victim@example.com", assertionNameID(t, resp))
	assert.Equal(t, "_req-1", resp.InResponseTo)
	_, issued := f.storage.Count()
	assert.Equal(t, 1, issued)
}

func TestLifecycle_CallbackReplayAfterIssueFails(t *testing.T) {
	f := newLifecycleFixture(t)
	samlRequest := f.signedPostRequest("_req-1")
	w := f.postSSO(samlRequest)
	requestID := f.redirectRequestID(w)

	first := f.callback(requestID)
	firstResp := decodeResponse(t, first.Body.Bytes())
	require.Equal(t, StatusCodeSuccess, assertionStatus(firstResp))

	second := f.callback(requestID)
	secondResp := decodeResponse(t, second.Body.Bytes())
	assert.NotEqual(t, StatusCodeSuccess, assertionStatus(secondResp))
	assert.Equal(t, StatusCodeAuthNFailed, assertionStatus(secondResp))
	assert.Empty(t, assertionNameID(t, secondResp), "a replayed callback must not carry an assertion")

	total, issued := f.storage.Count()
	assert.Equal(t, 1, total)
	assert.Equal(t, 1, issued, "exactly one assertion must have been issued")
}

func TestLifecycle_ConcurrentCallbacksIssueOnce(t *testing.T) {
	f := newLifecycleFixture(t)
	samlRequest := f.signedPostRequest("_req-1")
	w := f.postSSO(samlRequest)
	requestID := f.redirectRequestID(w)

	const callbacks = 8
	var wg sync.WaitGroup
	results := make([]*httptest.ResponseRecorder, callbacks)
	start := make(chan struct{})
	for i := 0; i < callbacks; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = f.callback(requestID)
		}(i)
	}
	close(start)
	wg.Wait()

	successes := 0
	for _, res := range results {
		resp := decodeResponse(t, res.Body.Bytes())
		if assertionStatus(resp) == StatusCodeSuccess {
			successes++
			assert.Equal(t, "victim@example.com", assertionNameID(t, resp))
		} else {
			assert.Empty(t, assertionNameID(t, resp))
		}
	}
	assert.Equal(t, 1, successes, "exactly one concurrent callback may issue an assertion")
	_, issued := f.storage.Count()
	assert.Equal(t, 1, issued)
}

func TestLifecycle_UnknownAndExpiredCallbackFail(t *testing.T) {
	f := newLifecycleFixture(t)

	unknown := f.callback("_does-not-exist")
	unknownResp := decodeResponse(t, unknown.Body.Bytes())
	assert.NotEqual(t, StatusCodeSuccess, assertionStatus(unknownResp))
	assert.Equal(t, StatusCodeRequestDenied, assertionStatus(unknownResp))
	assert.Empty(t, assertionNameID(t, unknownResp))

	// Persist a request, then make it expire before it is answered.
	samlRequest := f.signedPostRequest("_req-1")
	w := f.postSSO(samlRequest)
	requestID := f.redirectRequestID(w)
	expired := f.storage.lookup(requestID)
	require.NotNil(t, expired)
	expired.expiresAt = time.Now().Add(-time.Minute)

	cb := f.callback(requestID)
	cbResp := decodeResponse(t, cb.Body.Bytes())
	assert.NotEqual(t, StatusCodeSuccess, assertionStatus(cbResp))
	assert.Equal(t, StatusCodeRequestUnsupported, assertionStatus(cbResp))
	assert.Empty(t, assertionNameID(t, cbResp))
}

func TestLifecycle_TamperedSignatureIsRejectedAndNotPersisted(t *testing.T) {
	f := newLifecycleFixture(t)

	// Sign the request, then tamper with the signed content so verification
	// fails while the resulting XML remains structurally valid.
	signed := f.signedPostRequest("_req-1")
	raw, err := base64.StdEncoding.DecodeString(signed)
	require.NoError(t, err)
	doc := etree.NewDocument()
	require.NoError(t, doc.ReadFromBytes(raw))
	doc.Root().FindElement("./NameIDPolicy").CreateAttr("Format", "changed")
	tampered, err := doc.WriteToString()
	require.NoError(t, err)

	w := f.postSSO(base64.StdEncoding.EncodeToString([]byte(tampered)))
	assert.NotEqual(t, http.StatusSeeOther, w.Code, "a tampered request must not redirect to login")
	resp := decodeResponse(t, w.Body.Bytes())
	assert.NotEqual(t, StatusCodeSuccess, assertionStatus(resp))
	assert.Equal(t, StatusCodeRequestDenied, assertionStatus(resp))

	total, _ := f.storage.Count()
	assert.Zero(t, total, "a request that failed verification must not be persisted")

	// The request ID from the tampered request must not be answerable.
	cb := f.callback("_req-1")
	cbResp := decodeResponse(t, cb.Body.Bytes())
	assert.NotEqual(t, StatusCodeSuccess, assertionStatus(cbResp))
}

func TestLifecycle_RepeatedSSOSubmissionKeepsSinglePendingRequest(t *testing.T) {
	f := newLifecycleFixture(t)
	samlRequest := f.signedPostRequest("_req-1")

	first := f.postSSO(samlRequest)
	require.Equal(t, http.StatusSeeOther, first.Code)
	firstID := f.redirectRequestID(first)

	second := f.postSSO(samlRequest)
	require.Equal(t, http.StatusSeeOther, second.Code)
	secondID := f.redirectRequestID(second)
	assert.Equal(t, firstID, secondID, "a duplicate submission must reuse the pending request")

	total, issued := f.storage.Count()
	assert.Equal(t, 1, total, "a duplicate submission must not create a dangling request")
	assert.Equal(t, 0, issued)

	cb := f.callback(firstID)
	resp := decodeResponse(t, cb.Body.Bytes())
	assert.Equal(t, StatusCodeSuccess, assertionStatus(resp))
}

func TestLifecycle_ReplayOfSSOAfterIssueIsRejected(t *testing.T) {
	f := newLifecycleFixture(t)
	samlRequest := f.signedPostRequest("_req-1")
	w := f.postSSO(samlRequest)
	requestID := f.redirectRequestID(w)

	cb := f.callback(requestID)
	resp := decodeResponse(t, cb.Body.Bytes())
	require.Equal(t, StatusCodeSuccess, assertionStatus(resp))

	replay := f.postSSO(samlRequest)
	assert.NotEqual(t, http.StatusSeeOther, replay.Code, "a request that already issued must not start a new login")
	total, _ := f.storage.Count()
	assert.Equal(t, 1, total)
}

// -----------------------------------------------------------------------------
// Registry unit behaviour
// -----------------------------------------------------------------------------

func TestAuthRequestRegistry_BeginLifecycle(t *testing.T) {
	r := newAuthRequestRegistry()
	now := time.Now()

	id, err := r.begin("_req", now, time.Minute)
	require.NoError(t, err)
	assert.Empty(t, id)

	// A concurrent duplicate while persistence is in flight.
	_, err = r.begin("_req", now, time.Minute)
	assert.ErrorIs(t, err, ErrAuthRequestInFlight)

	// Once persisted, the duplicate reuses the pending request.
	r.track("internal-1", "_req", now.Add(time.Minute))
	id, err = r.begin("_req", now, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, "internal-1", id)

	// After issuance the AuthnRequest may not be started again.
	r.markIssued([]string{"internal-1", "_req"})
	_, err = r.begin("_req", now, time.Minute)
	assert.ErrorIs(t, err, ErrAuthRequestIssued)

	// An expired request reports expiry rather than issuance when not issued.
	r2 := newAuthRequestRegistry()
	_, err = r2.begin("_req2", now, time.Minute)
	require.NoError(t, err)
	r2.track("internal-2", "_req2", now.Add(-time.Second))
	_, err = r2.begin("_req2", now, time.Minute)
	assert.ErrorIs(t, err, ErrAuthRequestExpired)
}

func TestAuthRequestRegistry_AbortReleasesReservation(t *testing.T) {
	r := newAuthRequestRegistry()
	now := time.Now()
	_, err := r.begin("_req", now, time.Minute)
	require.NoError(t, err)
	r.abort("_req")

	id, err := r.begin("_req", now, time.Minute)
	require.NoError(t, err)
	assert.Empty(t, id)
}

func TestAuthRequestRegistry_ClaimIsAtomic(t *testing.T) {
	r := newAuthRequestRegistry()
	now := time.Now()
	ids := []string{"internal-1", "_req"}

	const goroutines = 32
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := r.claim(ids, now)
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()

	claimed := 0
	for _, err := range errs {
		if err == nil {
			claimed++
		} else {
			assert.ErrorIs(t, err, ErrAuthRequestIssued)
		}
	}
	assert.Equal(t, 1, claimed)
}

func TestAuthRequestRegistry_StatusUnknownRequestIsEligible(t *testing.T) {
	r := newAuthRequestRegistry()
	assert.NoError(t, r.checkState([]string{"unknown"}, time.Now()))
}

// -----------------------------------------------------------------------------
// Attribute query shares the SP identity determination with the callback and
// reads only the verified element.
// -----------------------------------------------------------------------------

func TestLifecycle_AttributeQueryIgnoresUnverifiedIssuer(t *testing.T) {
	spKP := newAQKeyPair(t)
	sp := mustLifecycleSP(t, spKP)
	userCalls := 0
	idpKP := newAQKeyPair(t)
	aqStorage := &attributeQueryStorageForLifecycle{
		memoryAuthRequestStore: &memoryAuthRequestStore{requests: make(map[string]*memoryAuthRequest)},
		idpKey:                 &key.CertificateAndKey{Certificate: idpKP.certDER, Key: idpKP.key},
		sp:                     sp,
		setUserinfo: func(applicationID string, setter models.AttributeSetter) error {
			userCalls++
			setter.SetUserID("user-1")
			setter.SetEmail("victim@example.com")
			return nil
		},
	}

	idp, err := NewIdentityProvider(NewEndpoint("/saml/metadata"), &IdentityProviderConfig{
		SignatureAlgorithm:   dsig.RSASHA256SignatureMethod,
		MetadataIDPConfig:    &MetadataIDPConfig{},
		EnableAttributeQuery: true,
	}, aqStorage)
	require.NoError(t, err)

	attributeURL := NewEndpoint(DefaultAttributeEndpoint).Absolute(lifecycleIssuer)
	valid := aqQuery{issuer: lifecycleSPEntity, destination: attributeURL, issueInstant: time.Now(), nameID: "victim@example.com"}

	// The signed AttributeQuery names the registered SP. A second, unsigned
	// issuer is injected into the SOAP body. The query must still resolve the
	// SP from the signed element and must not read the injected issuer.
	signed := signAQ(t, valid.element(t), spKP)
	injected := aqQuery{issuer: "https://attacker.example.com", destination: attributeURL, issueInstant: time.Now(), nameID: "victim@example.com"}
	body := soapEnvelope(t, signed, injected.element(t))

	req := httptest.NewRequest(http.MethodPost, idp.endpoints.attributeEndpoint.Relative(), strings.NewReader(body))
	w := httptest.NewRecorder()
	callHandlerFuncWithIssuerInterceptor(lifecycleIssuer, w, req, idp.attributeQueryHandleFunc)

	assert.Equal(t, http.StatusForbidden, w.Code, "a second unsigned query must be rejected")
	assert.Zero(t, userCalls, "the injected issuer must never be used")

	// A valid signed query is answered using the SP resolved from its signature.
	req = httptest.NewRequest(http.MethodPost, idp.endpoints.attributeEndpoint.Relative(), strings.NewReader(soapEnvelope(t, signAQ(t, valid.element(t), spKP))))
	w = httptest.NewRecorder()
	callHandlerFuncWithIssuerInterceptor(lifecycleIssuer, w, req, idp.attributeQueryHandleFunc)
	assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, 1, userCalls)

}

type attributeQueryStorageForLifecycle struct {
	*memoryAuthRequestStore
	idpKey      *key.CertificateAndKey
	sp          *serviceprovider.ServiceProvider
	setUserinfo func(applicationID string, setter models.AttributeSetter) error
}

func (s *attributeQueryStorageForLifecycle) SetUserinfoForAttributeQuery(_ context.Context, applicationID string, setter models.AttributeSetter, _ string, _ []int) error {
	return s.setUserinfo(applicationID, setter)
}

func (s *attributeQueryStorageForLifecycle) GetEntityByID(_ context.Context, entityID string) (*serviceprovider.ServiceProvider, error) {
	if entityID != s.sp.GetEntityID() {
		return nil, ErrAuthRequestNotFound
	}
	return s.sp, nil
}

func (s *attributeQueryStorageForLifecycle) GetEntityIDByAppID(context.Context, string) (string, error) {
	return lifecycleSPEntity, nil
}

func (s *attributeQueryStorageForLifecycle) GetResponseSigningKey(context.Context) (*key.CertificateAndKey, error) {
	return s.idpKey, nil
}
func (s *attributeQueryStorageForLifecycle) GetCA(context.Context) (*key.CertificateAndKey, error) {
	return s.idpKey, nil
}
func (s *attributeQueryStorageForLifecycle) GetMetadataSigningKey(context.Context) (*key.CertificateAndKey, error) {
	return s.idpKey, nil
}
func (s *attributeQueryStorageForLifecycle) SetUserinfoWithUserID(context.Context, string, models.AttributeSetter, string, []int) error {
	return nil
}
func (s *attributeQueryStorageForLifecycle) SetUserinfoWithLoginName(context.Context, models.AttributeSetter, string, []int) error {
	return nil
}
func (s *attributeQueryStorageForLifecycle) Health(context.Context) error { return nil }

func mustLifecycleSP(t *testing.T, kp aqKeyPair) *serviceprovider.ServiceProvider {
	t.Helper()
	sp, err := serviceprovider.NewServiceProvider(lifecycleSPAppID, &serviceprovider.Config{Metadata: []byte(kp.spMetadata())}, func(id string) string {
		return lifecycleLoginURL + "?id=" + id
	})
	require.NoError(t, err)
	return sp
}

func TestAuthRequestRegistry_KeysAreNamespacedByIssuer(t *testing.T) {
	r := newAuthRequestRegistry()
	now := time.Now()
	keyA := samlRequestKey("https://sp-a.example.com", "_shared")
	keyB := samlRequestKey("https://sp-b.example.com", "_shared")
	require.NotEqual(t, keyA, keyB)

	_, err := r.begin(keyA, now, time.Minute)
	require.NoError(t, err)
	idB, err := r.begin(keyB, now, time.Minute)
	require.NoError(t, err)
	assert.Empty(t, idB, "the same AuthnRequest ID from two providers must not alias")

	r.markIssued([]string{keyA})
	_, err = r.begin(keyA, now, time.Minute)
	assert.ErrorIs(t, err, ErrAuthRequestIssued)
	assert.NoError(t, r.checkState([]string{keyB}, now))
}
