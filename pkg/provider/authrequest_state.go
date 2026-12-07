package provider

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/zitadel/logging"

	"github.com/zitadel/saml/pkg/provider/models"
)

// Errors that describe why an auth request can no longer be answered. A
// storage implementation may return these (wrapped or not) from
// AuthRequestByID or ClaimAuthRequest; callers use errors.Is.
var (
	// ErrAuthRequestNotFound reports that no persisted auth request exists for
	// the given request ID.
	ErrAuthRequestNotFound = errors.New("auth request not found")
	// ErrAuthRequestExpired reports that the persisted auth request is past its
	// lifetime and may no longer be answered.
	ErrAuthRequestExpired = errors.New("auth request expired")
	// ErrAuthRequestIssued reports that an assertion was already issued for the
	// request, so it must not be answered a second time.
	ErrAuthRequestIssued = errors.New("auth request already issued")
	// ErrAuthRequestInFlight reports that the same AuthnRequest is being
	// persisted by a concurrent SSO request right now.
	ErrAuthRequestInFlight = errors.New("auth request is already being processed")
)

// AuthRequestLifecycle may be implemented by values returned from
// AuthRequestByID to expose the lifecycle of a persisted auth request. When it
// is implemented it is authoritative over the identity provider's own
// bookkeeping for expiry and for whether an assertion was already issued.
type AuthRequestLifecycle interface {
	// Expired reports whether the request may no longer be answered at now.
	Expired(now time.Time) bool
	// Issued reports whether an assertion was already issued for the request.
	Issued() bool
}

// AuthRequestClaimStorage may be implemented by storages that persist the
// lifecycle of auth requests. ClaimAuthRequest must atomically reserve a
// request for issuance, so that of two concurrent callers only one succeeds. It
// is called before the assertion is created and must report
// ErrAuthRequestNotFound, ErrAuthRequestExpired or ErrAuthRequestIssued for
// requests that must not be answered. Releasing a reservation that was not
// completed is the storage's responsibility (for example by leasing the claim).
// An identity provider that cannot rely on such a storage still guards a single
// process against duplicate and concurrent callbacks, but only a storage that
// implements this interface can guarantee single issuance across instances and
// restarts.
type AuthRequestClaimStorage interface {
	ClaimAuthRequest(ctx context.Context, requestID string) error
}

// AuthRequestIssueStorage may be implemented by storages that persist the
// lifecycle of auth requests to record, after an assertion was created, that
// the request is completed. MarkAuthRequestIssued is called once per issued
// request and must be idempotent.
type AuthRequestIssueStorage interface {
	MarkAuthRequestIssued(ctx context.Context, requestID string) error
}

// authRequestEntry is shared between the keys of the AuthnRequest ID and the
// internally persisted request ID, so marking it issued is visible to both.
type authRequestEntry struct {
	internalID string
	samlID     string
	// expiresAt is the time after which the request may not be answered. A
	// zero value means the lifetime is not known to this process.
	expiresAt time.Time
	issued    bool
	claimed   bool
}

// authRequestRegistry guards the lifecycle of requests this identity provider
// persisted. It makes claiming a request atomic within one process, which is
// what keeps two concurrent callbacks from both issuing an assertion, and it
// lets a repeated AuthnRequest reuse the request that is already pending.
type authRequestRegistry struct {
	mu      sync.Mutex
	entries map[string]*authRequestEntry
}

func newAuthRequestRegistry() *authRequestRegistry {
	return &authRequestRegistry{entries: make(map[string]*authRequestEntry)}
}

// begin prepares the registry for a new SSO request identified by samlID.
//
//   - It returns ErrAuthRequestIssued when an assertion was already issued for
//     this AuthnRequest, so a replay must be rejected.
//   - It returns ErrAuthRequestInFlight when a concurrent submission of the
//     same AuthnRequest is still being persisted.
//   - It returns the internal request ID when the same AuthnRequest is already
//     pending; the caller then redirects to that login without persisting a
//     second request, which keeps duplicates from leaving dangling requests.
//   - Otherwise it reserves the AuthnRequest and the caller persists it.
func (r *authRequestRegistry) begin(samlID string, now time.Time, ttl time.Duration) (string, error) {
	if r == nil || samlID == "" {
		return "", nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.entries[samlID]
	switch {
	case ok && entry.issued:
		return "", ErrAuthRequestIssued
	case ok && !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt):
		// Re-submitting an expired AuthnRequest is a replay, not a new login.
		return "", ErrAuthRequestExpired
	case ok && entry.internalID != "":
		return entry.internalID, nil
	case ok:
		return "", ErrAuthRequestInFlight
	}

	entry = &authRequestEntry{
		samlID:    samlID,
		expiresAt: now.Add(ttl),
	}
	r.entries[samlID] = entry
	return "", nil
}

// abort releases a reservation made by begin when persisting the request failed.
func (r *authRequestRegistry) abort(samlID string) {
	if r == nil || samlID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if entry, ok := r.entries[samlID]; ok && entry.internalID == "" {
		delete(r.entries, samlID)
	}
}

// track records that the request persisted as internalID answers AuthnRequest
// samlID and until when it may be answered.
func (r *authRequestRegistry) track(internalID, samlID string, expiresAt time.Time) {
	if r == nil || internalID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[samlID]
	if !ok || entry.issued {
		entry = &authRequestEntry{samlID: samlID}
	}
	entry.internalID = internalID
	entry.expiresAt = expiresAt
	r.entries[samlID] = entry
	r.entries[internalID] = entry
}

// checkState reports why any of ids may not be answered, without consuming
// them. A nil error means every known request may still be answered.
func (r *authRequestRegistry) checkState(ids []string, now time.Time) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.checkLocked(ids, now)
}

func (r *authRequestRegistry) checkLocked(ids []string, now time.Time) error {
	for _, id := range ids {
		entry, ok := r.entries[id]
		if !ok {
			continue
		}
		if entry.issued || entry.claimed {
			return ErrAuthRequestIssued
		}
		if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
			return ErrAuthRequestExpired
		}
	}
	return nil
}

// claim atomically marks every id as claimed so no other caller can issue an
// assertion for the same request. Exactly one caller succeeds. The claim is
// provisional: a failed issuance releases it through release, while a
// successful one is made permanent through markIssued.
func (r *authRequestRegistry) claim(ids []string, now time.Time) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.checkLocked(ids, now); err != nil {
		return err
	}
	for _, id := range ids {
		if id == "" {
			continue
		}
		entry, ok := r.entries[id]
		if !ok {
			entry = &authRequestEntry{}
			r.entries[id] = entry
		}
		if entry.claimed {
			return ErrAuthRequestIssued
		}
	}
	for _, id := range ids {
		if id == "" {
			continue
		}
		r.entries[id].claimed = true
	}
	return nil
}

// release undoes a provisional claim after issuing the assertion failed. The
// request may then be answered again, for example after a transient storage
// error.
func (r *authRequestRegistry) release(ids []string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range ids {
		if entry, ok := r.entries[id]; ok && !entry.issued {
			entry.claimed = false
		}
	}
}

// markIssued records that an assertion was issued for every id, so any later
// attempt to answer the same request is rejected.
func (r *authRequestRegistry) markIssued(ids []string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range ids {
		if id == "" {
			continue
		}
		entry, ok := r.entries[id]
		if !ok {
			entry = &authRequestEntry{}
			r.entries[id] = entry
		}
		entry.issued = true
		entry.claimed = false
	}
}

func samlRequestKey(issuer, samlID string) string {
	if samlID == "" {
		return ""
	}
	// AuthnRequest IDs are chosen by the service provider, so the same ID from
	// two providers must not alias. The issuer namespaces the key.
	return issuer + "\x00" + samlID
}

func authRequestIDs(requestID, issuer, authRequestID string) []string {
	ids := make([]string, 0, 2)
	if requestID != "" {
		ids = append(ids, requestID)
	}
	if key := samlRequestKey(issuer, authRequestID); key != "" {
		ids = append(ids, key)
	}
	return ids
}

// checkAuthRequestState reports an expired or already issued request without
// consuming it. A nil error means the request is (still) eligible.
func (p *IdentityProvider) checkAuthRequestState(requestID string, authRequest models.AuthRequestInt, now time.Time) error {
	if authRequest == nil {
		return ErrAuthRequestNotFound
	}
	if lifecycle, ok := authRequest.(AuthRequestLifecycle); ok {
		if lifecycle.Issued() {
			return ErrAuthRequestIssued
		}
		if lifecycle.Expired(now) {
			return ErrAuthRequestExpired
		}
	}
	return p.authRequests.checkState(authRequestIDs(requestID, authRequest.GetIssuer(), authRequest.GetAuthRequestID()), now)
}

// claimAuthRequest atomically claims the request for this callback. The
// provider-local registry is claimed first so concurrent callbacks are
// serialized and only one reaches the storage; the optional claim storage is
// then consulted so single issuance also holds across instances. A storage
// rejection releases the local claim, so a request the storage refuses is not
// left consumed here.
func (p *IdentityProvider) claimAuthRequest(ctx context.Context, requestID string, authRequest models.AuthRequestInt, now time.Time) error {
	ids := authRequestIDs(requestID, authRequest.GetIssuer(), authRequest.GetAuthRequestID())
	if err := p.authRequests.claim(ids, now); err != nil {
		return err
	}
	if claimStorage, ok := p.storage.(AuthRequestClaimStorage); ok {
		if err := claimStorage.ClaimAuthRequest(ctx, requestID); err != nil {
			p.authRequests.release(ids)
			return err
		}
	}
	return nil
}

// releaseAuthRequest releases a provisional claim after issuing the assertion
// failed, so the request may be answered again.
func (p *IdentityProvider) releaseAuthRequest(requestID string, authRequest models.AuthRequestInt) {
	p.authRequests.release(authRequestIDs(requestID, authRequest.GetIssuer(), authRequest.GetAuthRequestID()))
}

// trackIssuedRequest makes a successful issuance permanent.
func (p *IdentityProvider) trackIssuedRequest(ctx context.Context, requestID string, authRequest models.AuthRequestInt) {
	p.authRequests.markIssued(authRequestIDs(requestID, authRequest.GetIssuer(), authRequest.GetAuthRequestID()))
	if issueStorage, ok := p.storage.(AuthRequestIssueStorage); ok {
		if err := issueStorage.MarkAuthRequestIssued(ctx, requestID); err != nil {
			logging.WithError(err).Error("saml: failed to persist issued auth request")
		}
	}
}
