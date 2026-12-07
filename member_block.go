package charon

import (
	"bytes"
	"context"
	"net/http"
	"slices"

	"gitlab.com/tozd/go/errors"
	"gitlab.com/tozd/identifier"
	"gitlab.com/tozd/waf"
)

// memberBlockState is a consistent snapshot of both block stores for one
// organization. It is read under s.identitiesBlockedMu and is the single source
// of truth consumed by the block status page, the member list enrichment, and
// every authorization/session enforcement point.
type memberBlockState struct {
	// identities maps organization-scoped identity IDs to their block notes.
	identities map[identifier.Identifier]blockedNotes
	// accounts maps account IDs to the organization-scoped identity IDs of the
	// blocked identities of those accounts, with their block notes.
	accounts map[identifier.Identifier]map[identifier.Identifier]blockedNotes
}

// isBlocked reports whether the organization-scoped identity is blocked at the
// identity layer or the account has any account-layer block in the organization.
//
// An account-layer block (BlockedUserAndAccounts) blocks the whole account in
// the organization, including other organization-scoped identities of the same
// account, which is why the inner map is checked for any entry for accountID
// rather than only for orgIdentityID.
func (m *memberBlockState) isBlocked(orgIdentityID, accountID identifier.Identifier) bool {
	if m == nil {
		return false
	}

	if m.identities != nil {
		if _, ok := m.identities[orgIdentityID]; ok {
			return true
		}
	}

	if accountID != (identifier.Identifier{}) && m.accounts != nil {
		if inner, ok := m.accounts[accountID]; ok && len(inner) > 0 {
			return true
		}
	}

	return false
}

// loadMemberBlockStateLocked loads both block stores for organizationID.
//
// Caller must hold s.identitiesBlockedMu for reading or writing.
func (s *Service) loadMemberBlockStateLocked(
	organizationID identifier.Identifier,
) (*memberBlockState, errors.E) {
	identities, errE := s.loadIdentitiesBlocked(organizationID)
	if errE != nil {
		return nil, errE
	}

	accounts, errE := s.loadAccountsBlocked(organizationID)
	if errE != nil {
		return nil, errE
	}

	return &memberBlockState{
		identities: identities,
		accounts:   accounts,
	}, nil
}

// isOrganizationMemberBlocked reports whether the given organization-scoped
// identity (or its account) is currently blocked in the organization.
//
// It reads the same block state as the block management endpoints and is used
// to reject old sessions and tokens immediately after a block is committed,
// without waiting for the sessions or tokens to expire naturally.
func (s *Service) isOrganizationMemberBlocked(
	_ context.Context, organizationID, orgIdentityID, accountID identifier.Identifier,
) (bool, errors.E) {
	s.identitiesBlockedMu.RLock()
	defer s.identitiesBlockedMu.RUnlock()

	state, errE := s.loadMemberBlockStateLocked(organizationID)
	if errE != nil {
		return false, errE
	}

	return state.isBlocked(orgIdentityID, accountID), nil
}

// organizationMemberBlockChange describes the state transitions committed by
// applyOrganizationMemberBlock. Callers use it to record activity exactly once
// per real transition, so repeating the same block or unblock request is
// idempotent and does not create contradictory activity records.
type organizationMemberBlockChange struct {
	// IdentityBlocked is true when the identity-layer block row was newly created.
	IdentityBlocked bool
	// IdentityUnblocked is true when the identity-layer block row was removed.
	IdentityUnblocked bool
	// AccountsBlocked lists accounts for which an account-layer block row was newly created.
	AccountsBlocked []AccountRef
	// AccountsUnblocked lists accounts from which the organization identity's account-layer row was removed.
	AccountsUnblocked []AccountRef
}

// applyOrganizationMemberBlock commits a block or unblock transition for one
// organization member.
//
// The read-modify-write of both block stores happens inside a single
// identitiesBlockedMu write critical section. Block commits are therefore
// linearizable with the block checks performed by the login and token
// authorization paths, and concurrent block/unblock requests are ordered by
// the order in which they acquire the lock: the last successful commit wins.
//
// Both stores are persisted together with rollback: if the second persistence
// fails after the first succeeded, the first store is restored to its previous
// payload. A failed block thus leaves the member in the pre-block available
// state instead of a half-blocked state.
//
// accountIDs is the map of accounts with access to the blocked identity and is
// used only for BlockedUserAndAccounts. It may be nil for unblock and for
// BlockedUserOnly.
func (s *Service) applyOrganizationMemberBlock(
	organizationID identifier.Identifier,
	orgIdentityID identifier.Identifier,
	accountIDs map[identifier.Identifier][][]IdentityRef,
	blockType BlockedUserType,
	organizationNote, userNote string,
) (organizationMemberBlockChange, errors.E) {
	change := organizationMemberBlockChange{}

	s.identitiesBlockedMu.Lock()
	defer s.identitiesBlockedMu.Unlock()

	identityBlocks, errE := s.loadIdentitiesBlocked(organizationID)
	if errE != nil {
		return change, errE
	}
	accountBlocks, errE := s.loadAccountsBlocked(organizationID)
	if errE != nil {
		return change, errE
	}
	if identityBlocks == nil {
		identityBlocks = map[identifier.Identifier]blockedNotes{}
	}
	if accountBlocks == nil {
		accountBlocks = map[identifier.Identifier]map[identifier.Identifier]blockedNotes{}
	}

	// Snapshot the raw identity-store payload so a failed second persistence can
	// roll the first store back to exactly its previous state. The accounts
	// store is persisted last and leaves its previous payload intact on failure.
	previousIdentityData, previousIdentityOK := s.identitiesBlocked.Get(organizationID)

	notes := blockedNotes{
		OrganizationNote: organizationNote,
		UserNote:         userNote,
	}

	switch blockType {
	case BlockedUserNotBlocked:
		if _, ok := identityBlocks[orgIdentityID]; ok {
			delete(identityBlocks, orgIdentityID)
			change.IdentityUnblocked = true
		}

		// Remove the organization identity's row from every blocked account. This
		// is the precise inverse of an identity-and-accounts block and makes
		// unblock recover access for the member and all their accounts. Rows for
		// other blocked organization identities of the same account are kept.
		for accountID, inner := range accountBlocks {
			if _, ok := inner[orgIdentityID]; ok {
				delete(inner, orgIdentityID)
				change.AccountsUnblocked = append(change.AccountsUnblocked, AccountRef{ID: accountID})
			}
			if len(inner) == 0 {
				delete(accountBlocks, accountID)
			}
		}

		slices.SortFunc(change.AccountsUnblocked, func(a, b AccountRef) int {
			return bytes.Compare(a.ID[:], b.ID[:])
		})

	case BlockedUserOnly, BlockedUserAndAccounts:
		_, identityExisted := identityBlocks[orgIdentityID]
		// Overwriting the notes is intentional: the state key is the member and
		// there is at most one block record per organization identity.
		identityBlocks[orgIdentityID] = notes
		if !identityExisted {
			change.IdentityBlocked = true
		}

		if blockType == BlockedUserAndAccounts {
			for accountID := range accountIDs {
				inner, ok := accountBlocks[accountID]
				if !ok || inner == nil {
					inner = map[identifier.Identifier]blockedNotes{}
					accountBlocks[accountID] = inner
				}

				_, accountIdentityExisted := inner[orgIdentityID]
				inner[orgIdentityID] = notes
				if !accountIdentityExisted {
					change.AccountsBlocked = append(change.AccountsBlocked, AccountRef{ID: accountID})
				}
			}

			slices.SortFunc(change.AccountsBlocked, func(a, b AccountRef) int {
				return bytes.Compare(a.ID[:], b.ID[:])
			})
		}

	default:
		errE := errors.New("unsupported block type")
		errors.Details(errE)["type"] = blockType
		return change, errE
	}

	if errE = s.commitMemberBlockStateLocked(
		organizationID, identityBlocks, accountBlocks, previousIdentityData, previousIdentityOK,
	); errE != nil {
		return change, errE
	}

	return change, nil
}

// commitMemberBlockStateLocked persists both block maps, rolling back the
// identities store when persisting the accounts store fails. The caller must
// hold s.identitiesBlockedMu for writing.
func (s *Service) commitMemberBlockStateLocked(
	organizationID identifier.Identifier,
	identityBlocks map[identifier.Identifier]blockedNotes,
	accountBlocks map[identifier.Identifier]map[identifier.Identifier]blockedNotes,
	previousIdentityData []byte, previousIdentityOK bool,
) errors.E {
	if s.blockPersistenceFault != nil {
		if errE := s.blockPersistenceFault("identitiesBlocked"); errE != nil {
			return errE
		}
	}

	if errE := s.saveIdentitiesBlocked(organizationID, identityBlocks); errE != nil {
		return errE
	}

	if s.blockPersistenceFault != nil {
		if errE := s.blockPersistenceFault("accountsBlocked"); errE != nil {
			s.restoreMemberBlockStore(s.identitiesBlocked, organizationID, previousIdentityData, previousIdentityOK)
			return errE
		}
	}

	if errE := s.saveAccountsBlocked(organizationID, accountBlocks); errE != nil {
		s.restoreMemberBlockStore(s.identitiesBlocked, organizationID, previousIdentityData, previousIdentityOK)
		return errE
	}

	return nil
}

// restoreMemberBlockStore restores a block store entry to its previous raw
// payload (or deletes it when there was no previous entry) after a failed
// multi-store transition.
func (s *Service) restoreMemberBlockStore(
	store *Store, organizationID identifier.Identifier, previousData []byte, previousOK bool,
) {
	if previousOK {
		// Restore best effort: the previous payload was valid and the rollback
		// itself must not mask the original write failure.
		_ = store.Set(organizationID, previousData) //nolint:errcheck
		return
	}

	_ = store.Delete(organizationID) //nolint:errcheck
}

// oidcClientForSession resolves the organization-owned OIDC client which issued
// the token session. It returns nil (with a nil error) for sessions which do
// not represent an organization member grant, such as client_credentials
// tokens whose subject is the service client itself.
//
// The context must carry serviceContextKey, as all OIDC endpoint contexts do.
func oidcClientForSession(ctx context.Context, session *OIDCSession) (*OIDCClient, errors.E) {
	if session == nil || session.ClientID == (identifier.Identifier{}) {
		return nil, nil //nolint:nilnil
	}

	client, err := oidcStore.GetClient(ctx, session.ClientID.String())
	if err != nil {
		return nil, errors.WithStack(err)
	}

	oidcClient, ok := client.(*OIDCClient)
	if !ok || oidcClient.Type == ClientService {
		return nil, nil //nolint:nilnil
	}

	return oidcClient, nil
}

// oidcSessionMemberBlocked reports whether the organization member represented
// by an OIDC session is currently blocked in the organization that owns the
// session's client.
func (s *Service) oidcSessionMemberBlocked(ctx context.Context, session *OIDCSession) (bool, errors.E) {
	client, errE := oidcClientForSession(ctx, session)
	if errE != nil {
		return false, errE
	}
	if client == nil {
		return false, nil
	}

	return s.isOrganizationMemberBlocked(ctx, client.OrganizationID, session.Subject, session.AccountID)
}

// rejectIfOrganizationMemberBlocked enforces the block state on an OIDC
// UserInfo request authenticated by an (possibly old) access token. When the
// member is blocked it writes a 401 response and returns true; on a storage
// error it writes a 500 response and also returns true. When the request may
// proceed it returns false without writing anything.
func (s *Service) rejectIfOrganizationMemberBlocked(
	w http.ResponseWriter, req *http.Request, ctx context.Context, session *OIDCSession,
) bool {
	blocked, errE := s.oidcSessionMemberBlocked(ctx, session)
	if errE != nil {
		s.InternalServerErrorWithError(w, req, errE)
		return true
	}
	if !blocked {
		return false
	}

	errE = errors.WithStack(ErrIdentityBlocked)
	s.WithError(ctx, errE)
	w.Header().Set(
		"WWW-Authenticate",
		`Bearer error="invalid_token",error_description="organization member is blocked"`,
	)
	waf.Error(w, req, http.StatusUnauthorized)
	return true
}
