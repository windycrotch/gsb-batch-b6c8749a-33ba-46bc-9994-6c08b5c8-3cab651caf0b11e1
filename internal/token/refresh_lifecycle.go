package token

import (
	"context"
	"crypto/hmac"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/qf-studio/auth-service/internal/audit"
	"github.com/qf-studio/auth-service/internal/domain"
	"github.com/qf-studio/auth-service/internal/storage"
)

// Refresh-token lifecycle state in Redis.
//
// Redis is the authoritative store for refresh tokens: `rt_sig:<key>` holds
// the live record and is consumed atomically (GETDEL) on rotation. Two more
// keys make revocation and rotation safe:
//
//   - `rt_epoch:<subject>`: unix-nano timestamp. Every refresh record issued
//     at or before it is invalid. Setting it revokes all of a subject's
//     refresh tokens in O(1) without a per-user index. TTL = refresh TTL,
//     after which every older record has expired anyway.
//   - `rt_fam_revoked:<family>`: marks a refresh-token family (a token and every
//     token rotated from it) revoked, ending that chain without touching the
//     subject's other sessions. TTL = refresh TTL.
//   - `rt_used:<key>`: written when a record is rotated. Presenting a rotated
//     token again (outside a short leeway for client retries) revokes every
//     refresh token of that subject, so a copied token cannot keep a parallel
//     chain alive next to the legitimate client.
//
// Rotation linearization: consumeRefreshToken uses GETDEL as the single
// claim point, so concurrent submissions of the same token have exactly one
// winner. The tombstone write that follows is part of the rotation's
// correctness contract: if it fails, the live record is restored and the
// refresh returns an error instead of issuing tokens, leaving the old token
// usable for the client's retry. The marker error is never logged-and-swallowed.
const (
	refreshEpochKeyPrefix = "rt_epoch:"
	refreshUsedKeyPrefix  = "rt_used:"

	refreshFamilyRevokedKeyPrefix = "rt_fam_revoked:"

	// refreshReuseLeeway is how long after rotation a second presentation of
	// the same refresh token is treated as a benign client retry (rejected,
	// without revoking the subject's other tokens).
	refreshReuseLeeway = 5 * time.Second
)

// errRefreshReused marks a rotated refresh token presented again.
var errRefreshReused = errors.New("refresh token already used")

// usedRefreshRecord is the value of an `rt_used:<key>` tombstone.
type usedRefreshRecord struct {
	Subject string `json:"sub"`
	UsedAt  int64  `json:"used_at"`
}

// RevokeAllRefreshTokens invalidates every refresh token issued to subject
// up to now. Used by logout-all, password reset/change, email change/revert,
// and refresh-token reuse.
func (s *Service) RevokeAllRefreshTokens(ctx context.Context, subject string) error {
	if subject == "" {
		return fmt.Errorf("revoke all refresh tokens: empty subject")
	}
	now := strconv.FormatInt(s.now().UnixNano(), 10)
	if err := s.redis.Set(ctx, refreshEpochKeyPrefix+subject, now, s.cfg.RefreshTokenTTL).Err(); err != nil {
		return fmt.Errorf("revoke all refresh tokens: %w", err)
	}
	return nil
}

// now returns the current time. The clock seam exists so tests can exercise
// the grace-period boundary deterministically; production leaves clock nil
// and gets time.Now.
func (s *Service) now() time.Time {
	if s.clock != nil {
		return s.clock()
	}
	return time.Now()
}

// RevokeRefreshFamily invalidates every refresh token of one family, rotated
// successors included, and leaves the subject's other families untouched. The
// marker lives for the refresh-token TTL, after which every member has
// expired anyway.
func (s *Service) RevokeRefreshFamily(ctx context.Context, familyID string) error {
	if familyID == "" {
		return fmt.Errorf("revoke refresh family: empty family id")
	}
	if err := s.redis.Set(ctx, refreshFamilyRevokedKeyPrefix+familyID, "1", s.cfg.RefreshTokenTTL).Err(); err != nil {
		return fmt.Errorf("revoke refresh family: %w", err)
	}
	return nil
}

// refreshEpoch returns the subject's revocation epoch (unix nanos), or 0.
func (s *Service) refreshEpoch(ctx context.Context, subject string) (int64, error) {
	raw, err := s.redis.Get(ctx, refreshEpochKeyPrefix+subject).Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("lookup refresh epoch: %w", err)
	}
	epoch, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse refresh epoch: %w", err)
	}
	return epoch, nil
}

// refreshKeyFromToken verifies the HMAC of rawToken against every system
// secret (newest first, for rotation) and returns the encoded key part.
func (s *Service) refreshKeyFromToken(rawToken string) (string, error) {
	token := strings.TrimPrefix(rawToken, refreshTokenPrefix)

	parts := strings.SplitN(token, ".", 2)
	if len(parts) != 2 {
		return "", fmt.Errorf("malformed refresh token")
	}
	keyEncoded, sigEncoded := parts[0], parts[1]

	keyMaterial, err := base64.RawURLEncoding.DecodeString(keyEncoded)
	if err != nil {
		return "", fmt.Errorf("decode refresh key: %w", err)
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(sigEncoded)
	if err != nil {
		return "", fmt.Errorf("decode refresh signature: %w", err)
	}

	for _, secret := range s.cfg.SystemSecrets {
		if hmac.Equal(sigBytes, hmacSign(keyMaterial, secret)) {
			return keyEncoded, nil
		}
	}
	return "", fmt.Errorf("invalid refresh token signature")
}

// decodeRefreshRecord parses an `rt_sig:<key>` value. Records written before
// GH-512 hold the bare subject string; they carry no issue time.
func decodeRefreshRecord(raw string) refreshTokenData {
	var data refreshTokenData
	if err := json.Unmarshal([]byte(raw), &data); err != nil || data.Subject == "" {
		return refreshTokenData{Subject: raw}
	}
	return data
}

// lookupRefreshToken verifies rawToken and returns its live record without
// consuming it. The raw Redis value is returned alongside the decoded record
// so a failed rotation can restore the exact record it claimed. A missing
// record is checked against the rotation tombstone: a rotated token presented
// again after refreshReuseLeeway revokes all of the subject's refresh tokens
// and returns errRefreshReused.
func (s *Service) lookupRefreshToken(ctx context.Context, rawToken string) (string, string, refreshTokenData, error) {
	keyEncoded, err := s.refreshKeyFromToken(rawToken)
	if err != nil {
		return "", "", refreshTokenData{}, err
	}

	raw, err := s.redis.Get(ctx, refreshKeyPrefix+keyEncoded).Result()
	if errors.Is(err, redis.Nil) {
		return "", "", refreshTokenData{}, s.checkRefreshReuse(ctx, keyEncoded)
	}
	if err != nil {
		return "", "", refreshTokenData{}, fmt.Errorf("lookup refresh token: %w", err)
	}

	data := decodeRefreshRecord(raw)
	epoch, err := s.refreshEpoch(ctx, data.Subject)
	if err != nil {
		return "", "", refreshTokenData{}, err
	}
	if epoch != 0 && data.IssuedAt <= epoch {
		// Revoked by a revoke-all; drop the record so it is not checked again.
		_ = s.redis.Del(ctx, refreshKeyPrefix+keyEncoded).Err()
		return "", "", refreshTokenData{}, fmt.Errorf("refresh token revoked")
	}

	if data.FamilyID != "" {
		n, err := s.redis.Exists(ctx, refreshFamilyRevokedKeyPrefix+data.FamilyID).Result()
		if err != nil {
			return "", "", refreshTokenData{}, fmt.Errorf("lookup refresh family: %w", err)
		}
		if n > 0 {
			_ = s.redis.Del(ctx, refreshKeyPrefix+keyEncoded).Err()
			return "", "", refreshTokenData{}, fmt.Errorf("refresh token revoked")
		}
	}
	return keyEncoded, raw, data, nil
}

// checkRefreshReuse handles a refresh token whose live record is gone.
func (s *Service) checkRefreshReuse(ctx context.Context, keyEncoded string) error {
	raw, err := s.redis.Get(ctx, refreshUsedKeyPrefix+keyEncoded).Result()
	if errors.Is(err, redis.Nil) {
		return fmt.Errorf("refresh token not found or expired")
	}
	if err != nil {
		return fmt.Errorf("lookup used refresh token: %w", err)
	}

	var used usedRefreshRecord
	if err := json.Unmarshal([]byte(raw), &used); err != nil || used.Subject == "" {
		return errRefreshReused
	}
	if s.now().Sub(time.Unix(0, used.UsedAt)) <= refreshReuseLeeway {
		// A duplicate presentation inside the leeway is a client retry of the
		// rotation that just happened. Reject it without touching the
		// subject's other sessions: the legitimate client holds the
		// successor token.
		return errRefreshReused
	}

	if err := s.RevokeAllRefreshTokens(ctx, used.Subject); err != nil {
		s.logger.Error("failed to revoke refresh tokens after reuse",
			zap.String("subject", used.Subject), zap.Error(err))
	}
	s.audit.LogEvent(ctx, audit.Event{
		Type:     audit.EventTokenRevoke,
		ActorID:  used.Subject,
		TargetID: used.Subject,
		Metadata: map[string]string{"reason": "refresh_token_reuse"},
	})
	s.logger.Warn("rotated refresh token presented again; revoked all refresh tokens for subject",
		zap.String("subject", used.Subject))
	return errRefreshReused
}

// consumeRefreshToken claims the live record for keyEncoded and leaves a
// rotation tombstone that makes a later replay detectable.
//
// GETDEL is the atomic claim point: under concurrent submissions of the same
// token exactly one caller receives the record; every other caller gets
// errRefreshReused and is rejected without revoking anything (the winner's
// tombstone is fresh, so their duplicates are treated as in-leeway retries).
//
// The tombstone write is part of the rotation's correctness contract rather
// than best-effort bookkeeping. If it fails, the claimed record is restored
// verbatim (same key, same value, fresh TTL) and the error is returned to the
// caller: the refresh must not issue new tokens, and the client's retry with
// the same old token must succeed. Only after the tombstone is durable does
// the caller proceed to mint the successor pair.
func (s *Service) consumeRefreshToken(ctx context.Context, keyEncoded, rawRecord, subject string) error {
	liveKey := refreshKeyPrefix + keyEncoded

	if err := s.redis.GetDel(ctx, liveKey).Err(); err != nil {
		if errors.Is(err, redis.Nil) {
			return errRefreshReused
		}
		return fmt.Errorf("consume refresh token: %w", err)
	}

	tombstone, err := json.Marshal(usedRefreshRecord{Subject: subject, UsedAt: s.now().UnixNano()})
	if err != nil {
		// Marshal of the fixed tombstone struct cannot fail in practice, but
		// keep the rollback contract uniform.
		s.restoreRefreshRecord(ctx, liveKey, rawRecord)
		return fmt.Errorf("encode rotation tombstone: %w", err)
	}

	if err := s.redis.Set(ctx, refreshUsedKeyPrefix+keyEncoded, tombstone, s.cfg.RefreshTokenTTL).Err(); err != nil {
		s.logger.Error("failed to write rotation used marker; restoring the live refresh record",
			zap.String("subject", subject), zap.String("key", keyEncoded), zap.Error(err))
		s.restoreRefreshRecord(ctx, liveKey, rawRecord)
		return fmt.Errorf("record rotated refresh token: %w", err)
	}
	return nil
}

// restoreRefreshRecord puts a record that was claimed but could not be
// tombstoned back into Redis so the old token remains usable. It is a
// best-effort compensation: the caller already fails the refresh with the
// marker error; a failed restore is logged loudly rather than swallowed.
func (s *Service) restoreRefreshRecord(ctx context.Context, liveKey, rawRecord string) {
	if rawRecord == "" {
		return
	}
	if err := s.redis.Set(ctx, liveKey, rawRecord, s.cfg.RefreshTokenTTL).Err(); err != nil {
		s.logger.Error("failed to restore refresh record after rotation marker failure",
			zap.String("key", liveKey), zap.Error(err))
	}
}

// revokeRefreshToken invalidates a single refresh token (RFC 7009 revocation
// and logout). An unknown or malformed token is not an error.
func (s *Service) revokeRefreshToken(ctx context.Context, rawToken string) error {
	keyEncoded, err := s.refreshKeyFromToken(rawToken)
	if err != nil {
		s.logger.Debug("revoke: not a valid refresh token, ignoring", zap.Error(err))
		return nil
	}
	if err := s.redis.Del(ctx, refreshKeyPrefix+keyEncoded).Err(); err != nil {
		return fmt.Errorf("revoke refresh token: %w", err)
	}

	if s.refreshTokens != nil {
		if sig, ok := domain.RefreshTokenSignature(rawToken); ok {
			tenantID := domain.TenantIDFromContext(ctx)
			if err := s.refreshTokens.Revoke(ctx, tenantID, sig); err != nil && !errors.Is(err, storage.ErrNotFound) {
				s.logger.Warn("failed to revoke refresh token signature in db", zap.Error(err))
			}
		}
	}

	s.audit.LogEvent(ctx, audit.Event{
		Type:     audit.EventTokenRevoke,
		Metadata: map[string]string{"token_type": "refresh"},
	})
	return nil
}

// RevokingRefreshTokenRepository wraps the Postgres refresh-token repository
// so that RevokeAllForUser also invalidates the subject's refresh tokens in
// Redis, where refresh validity is decided. Callers that revoke all of a
// user's sessions (logout-all, password reset, email change/revert, admin)
// get both effects through the repository they already use.
type RevokingRefreshTokenRepository struct {
	storage.RefreshTokenRepository
	tokens *Service
}

// WrapRefreshTokenRepository returns repo wrapped by RevokingRefreshTokenRepository.
func (s *Service) WrapRefreshTokenRepository(repo storage.RefreshTokenRepository) *RevokingRefreshTokenRepository {
	return &RevokingRefreshTokenRepository{RefreshTokenRepository: repo, tokens: s}
}

// RevokeAllForUser invalidates the user's refresh tokens in Redis, then marks
// the Postgres rows revoked. The Redis step decides validity, so its failure
// is returned even if Postgres would succeed.
func (r *RevokingRefreshTokenRepository) RevokeAllForUser(ctx context.Context, tenantID uuid.UUID, userID string) error {
	if err := r.tokens.RevokeAllRefreshTokens(ctx, userID); err != nil {
		return err
	}
	return r.RefreshTokenRepository.RevokeAllForUser(ctx, tenantID, userID)
}
