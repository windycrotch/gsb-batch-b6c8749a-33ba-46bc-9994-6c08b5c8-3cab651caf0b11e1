package token_test

// rotation_hardening_test.go covers the refresh-token rotation guarantees
// from the rotation-hardening task:
//
//   - concurrent submissions of one refresh token yield exactly one pair
//     (and the loser requests stay unauthorized without polluting state);
//   - a failure writing the rotation tombstone is propagated: no new tokens
//     are returned, the old record is restored, and a client retry succeeds;
//   - a duplicate inside the grace leeway is rejected without revoking other
//     sessions, while a replay outside the leeway revokes every refresh token
//     of the subject and writes an audit event;
//   - RevokeAllForUser converges Redis and Postgres: a Redis failure stops
//     before the DB is marked revoked and the error is returned; a retry
//     succeeds and both the old chain and its rotated successor are dead.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/qf-studio/auth-service/internal/api"
	"github.com/qf-studio/auth-service/internal/audit"
	"github.com/qf-studio/auth-service/internal/domain"
	"github.com/qf-studio/auth-service/internal/storage/mocks"
	"github.com/qf-studio/auth-service/internal/token"
)

const (
	rhUsedKeyPrefix  = "rt_used:"
	rhEpochKeyPrefix = "rt_epoch:"
	rhSigKeyPrefix   = "rt_sig:"
)

// rhRecordingAudit captures audit events for assertions.
type rhRecordingAudit struct {
	mu     sync.Mutex
	events []audit.Event
}

func (a *rhRecordingAudit) LogEvent(_ context.Context, e audit.Event) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, e)
}

func (a *rhRecordingAudit) snapshot() []audit.Event {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]audit.Event, len(a.events))
	copy(out, a.events)
	return out
}

func (a *rhRecordingAudit) hasReuseRevocation() bool {
	for _, e := range a.snapshot() {
		if e.Type == audit.EventTokenRevoke && e.Metadata["reason"] == "refresh_token_reuse" {
			return true
		}
	}
	return false
}

// rhMarkerFaultHook fails Redis SET commands targeting an rt_used:* key
// while armed. It models a rotation-tombstone write failure at the
// go-redis command layer; every other command passes through.
type rhMarkerFaultHook struct {
	armed atomic.Bool
}

func (h *rhMarkerFaultHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *rhMarkerFaultHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *rhMarkerFaultHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.armed.Load() && cmd.Name() == "set" && len(cmd.Args()) > 1 {
			if key, ok := cmd.Args()[1].(string); ok && strings.HasPrefix(key, rhUsedKeyPrefix) {
				return errors.New("injected tombstone write failure")
			}
		}
		return next(ctx, cmd)
	}
}

// rhEpochFaultHook fails Redis SET commands targeting an rt_epoch:* key
// while armed. It models the Redis side of a revoke-all failure.
type rhEpochFaultHook struct {
	armed atomic.Bool
}

func (h *rhEpochFaultHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *rhEpochFaultHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *rhEpochFaultHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.armed.Load() && cmd.Name() == "set" && len(cmd.Args()) > 1 {
			if key, ok := cmd.Args()[1].(string); ok && strings.HasPrefix(key, rhEpochKeyPrefix) {
				return errors.New("injected epoch write failure")
			}
		}
		return next(ctx, cmd)
	}
}

// newRHService builds a token service over a fresh miniredis with optional
// go-redis hooks and a configurable audit logger.
func newRHService(t *testing.T, auditor audit.EventLogger, hooks ...redis.Hook) (*token.Service, *miniredis.Miniredis) {
	t.Helper()
	key := generateES256Key(t)
	mr, rc := newTestRedis(t)
	for _, h := range hooks {
		rc.AddHook(h)
	}
	if auditor == nil {
		auditor = audit.NopLogger{}
	}
	svc, err := token.NewServiceFromKey(defaultCfg(), defaultOIDCCfg(), key, rc, testLogger(), auditor)
	require.NoError(t, err)
	return svc, mr
}

// seedAgedTombstone writes an rt_used tombstone whose UsedAt is `age` in the
// past, so the reuse check sees a controlled point on either side of the
// grace leeway.
func seedAgedTombstone(t *testing.T, mr *miniredis.Miniredis, subject, keyEncoded string, age time.Duration) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"sub":     subject,
		"used_at": time.Now().Add(-age).UnixNano(),
	})
	require.NoError(t, err)
	require.NoError(t, mr.Set(rhUsedKeyPrefix+keyEncoded, string(raw)))
}

// ── A1/A8: concurrent rotation ─────────────────────────────────────────────

func TestRotationHardening_ConcurrentEightExactlyOneWinner(t *testing.T) {
	const n = 16

	auditor := &rhRecordingAudit{}
	svc, mr := newRHService(t, auditor)
	ctx := context.Background()

	pair, err := svc.IssueTokenPair(ctx, "user-rh-race", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	oldKey := refreshKey(t, pair.RefreshToken)

	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var winners []*api.AuthResult
	var unauthorized atomic.Int32
	var internalErrors atomic.Int32
	var otherErrors atomic.Int32

	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := svc.Refresh(ctx, pair.RefreshToken)
			if err == nil {
				mu.Lock()
				winners = append(winners, res)
				mu.Unlock()
				return
			}
			switch {
			case errors.Is(err, api.ErrUnauthorized):
				unauthorized.Add(1)
			case errors.Is(err, api.ErrInternalError):
				internalErrors.Add(1)
			default:
				otherErrors.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	require.Len(t, winners, 1, "exactly one concurrent submission wins the rotation")
	assert.Equal(t, int32(n-1), unauthorized.Load(), "every loser is rejected as unauthorized")
	assert.Zero(t, internalErrors.Load(), "healthy Redis must not produce 5xx from losing races")
	assert.Zero(t, otherErrors.Load())

	winner := winners[0]
	assert.NotEmpty(t, winner.RefreshToken)
	assert.NotEqual(t, pair.RefreshToken, winner.RefreshToken)

	// A8: the winner's new token is fully usable for the next rotation.
	next, err := svc.Refresh(ctx, winner.RefreshToken)
	require.NoError(t, err, "the sole winner's successor must refresh normally")
	assert.NotEmpty(t, next.RefreshToken)

	// The old key has exactly its tombstone; losing requests wrote no epoch
	// revocation and emitted no reuse-revocation audit event.
	assert.True(t, mr.Exists(rhUsedKeyPrefix+oldKey))
	assert.False(t, mr.Exists(rhEpochKeyPrefix+"user-rh-race"),
		"concurrent duplicates inside the leeway must not trigger revoke-all")
	assert.False(t, auditor.hasReuseRevocation(),
		"losing concurrent requests must not be classified as token theft")

	// Presenting the original token again is the normal in-leeway replay.
	_, err = svc.Refresh(ctx, pair.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized)
}

// ── A2/A7: tombstone write failure ───────────────────────────────────────────

func TestRotationHardening_TombstoneWriteFailurePropagatesAndRetrySucceeds(t *testing.T) {
	hook := &rhMarkerFaultHook{}
	auditor := &rhRecordingAudit{}
	svc, mr := newRHService(t, auditor, hook)
	ctx := context.Background()

	pair, err := svc.IssueTokenPair(ctx, "user-rh-marker-fail", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	key := refreshKey(t, pair.RefreshToken)
	liveKey := rhSigKeyPrefix + key
	usedKey := rhUsedKeyPrefix + key
	require.True(t, mr.Exists(liveKey))

	// Fail the marker write for one refresh attempt. GETDEL has already
	// claimed the record; the compensation must restore it.
	hook.armed.Store(true)
	failed, err := svc.Refresh(ctx, pair.RefreshToken)
	require.Error(t, err)
	assert.Nil(t, failed, "marker failure must not return a new token pair")
	assert.ErrorIs(t, err, api.ErrInternalError, "the failure must reach the caller as a retryable 5xx")
	hook.armed.Store(false)

	assert.True(t, mr.Exists(liveKey), "the old live record is restored so the token stays usable")
	assert.False(t, mr.Exists(usedKey), "the failed marker write leaves no tombstone")
	assert.False(t, mr.Exists(rhEpochKeyPrefix+"user-rh-marker-fail"),
		"a marker-write failure must not trigger full revocation")
	assert.False(t, auditor.hasReuseRevocation())

	// A7: immediate client retry (still inside the grace window) rotates the
	// same old token exactly once and produces a working successor.
	retried, err := svc.Refresh(ctx, pair.RefreshToken)
	require.NoError(t, err, "client retry with the same old token must succeed")
	require.NotNil(t, retried)
	assert.NotEqual(t, pair.RefreshToken, retried.RefreshToken)
	assert.True(t, mr.Exists(usedKey), "the successful retry persists the tombstone")

	// The retried chain is healthy; replaying the old token is rejected as
	// an in-leeway duplicate without revoking the new chain.
	_, err = svc.Refresh(ctx, pair.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized)
	_, err = svc.Refresh(ctx, retried.RefreshToken)
	assert.NoError(t, err, "the successor minted by the retry must keep working")
	assert.False(t, mr.Exists(rhEpochKeyPrefix+"user-rh-marker-fail"))
	assert.False(t, auditor.hasReuseRevocation())
}

// TestRotationHardening_TombstoneFailureAtServerHook proves the compensation
// works when the marker write is rejected by the Redis server command hook
// (the injection point a black-box acceptance test is likely to use).
func TestRotationHardening_TombstoneFailureAtServerHookRestoresRecord(t *testing.T) {
	svc, mr := newRHService(t, &rhRecordingAudit{})
	ctx := context.Background()

	pair, err := svc.IssueTokenPair(ctx, "user-rh-marker-server", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	key := refreshKey(t, pair.RefreshToken)
	liveKey := rhSigKeyPrefix + key

	mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
		if cmd == "SET" && len(args) > 0 && strings.HasPrefix(args[0], rhUsedKeyPrefix) {
			c.WriteError("injected tombstone write failure")
			return true
		}
		return false
	})

	_, err = svc.Refresh(ctx, pair.RefreshToken)
	require.Error(t, err)
	assert.ErrorIs(t, err, api.ErrInternalError)
	assert.True(t, mr.Exists(liveKey), "compensation restores the record despite the server-side marker failure")

	mr.Server().SetPreHook(nil)
	retried, err := svc.Refresh(ctx, pair.RefreshToken)
	require.NoError(t, err, "retry after clearing the fault succeeds")
	assert.NotEmpty(t, retried.RefreshToken)

	_, err = svc.Refresh(ctx, retried.RefreshToken)
	assert.NoError(t, err)
}

// ── A3/A4 + grace boundary ──────────────────────────────────────────────────

func TestRotationHardening_ReplayOutsideGraceRevokesOtherSessionsAndAudits(t *testing.T) {
	auditor := &rhRecordingAudit{}
	svc, mr := newRHService(t, auditor)
	ctx := context.Background()

	// Device 1's chain is rotated once: the original token becomes a
	// tombstoned replay candidate and `rotated` is its live successor.
	device1, err := svc.IssueTokenPair(ctx, "user-rh-theft", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	rotated, err := svc.Refresh(ctx, device1.RefreshToken)
	require.NoError(t, err)

	// Device 2 is an independent session/chain of the same user.
	device2, err := svc.IssueTokenPair(ctx, "user-rh-theft", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	// A bystander user must be unaffected.
	bystander, err := svc.IssueTokenPair(ctx, "user-rh-bystander", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	// Age the tombstone past the 5s leeway, then replay the stolen old token.
	seedAgedTombstone(t, mr, "user-rh-theft", refreshKey(t, device1.RefreshToken), time.Minute)

	_, err = svc.Refresh(ctx, device1.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "the replayed token is rejected")

	_, err = svc.Refresh(ctx, rotated.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "the rotated successor chain is revoked")
	_, err = svc.Refresh(ctx, device2.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "every other session of the victim is revoked")

	_, err = svc.Refresh(ctx, bystander.RefreshToken)
	assert.NoError(t, err, "another user's sessions are untouched")

	assert.True(t, mr.Exists(rhEpochKeyPrefix+"user-rh-theft"), "revoke-all epoch is written")
	assert.True(t, auditor.hasReuseRevocation(), "the theft response writes a refresh_token_reuse audit event")
}

func TestRotationHardening_ReplayInsideGraceRejectsWithoutAffectingOtherSessions(t *testing.T) {
	auditor := &rhRecordingAudit{}
	svc, mr := newRHService(t, auditor)
	ctx := context.Background()

	device1, err := svc.IssueTokenPair(ctx, "user-rh-retry", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	rotated, err := svc.Refresh(ctx, device1.RefreshToken)
	require.NoError(t, err)
	device2, err := svc.IssueTokenPair(ctx, "user-rh-retry", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	// Immediate duplicate submission of the just-rotated token.
	_, err = svc.Refresh(ctx, device1.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized)

	// The legitimate client's successor and the independent other session
	// both continue to work.
	_, err = svc.Refresh(ctx, rotated.RefreshToken)
	assert.NoError(t, err, "same-chain successor keeps refreshing")
	_, err = svc.Refresh(ctx, device2.RefreshToken)
	assert.NoError(t, err, "other sessions are not牵连 by an in-grace retry")

	assert.False(t, mr.Exists(rhEpochKeyPrefix+"user-rh-retry"), "in-grace duplicate must not revoke all")
	assert.False(t, auditor.hasReuseRevocation(), "in-grace duplicate is not a theft event")
}

func TestRotationHardening_GraceBoundaryMargins(t *testing.T) {
	cases := []struct {
		name      string
		age       time.Duration
		wantTheft bool
	}{
		{name: "four seconds old is inside the five-second leeway", age: 4 * time.Second, wantTheft: false},
		{name: "six seconds old is outside the five-second leeway", age: 6 * time.Second, wantTheft: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			auditor := &rhRecordingAudit{}
			svc, mr := newRHService(t, auditor)
			ctx := context.Background()
			const subject = "user-rh-boundary"

			pair, err := svc.IssueTokenPair(ctx, subject, nil, nil, domain.ClientTypeUser)
			require.NoError(t, err)
			successor, err := svc.Refresh(ctx, pair.RefreshToken)
			require.NoError(t, err)
			other, err := svc.IssueTokenPair(ctx, subject, nil, nil, domain.ClientTypeUser)
			require.NoError(t, err)

			seedAgedTombstone(t, mr, subject, refreshKey(t, pair.RefreshToken), tc.age)

			_, err = svc.Refresh(ctx, pair.RefreshToken)
			assert.ErrorIs(t, err, api.ErrUnauthorized)

			if tc.wantTheft {
				assert.True(t, auditor.hasReuseRevocation())
				_, err = svc.Refresh(ctx, successor.RefreshToken)
				assert.ErrorIs(t, err, api.ErrUnauthorized)
				_, err = svc.Refresh(ctx, other.RefreshToken)
				assert.ErrorIs(t, err, api.ErrUnauthorized)
			} else {
				assert.False(t, auditor.hasReuseRevocation())
				assert.False(t, mr.Exists(rhEpochKeyPrefix+subject))
				_, err = svc.Refresh(ctx, successor.RefreshToken)
				assert.NoError(t, err)
				_, err = svc.Refresh(ctx, other.RefreshToken)
				assert.NoError(t, err)
			}
		})
	}
}

// ── A5: revoke-all failure / retry convergence ───────────────────────────────

func TestRotationHardening_RevokeAllRedisFailureStopsDBAndRetryConverges(t *testing.T) {
	hook := &rhEpochFaultHook{}
	svc, mr := newRHService(t, audit.NopLogger{}, hook)
	ctx := context.Background()
	tenant := uuid.New()
	const subject = "user-rh-revoke-retry"

	var dbCalls atomic.Int32
	inner := &mocks.MockRefreshTokenRepository{
		RevokeAllForUserFn: func(_ context.Context, _ uuid.UUID, userID string) error {
			assert.Equal(t, subject, userID)
			dbCalls.Add(1)
			return nil
		},
	}
	repo := svc.WrapRefreshTokenRepository(inner)

	// Device 1 rotates once: dev1 is the old token and successor its chain.
	dev1, err := svc.IssueTokenPair(ctx, subject, nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	successor, err := svc.Refresh(ctx, dev1.RefreshToken)
	require.NoError(t, err)
	// Device 2 is an independent session of the same user.
	dev2, err := svc.IssueTokenPair(ctx, subject, nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	// A bystander user.
	bystander, err := svc.IssueTokenPair(ctx, "user-rh-revoke-other", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	// First revocation attempt: Redis fails. The wrapper must return the
	// error and must not mark the Postgres rows revoked.
	hook.armed.Store(true)
	err = repo.RevokeAllForUser(ctx, tenant, subject)
	require.Error(t, err)
	assert.Equal(t, int32(0), dbCalls.Load(), "Postgres must not be reached after the Redis failure")
	assert.False(t, mr.Exists(rhEpochKeyPrefix+subject))
	hook.armed.Store(false)

	// Retry with Redis healthy: both stores converge.
	require.NoError(t, repo.RevokeAllForUser(ctx, tenant, subject))
	assert.Equal(t, int32(1), dbCalls.Load(), "the retry reaches Postgres exactly once")
	assert.True(t, mr.Exists(rhEpochKeyPrefix+subject))

	// The old rotated token, its rotated successor, and the other device
	// can no longer refresh.
	_, err = svc.Refresh(ctx, dev1.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "old token of the rotated chain is dead")
	_, err = svc.Refresh(ctx, successor.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "rotated successor is dead after the retry")
	_, err = svc.Refresh(ctx, dev2.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "independent device session is dead")

	// The bystander keeps working.
	_, err = svc.Refresh(ctx, bystander.RefreshToken)
	require.NoError(t, err)
}
