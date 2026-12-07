package session_test

// terminate_retry_hardening_test.go covers the revoke-all convergence at the
// HTTP entrypoint used by "log out all devices" (DELETE /auth/sessions, which
// calls AuthService.LogoutAll through the wrapped refresh-token repository):
// a Redis revocation failure must surface as an error with the Postgres rows
// untouched; clearing the fault and retrying succeeds, after which the old
// token, its rotated successor, and a second device are all unable to
// refresh while another user is unaffected.

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/qf-studio/auth-service/internal/api"
	"github.com/qf-studio/auth-service/internal/audit"
	"github.com/qf-studio/auth-service/internal/auth"
	"github.com/qf-studio/auth-service/internal/config"
	"github.com/qf-studio/auth-service/internal/domain"
	"github.com/qf-studio/auth-service/internal/health"
	"github.com/qf-studio/auth-service/internal/session"
	"github.com/qf-studio/auth-service/internal/storage/mocks"
	"github.com/qf-studio/auth-service/internal/token"
)

// rhSessionEpochHook fails SET commands to rt_epoch:* while armed.
type rhSessionEpochHook struct {
	armed atomic.Bool
}

func (h *rhSessionEpochHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *rhSessionEpochHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *rhSessionEpochHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.armed.Load() && cmd.Name() == "set" && len(cmd.Args()) > 1 {
			if key, ok := cmd.Args()[1].(string); ok && strings.HasPrefix(key, "rt_epoch:") {
				return errors.New("injected epoch write failure")
			}
		}
		return next(ctx, cmd)
	}
}

// newTerminateRetryEnv wires the real token + auth + session + router stack
// over one miniredis whose client carries the epoch fault hook, and returns
// the token service, router, and a counter of Postgres RevokeAllForUser calls.
func newTerminateRetryEnv(t *testing.T, hook *rhSessionEpochHook) (*token.Service, *gin.Engine, *atomic.Int32) {
	t.Helper()

	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })
	rc.AddHook(hook)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	jwtCfg := config.JWTConfig{
		Algorithm:       "ES256",
		AccessTokenTTL:  15 * time.Minute,
		RefreshTokenTTL: 7 * 24 * time.Hour,
		SystemSecrets:   []string{"test-secret-1"},
	}
	oidcCfg := config.OIDCConfig{IssuerURL: "https://auth.test.invalid", IDTokenTTL: time.Hour}
	log := zap.NewNop()

	tokenSvc, err := token.NewServiceFromKey(jwtCfg, oidcCfg, key, rc, log, audit.NopLogger{})
	require.NoError(t, err)

	var dbRevokeCalls atomic.Int32
	pgTokens := &mocks.MockRefreshTokenRepository{
		RevokeAllForUserFn: func(_ context.Context, _ uuid.UUID, userID string) error {
			assert.Equal(t, "user-terminate-retry", userID)
			dbRevokeCalls.Add(1)
			return nil
		},
	}

	authSvc := auth.NewService(auth.ServiceDeps{
		Redis:           rc,
		Logger:          log,
		Auditor:         audit.NopLogger{},
		Tokens:          tokenSvc.WrapRefreshTokenRepository(pgTokens),
		Issuer:          tokenSvc,
		RefreshTokenTTL: jwtCfg.RefreshTokenTTL,
	})
	sessionSvc := session.NewService(session.NewRedisStore(rc, jwtCfg.RefreshTokenTTL))

	authMW := func(c *gin.Context) {
		c.Set("user_id", c.GetHeader("X-User-ID"))
		c.Next()
	}
	router, err := api.NewPublicRouter(
		&api.Services{Auth: authSvc, Token: tokenSvc, Session: sessionSvc, Logger: log},
		&api.MiddlewareStack{Auth: authMW},
		health.NewService(),
	)
	require.NoError(t, err)

	return tokenSvc, router, &dbRevokeCalls
}

func TestTerminateAllSessions_RedisFailureThenRetryConverges(t *testing.T) {
	hook := &rhSessionEpochHook{}
	tokenSvc, router, dbCalls := newTerminateRetryEnv(t, hook)
	ctx := context.Background()
	const userID = "user-terminate-retry"

	// Device 1 rotates once so the old token has a live rotated successor.
	device1, err := tokenSvc.IssueTokenPair(ctx, userID, nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	successor, err := tokenSvc.Refresh(ctx, device1.RefreshToken)
	require.NoError(t, err)

	// Device 2 is a second independent session of the same user.
	device2, err := tokenSvc.IssueTokenPair(ctx, userID, nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	// A bystander user must survive.
	bystander, err := tokenSvc.IssueTokenPair(ctx, "user-terminate-bystander", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	// First DELETE /auth/sessions: Redis revocation fails. The handler must
	// return an error status and the Postgres repository must be untouched.
	hook.armed.Store(true)
	w1 := serve(router, http.MethodDelete, "/auth/sessions", userID)
	assert.Equal(t, http.StatusInternalServerError, w1.Code, w1.Body.String())
	assert.Equal(t, int32(0), dbCalls.Load(), "DB rows are not marked revoked while Redis revocation fails")
	hook.armed.Store(false)

	// Retry the same logout-all request after recovering Redis.
	w2 := serve(router, http.MethodDelete, "/auth/sessions", userID)
	assert.Equal(t, http.StatusOK, w2.Code, w2.Body.String())
	assert.Equal(t, int32(1), dbCalls.Load(), "the retried revocation marks Postgres rows exactly once")

	// Every chain of the terminated user is dead, including the token that
	// was rotated before the revocation and its successor.
	_, err = tokenSvc.Refresh(ctx, device1.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "old rotated token cannot refresh")
	_, err = tokenSvc.Refresh(ctx, successor.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "rotated successor cannot refresh after revoke-all")
	_, err = tokenSvc.Refresh(ctx, device2.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "second device cannot refresh")

	// The bystander is unaffected.
	_, err = tokenSvc.Refresh(ctx, bystander.RefreshToken)
	require.NoError(t, err)
}
