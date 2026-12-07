package token

// rotation_boundary_clock_test.go is a white-box (package token) test that
// pins the grace-period boundary exactly. The black-box margin tests in
// rotation_hardening_test.go exercise the same decision through Refresh with
// real time and generous offsets; here a controlled clock makes the
// `<= refreshReuseLeeway` branch deterministic at the nanosecond edge.

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/qf-studio/auth-service/internal/audit"
	"github.com/qf-studio/auth-service/internal/config"
)

type rhFakeClock struct{ t time.Time }

func (c *rhFakeClock) now() time.Time { return c.t }

func newClockBoundaryService(t *testing.T, clk *rhFakeClock) (*Service, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	cfg := config.JWTConfig{
		Algorithm:       "ES256",
		AccessTokenTTL:  15 * time.Minute,
		RefreshTokenTTL: 7 * 24 * time.Hour,
		SystemSecrets:   []string{"test-secret-1"},
	}
	svc, err := NewServiceFromKey(cfg, config.OIDCConfig{IssuerURL: "https://auth.test.invalid", IDTokenTTL: time.Hour},
		priv, rc, zap.NewNop(), audit.NopLogger{})
	require.NoError(t, err)
	svc.clock = clk.now
	return svc, mr
}

func TestCheckRefreshReuse_LeewayBoundaryIsInclusive(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, time.December, 8, 12, 0, 0, 0, time.UTC)
	clk := &rhFakeClock{t: base}
	svc, mr := newClockBoundaryService(t, clk)

	const keyEncoded = "boundary-key"
	const subject = "user-boundary-exact"
	tombstone, err := json.Marshal(usedRefreshRecord{Subject: subject, UsedAt: base.UnixNano()})
	require.NoError(t, err)
	require.NoError(t, mr.Set(refreshUsedKeyPrefix+keyEncoded, string(tombstone)))

	// Exactly at the leeway: the inclusive `<=` treats it as a client retry.
	clk.t = base.Add(refreshReuseLeeway)
	err = svc.checkRefreshReuse(ctx, keyEncoded)
	require.ErrorIs(t, err, errRefreshReused)
	assert.False(t, mr.Exists(refreshEpochKeyPrefix+subject),
		"a duplicate exactly at the boundary must not revoke the subject's sessions")

	// One nanosecond beyond the leeway: theft response -> revoke-all.
	clk.t = base.Add(refreshReuseLeeway + time.Nanosecond)
	err = svc.checkRefreshReuse(ctx, keyEncoded)
	require.ErrorIs(t, err, errRefreshReused)
	assert.True(t, mr.Exists(refreshEpochKeyPrefix+subject),
		"a replay beyond the boundary triggers the full-subject revocation")

	epochRaw, err := mr.Get(refreshEpochKeyPrefix + subject)
	require.NoError(t, err)
	assert.Equal(t, strconv.FormatInt(clk.t.UnixNano(), 10), epochRaw,
		"the revocation epoch is stamped from the injected clock")
}
