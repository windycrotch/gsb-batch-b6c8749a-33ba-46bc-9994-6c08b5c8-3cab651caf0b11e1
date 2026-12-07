package services_test

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/dto"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/models"
	"github.com/tldr-it-stepankutaj/openvpn-mng/internal/services"
	"github.com/tldr-it-stepankutaj/openvpn-mng/test/testutil"
)

func TestVpnSessionService_Create(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	t.Run("successfully creates session", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		connectedAt := time.Now()

		req := &dto.CreateVpnSessionRequest{
			UserID:      user.ID,
			VpnIP:       "10.8.0.100",
			ClientIP:    "203.0.113.50",
			ConnectedAt: connectedAt,
		}

		session, err := service.Create(req)
		require.NoError(t, err)
		assert.NotEqual(t, uuid.Nil, session.ID)
		assert.Equal(t, user.ID, session.UserID)
		assert.Equal(t, "10.8.0.100", session.VpnIP)
		assert.Equal(t, "203.0.113.50", session.ClientIP)
		assert.Nil(t, session.DisconnectedAt)
	})
}

func TestVpnSessionService_GetByID(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	t.Run("successfully gets session", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		testSession := testutil.CreateTestVpnSession(t, user.ID)

		session, err := service.GetByID(testSession.ID)
		require.NoError(t, err)
		assert.Equal(t, testSession.ID, session.ID)
	})

	t.Run("returns error for non-existent session", func(t *testing.T) {
		_, err := service.GetByID(uuid.New())
		assert.Error(t, err)
		assert.Equal(t, services.ErrSessionNotFound, err)
	})
}

func TestVpnSessionService_Disconnect(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	t.Run("successfully disconnects session", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		connectedAt := time.Now().Add(-time.Hour)
		testSession := testutil.CreateTestVpnSessionWithState(t, user.ID, "10.8.0.100", "203.0.113.50", connectedAt, nil)
		disconnectedAt := time.Now()
		disconnectReason := models.DisconnectReasonUserRequest

		req := &dto.UpdateVpnSessionRequest{
			DisconnectedAt:   disconnectedAt,
			BytesReceived:    1024000,
			BytesSent:        512000,
			DisconnectReason: &disconnectReason,
		}

		session, err := service.Disconnect(testSession.ID, req)
		require.NoError(t, err)
		assert.NotNil(t, session.DisconnectedAt)
		assert.Equal(t, int64(1024000), session.BytesReceived)
		assert.Equal(t, int64(512000), session.BytesSent)
		assert.Equal(t, models.DisconnectReasonUserRequest, *session.DisconnectReason)
	})

	t.Run("returns error for non-existent session", func(t *testing.T) {
		req := &dto.UpdateVpnSessionRequest{
			DisconnectedAt: time.Now(),
		}

		_, err := service.Disconnect(uuid.New(), req)
		assert.Error(t, err)
	})
}

func TestVpnSessionService_CreateReconnect(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	t.Run("reuses active session on reconnect", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		firstConnectedAt := time.Now().Add(-10 * time.Minute)

		first, err := service.Create(&dto.CreateVpnSessionRequest{
			UserID:      user.ID,
			VpnIP:       "10.8.0.100",
			ClientIP:    "203.0.113.50",
			ConnectedAt: firstConnectedAt,
		})
		require.NoError(t, err)

		second, err := service.Create(&dto.CreateVpnSessionRequest{
			UserID:      user.ID,
			VpnIP:       "10.8.0.101",
			ClientIP:    "203.0.113.99",
			ConnectedAt: time.Now(),
		})
		require.NoError(t, err)

		assert.Equal(t, first.ID, second.ID, "reconnect must reuse the same session")
		assert.True(t, firstConnectedAt.Equal(second.ConnectedAt), "connection time is preserved")
		assert.Equal(t, "10.8.0.100", second.VpnIP, "reconnect must not rewrite the original session")

		// Only one row exists, and it is the active one.
		var count int64
		require.NoError(t, db.Model(&models.VpnSession{}).Where("user_id = ?", user.ID).Count(&count).Error)
		assert.Equal(t, int64(1), count)
	})

	t.Run("creates a new session after disconnect", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)

		first, err := service.Create(&dto.CreateVpnSessionRequest{
			UserID:      user.ID,
			VpnIP:       "10.8.0.200",
			ConnectedAt: time.Now().Add(-time.Hour),
		})
		require.NoError(t, err)

		_, err = service.Disconnect(first.ID, &dto.UpdateVpnSessionRequest{
			DisconnectedAt: time.Now().Add(-30 * time.Minute),
			BytesReceived:  1000,
			BytesSent:      500,
		})
		require.NoError(t, err)

		second, err := service.Create(&dto.CreateVpnSessionRequest{
			UserID:      user.ID,
			VpnIP:       "10.8.0.201",
			ConnectedAt: time.Now(),
		})
		require.NoError(t, err)

		assert.NotEqual(t, first.ID, second.ID, "a new connection must create a new session")
		assert.Nil(t, second.DisconnectedAt)

		// History is preserved: two sessions, one active.
		var count int64
		require.NoError(t, db.Model(&models.VpnSession{}).Where("user_id = ?", user.ID).Count(&count).Error)
		assert.Equal(t, int64(2), count)
	})
}

func TestVpnSessionService_DisconnectIdempotent(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	newRequest := func(disconnectedAt time.Time, received, sent int64, reason models.DisconnectReason) *dto.UpdateVpnSessionRequest {
		r := reason
		return &dto.UpdateVpnSessionRequest{
			DisconnectedAt:   disconnectedAt,
			BytesReceived:    received,
			BytesSent:        sent,
			DisconnectReason: &r,
		}
	}

	t.Run("repeated disconnect leaves finished session untouched", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		connectedAt := time.Now().Add(-time.Hour)
		session := testutil.CreateTestVpnSessionWithState(t, user.ID, "10.8.0.100", "203.0.113.50", connectedAt, nil)

		firstDisconnect := time.Now().Add(-30 * time.Minute)
		reason := models.DisconnectReasonUserRequest
		first, err := service.Disconnect(session.ID, newRequest(firstDisconnect, 1000, 500, reason))
		require.NoError(t, err)
		require.NotNil(t, first.DisconnectedAt)
		assert.Equal(t, firstDisconnect.UTC(), first.DisconnectedAt.UTC())

		// Duplicate / late callback with different values.
		second, err := service.Disconnect(session.ID, newRequest(time.Now(), 999999, 888888, models.DisconnectReasonAdminAction))
		require.NoError(t, err)

		assert.Equal(t, first.DisconnectedAt.UTC(), second.DisconnectedAt.UTC(), "disconnect time must not change")
		assert.Equal(t, int64(1000), second.BytesReceived, "traffic must not change")
		assert.Equal(t, int64(500), second.BytesSent, "traffic must not change")
		assert.Equal(t, models.DisconnectReasonUserRequest, *second.DisconnectReason, "reason must not change")
	})

	t.Run("disconnect time is clamped to connection time", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		connectedAt := time.Now().Add(-time.Hour)
		session := testutil.CreateTestVpnSessionWithState(t, user.ID, "10.8.0.101", "203.0.113.50", connectedAt, nil)

		lateReq := &dto.UpdateVpnSessionRequest{
			DisconnectedAt: time.Now().Add(-2 * time.Hour),
			BytesReceived:  100,
			BytesSent:      50,
		}

		result, err := service.Disconnect(session.ID, lateReq)
		require.NoError(t, err)
		require.NotNil(t, result.DisconnectedAt)
		assert.False(t, result.DisconnectedAt.Before(result.ConnectedAt), "disconnect time must not precede connection time")
		assert.Equal(t, connectedAt.UTC(), result.DisconnectedAt.UTC())
	})
}

func TestVpnSessionService_ActiveSessionsUnique(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	user := testutil.CreateTestRegularUser(t)
	first, err := service.Create(&dto.CreateVpnSessionRequest{
		UserID:      user.ID,
		VpnIP:       "10.8.0.100",
		ConnectedAt: time.Now(),
	})
	require.NoError(t, err)

	other, err := service.Create(&dto.CreateVpnSessionRequest{
		UserID:      user.ID,
		VpnIP:       "10.8.0.101",
		ConnectedAt: time.Now(),
	})
	require.NoError(t, err)
	assert.Equal(t, first.ID, other.ID)

	active, err := service.GetActiveSessions()
	require.NoError(t, err)
	var userActive int
	for _, s := range active {
		if s.UserID == user.ID {
			userActive++
		}
	}
	assert.Equal(t, 1, userActive, "active session list must contain the user exactly once")

	stats, err := service.GetUsageStats()
	require.NoError(t, err)
	assert.Equal(t, int64(1), stats.ActiveSessions)
	assert.Equal(t, int64(1), stats.TotalSessions)
}

func TestVpnSessionService_UserUsageStatsCountsReconnectOnce(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	user := testutil.CreateTestRegularUser(t)
	first, err := service.Create(&dto.CreateVpnSessionRequest{
		UserID:      user.ID,
		VpnIP:       "10.8.0.100",
		ConnectedAt: time.Now().Add(-2 * time.Hour),
	})
	require.NoError(t, err)

	// Reconnects within the same connection must not add a session.
	for i := 0; i < 3; i++ {
		_, err := service.Create(&dto.CreateVpnSessionRequest{
			UserID:      user.ID,
			VpnIP:       "10.8.0.100",
			ConnectedAt: time.Now().Add(-1 * time.Hour),
		})
		require.NoError(t, err)
	}

	// Proper disconnect, then a genuinely new connection.
	_, err = service.Disconnect(first.ID, &dto.UpdateVpnSessionRequest{
		DisconnectedAt: time.Now().Add(-30 * time.Minute),
		BytesReceived:  2048,
		BytesSent:      1024,
	})
	require.NoError(t, err)

	_, err = service.Create(&dto.CreateVpnSessionRequest{
		UserID:      user.ID,
		VpnIP:       "10.8.0.100",
		ConnectedAt: time.Now(),
	})
	require.NoError(t, err)

	stats, total, err := service.GetUserUsageStats(1, 20)
	require.NoError(t, err)
	require.Equal(t, int64(1), total, "one user has sessions")

	var found bool
	for _, s := range stats {
		if s.UserID == user.ID {
			found = true
			assert.Equal(t, int64(2), s.TotalSessions, "reconnects must not be counted as extra sessions")
		}
	}
	assert.True(t, found)
}

func TestVpnSessionService_CreateConcurrent(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	t.Run("concurrent creates yield a single active session", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		connectedAt := time.Now()

		const goroutines = 10
		var wg sync.WaitGroup
		wg.Add(goroutines)

		results := make(chan *models.VpnSession, goroutines)
		errs := make(chan error, goroutines)
		start := make(chan struct{})

		for i := 0; i < goroutines; i++ {
			go func() {
				defer wg.Done()
				<-start
				session, err := service.Create(&dto.CreateVpnSessionRequest{
					UserID:      user.ID,
					VpnIP:       "10.8.0.100",
					ClientIP:    "203.0.113.50",
					ConnectedAt: connectedAt,
				})
				if err != nil {
					errs <- err
					return
				}
				results <- session
			}()
		}
		close(start)
		wg.Wait()
		close(results)
		close(errs)

		for err := range errs {
			require.NoError(t, err)
		}

		var sessionIDs []uuid.UUID
		for session := range results {
			sessionIDs = append(sessionIDs, session.ID)
		}
		require.Len(t, sessionIDs, goroutines)

		// All callers must observe the same session.
		for _, id := range sessionIDs {
			assert.Equal(t, sessionIDs[0], id, "concurrent creates must all return the same session")
		}

		// Exactly one active row exists for this user.
		var count int64
		require.NoError(t, db.Model(&models.VpnSession{}).
			Where("user_id = ? AND disconnected_at IS NULL", user.ID).
			Count(&count).Error)
		assert.Equal(t, int64(1), count, "only one active session may exist for a user")
	})

	t.Run("concurrent duplicates disconnect idempotently", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		session, err := service.Create(&dto.CreateVpnSessionRequest{
			UserID:      user.ID,
			VpnIP:       "10.8.0.200",
			ConnectedAt: time.Now().Add(-time.Hour),
		})
		require.NoError(t, err)

		const goroutines = 10
		var wg sync.WaitGroup
		wg.Add(goroutines)
		start := make(chan struct{})

		disconnectedAt := time.Now()
		for i := 0; i < goroutines; i++ {
			go func() {
				defer wg.Done()
				<-start
				_, err := service.Disconnect(session.ID, &dto.UpdateVpnSessionRequest{
					DisconnectedAt: disconnectedAt,
					BytesReceived:  1000,
					BytesSent:      500,
				})
				assert.NoError(t, err)
			}()
		}
		close(start)
		wg.Wait()

		final, err := service.GetByID(session.ID)
		require.NoError(t, err)
		require.NotNil(t, final.DisconnectedAt)
		assert.Equal(t, disconnectedAt.UTC(), final.DisconnectedAt.UTC())
		assert.Equal(t, int64(1000), final.BytesReceived)
		assert.Equal(t, int64(500), final.BytesSent)
	})
}

func TestVpnSessionService_List(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	// Create test sessions
	user1 := testutil.CreateTestRegularUser(t)
	user2 := testutil.CreateTestRegularUser(t)
	testutil.CreateTestVpnSession(t, user1.ID)
	// Historical (finished) session for user1; it does not claim the active slot.
	testutil.CreateTestVpnSessionWithState(t,
		user1.ID, "10.8.0.100", "203.0.113.50",
		time.Now().Add(-2*time.Hour), testutil.TimePtr(time.Now().Add(-time.Hour)))
	testutil.CreateTestVpnSession(t, user2.ID)

	t.Run("lists all sessions", func(t *testing.T) {
		filter := &dto.VpnSessionFilter{
			Page:     1,
			PageSize: 100,
		}

		sessions, total, err := service.List(filter)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, total, int64(3))
		assert.GreaterOrEqual(t, len(sessions), 3)
	})

	t.Run("filters by user ID", func(t *testing.T) {
		filter := &dto.VpnSessionFilter{
			UserID:   &user1.ID,
			Page:     1,
			PageSize: 100,
		}

		sessions, total, err := service.List(filter)
		require.NoError(t, err)
		assert.Equal(t, int64(2), total)
		assert.Equal(t, 2, len(sessions))
		for _, session := range sessions {
			assert.Equal(t, user1.ID, session.UserID)
		}
	})

	t.Run("filters active sessions", func(t *testing.T) {
		isActive := true
		filter := &dto.VpnSessionFilter{
			IsActive: &isActive,
			Page:     1,
			PageSize: 100,
		}

		sessions, _, err := service.List(filter)
		require.NoError(t, err)
		for _, session := range sessions {
			assert.Nil(t, session.DisconnectedAt)
		}
	})

	t.Run("pagination works", func(t *testing.T) {
		filter := &dto.VpnSessionFilter{
			Page:     1,
			PageSize: 2,
		}

		sessions, _, err := service.List(filter)
		require.NoError(t, err)
		assert.LessOrEqual(t, len(sessions), 2)
	})
}

func TestVpnSessionService_GetActiveSessions(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	t.Run("returns only active sessions", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)

		// Create active session
		activeSession := testutil.CreateTestVpnSession(t, user.ID)

		// Create disconnected session
		testutil.CreateTestVpnSessionWithState(t,
			user.ID, "10.8.0.100", "203.0.113.50",
			time.Now().Add(-2*time.Hour), testutil.TimePtr(time.Now().Add(-time.Hour)))

		sessions, err := service.GetActiveSessions()
		require.NoError(t, err)

		// Check that only active session is returned
		var found bool
		for _, s := range sessions {
			if s.ID == activeSession.ID {
				found = true
			}
			assert.Nil(t, s.DisconnectedAt)
		}
		assert.True(t, found)
	})
}

func TestVpnSessionService_GetActiveSessionByUserID(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	t.Run("returns active session for user", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		activeSession := testutil.CreateTestVpnSession(t, user.ID)

		session, err := service.GetActiveSessionByUserID(user.ID)
		require.NoError(t, err)
		assert.Equal(t, activeSession.ID, session.ID)
	})

	t.Run("returns error when no active session", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)

		// Create disconnected session
		testutil.CreateTestVpnSessionWithState(t,
			user.ID, "10.8.0.100", "203.0.113.50",
			time.Now().Add(-2*time.Hour), testutil.TimePtr(time.Now().Add(-time.Hour)))

		_, err := service.GetActiveSessionByUserID(user.ID)
		assert.Error(t, err)
		assert.Equal(t, services.ErrSessionNotFound, err)
	})
}

func TestVpnSessionService_GetUsageStats(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnSessionService()

	t.Run("returns usage stats", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)

		// Create sessions with traffic data. The first is a finished
		// historical session, the second is the user's active one.
		session1 := testutil.CreateTestVpnSessionWithState(t,
			user.ID, "10.8.0.100", "203.0.113.50",
			time.Now().Add(-2*time.Hour), testutil.TimePtr(time.Now().Add(-time.Hour)))
		testutil.TestDB.Model(session1).Updates(map[string]interface{}{
			"bytes_received": 1024,
			"bytes_sent":     512,
		})

		session2 := testutil.CreateTestVpnSession(t, user.ID)
		testutil.TestDB.Model(session2).Updates(map[string]interface{}{
			"bytes_received": 2048,
			"bytes_sent":     1024,
		})

		stats, err := service.GetUsageStats()
		require.NoError(t, err)
		assert.GreaterOrEqual(t, stats.TotalSessions, int64(2))
		assert.Equal(t, int64(1), stats.ActiveSessions, "one user has an active session")
		assert.GreaterOrEqual(t, stats.TotalBytesReceived, int64(3072))
		assert.GreaterOrEqual(t, stats.TotalBytesSent, int64(1536))
	})
}

func TestVpnTrafficStatsService_Create(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnTrafficStatsService()

	t.Run("successfully creates traffic stats", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		session := testutil.CreateTestVpnSession(t, user.ID)

		req := &dto.CreateVpnTrafficStatsRequest{
			SessionID:          session.ID,
			Timestamp:          time.Now(),
			BytesReceivedDelta: 1024,
			BytesSentDelta:     512,
		}

		stats, err := service.Create(req)
		require.NoError(t, err)
		assert.NotEqual(t, uuid.Nil, stats.ID)
		assert.Equal(t, session.ID, stats.SessionID)
		assert.Equal(t, int64(1024), stats.BytesReceivedDelta)
		assert.Equal(t, int64(512), stats.BytesSentDelta)
	})
}

func TestVpnTrafficStatsService_List(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnTrafficStatsService()

	// Create test data
	user := testutil.CreateTestRegularUser(t)
	session := testutil.CreateTestVpnSession(t, user.ID)

	for i := 0; i < 3; i++ {
		stats := &models.VpnTrafficStats{
			SessionID:          session.ID,
			Timestamp:          time.Now(),
			BytesReceivedDelta: int64(i * 1024),
			BytesSentDelta:     int64(i * 512),
		}
		testutil.TestDB.Create(stats)
	}

	t.Run("lists all stats", func(t *testing.T) {
		filter := &dto.VpnTrafficStatsFilter{
			Page:     1,
			PageSize: 100,
		}

		stats, total, err := service.List(filter)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, total, int64(3))
		assert.GreaterOrEqual(t, len(stats), 3)
	})

	t.Run("filters by session ID", func(t *testing.T) {
		filter := &dto.VpnTrafficStatsFilter{
			SessionID: &session.ID,
			Page:      1,
			PageSize:  100,
		}

		stats, _, err := service.List(filter)
		require.NoError(t, err)
		for _, s := range stats {
			assert.Equal(t, session.ID, s.SessionID)
		}
	})
}

func TestVpnTrafficStatsService_GetBySessionID(t *testing.T) {
	db := testutil.SetupTestDB(t)
	defer testutil.CleanupTestDB(t, db)

	service := services.NewVpnTrafficStatsService()

	t.Run("returns stats for session", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		session := testutil.CreateTestVpnSession(t, user.ID)

		// Create stats for this session
		for i := 0; i < 3; i++ {
			stats := &models.VpnTrafficStats{
				SessionID:          session.ID,
				Timestamp:          time.Now(),
				BytesReceivedDelta: int64(i * 1024),
				BytesSentDelta:     int64(i * 512),
			}
			testutil.TestDB.Create(stats)
		}

		stats, total, err := service.GetBySessionID(session.ID, 1, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(3), total)
		assert.Equal(t, 3, len(stats))
	})

	t.Run("returns empty for session without stats", func(t *testing.T) {
		user := testutil.CreateTestRegularUser(t)
		session := testutil.CreateTestVpnSession(t, user.ID)

		stats, total, err := service.GetBySessionID(session.ID, 1, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(0), total)
		assert.Equal(t, 0, len(stats))
	})
}

func TestCalculateTotalPages(t *testing.T) {
	testCases := []struct {
		name     string
		total    int64
		pageSize int
		expected int
	}{
		{"exact division", 100, 10, 10},
		{"with remainder", 105, 10, 11},
		{"less than page size", 5, 10, 1},
		{"zero items", 0, 10, 0},
		{"default page size for zero", 100, 0, 5},      // defaults to 20
		{"default page size for negative", 100, -1, 5}, // defaults to 20
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := services.CalculateTotalPages(tc.total, tc.pageSize)
			assert.Equal(t, tc.expected, result)
		})
	}
}
