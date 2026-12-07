package matchmake

// Database-backed acceptance tests for the matchmaking reliability
// requirements (checks A1-A8 from the task acceptance contract).
//
// These run against a real PostgreSQL instance (the same stack as production:
// sqlx + golang-migrate + PG LISTEN/NOTIFY). They self-skip when
// TENGEN_DB_PORT is not set so the pure unit tests in this package keep
// running without a database.
//
// Run:
//
//	TENGEN_DB_HOST=127.0.0.1 TENGEN_DB_PORT=54398 \
//	TENGEN_DB_USER=tengen TENGEN_DB_PASSWORD=tengen \
//	go test ./matchmake/ -run TestAcceptance -v -count=1

import (
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tengen-io/server/models"
	"github.com/tengen-io/server/pubsub"
	"github.com/tengen-io/server/repository"
	"golang.org/x/crypto/bcrypt"
)

var (
	accDB   *sqlx.DB
	accRepo *repository.Repository
	accPS   *pubsub.DbPubSub
	accSeq  int64
)

func accEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func TestMain(m *testing.M) {
	if os.Getenv("TENGEN_DB_PORT") == "" {
		// No database configured: DB acceptance tests skip themselves.
		os.Exit(m.Run())
	}
	if err := setupAcceptanceDB(); err != nil {
		log.Fatalf("acceptance database setup failed: %v", err)
	}
	os.Exit(m.Run())
}

func setupAcceptanceDB() error {
	port, err := strconv.Atoi(os.Getenv("TENGEN_DB_PORT"))
	if err != nil {
		return err
	}
	host := accEnv("TENGEN_DB_HOST", "127.0.0.1")
	user := accEnv("TENGEN_DB_USER", "tengen")
	pass := accEnv("TENGEN_DB_PASSWORD", "tengen")
	dbName := "tengen_acceptance"

	rootDSN := fmt.Sprintf("postgres://%s:%s@%s:%d/postgres?sslmode=disable", user, pass, host, port)
	root, err := sqlx.Connect("postgres", rootDSN)
	if err != nil {
		return err
	}
	if _, err := root.Exec("DROP DATABASE IF EXISTS " + dbName); err != nil {
		return err
	}
	if _, err := root.Exec("CREATE DATABASE " + dbName); err != nil {
		return err
	}
	if err := root.Close(); err != nil {
		return err
	}

	dsn := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable", user, pass, host, port, dbName)
	accDB, err = sqlx.Connect("postgres", dsn)
	if err != nil {
		return err
	}

	migrator, err := migrate.New("file://../db/migrations", dsn)
	if err != nil {
		return err
	}
	if err := migrator.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return err
	}
	if _, err := migrator.Close(); err != nil {
		return err
	}

	accPS = pubsub.NewDbPubSub(dsn)
	accPS.Start()
	accRepo = repository.NewRepository(accDB, accPS)

	return waitPubSubReady()
}

func accRequireDB(t *testing.T) {
	t.Helper()
	if accDB == nil {
		t.Skip("TENGEN_DB_PORT not set; skipping Postgres acceptance test")
	}
}

// accReset wipes all matchmaking state. Sequences are NOT restarted so user
// ids (and therefore pubsub subjects) stay unique across tests even though
// subscriber goroutines from earlier tests linger.
func accReset(t *testing.T) {
	t.Helper()
	_, err := accDB.Exec(`TRUNCATE TABLE
		matchmake_notifications, matchmaking_pairings, matchmake_requests,
		game_user, games, users, identities
		CASCADE`)
	require.NoError(t, err)
}

func accUser(t *testing.T, label string) models.User {
	t.Helper()
	n := atomic.AddInt64(&accSeq, 1)
	email := fmt.Sprintf("acc-%s-%d@tengen.io", label, n)
	name := fmt.Sprintf("Acc %s %d", label, n)
	hash, err := bcrypt.GenerateFromPassword([]byte("hunter2"), 4)
	require.NoError(t, err)
	identity, err := accRepo.CreateIdentity(email, hash, name)
	require.NoError(t, err)
	return identity.User
}

func accSubmit(t *testing.T, u models.User, rank, delta int) *models.MatchmakingRequest {
	t.Helper()
	req, created, err := accRepo.CreateMatchmakingRequest(u, rank, delta)
	require.NoError(t, err)
	require.True(t, created, "expected a newly created request for user %s", u.Id)
	return req
}

func accScan(p pool) {
	mm := newMatchmaker(p, time.Second)
	mm.runOnce()
}

func accQueueUsers(t *testing.T) map[string]bool {
	t.Helper()
	reqs, err := accRepo.GetMatchmakingRequests()
	require.NoError(t, err)
	out := make(map[string]bool)
	for _, r := range reqs {
		out[r.User.Id] = true
	}
	return out
}

func accGameIDsForUser(t *testing.T, userID string) []int64 {
	t.Helper()
	var ids []int64
	err := accDB.Select(&ids, `
		SELECT g.id FROM games g
		JOIN game_user gu ON gu.game_id = g.id
		WHERE gu.user_id = $1 ORDER BY g.id`, userID)
	require.NoError(t, err)
	return ids
}

func accPairingCount(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, accDB.Get(&n, `SELECT count(*) FROM matchmaking_pairings`))
	return n
}

func accNotificationRows(t *testing.T) []repository.MatchmakeNotification {
	t.Helper()
	var rows []repository.MatchmakeNotification
	require.NoError(t, accDB.Select(&rows, `
		SELECT id, pairing_id, user_id, event, payload, status, attempts, created_at, sent_at
		FROM matchmake_notifications ORDER BY id`))
	return rows
}

// eventCollector records pubsub events per user subject.
type eventCollector struct {
	ps     *pubsub.DbPubSub
	mu     sync.Mutex
	events map[string][]pubsub.Event
}

func newEventCollector(ps *pubsub.DbPubSub) *eventCollector {
	return &eventCollector{ps: ps, events: make(map[string][]pubsub.Event)}
}

func (c *eventCollector) subscribe(userID string) {
	ch := c.ps.Subscribe(pubsub.MkTopic(pubsub.TopicCategoryMatchmakeRequests, userID))
	go func() {
		for ev := range ch {
			c.mu.Lock()
			c.events[userID] = append(c.events[userID], ev)
			c.mu.Unlock()
		}
	}()
}

func (c *eventCollector) snapshot(userID string) []pubsub.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	src := c.events[userID]
	out := make([]pubsub.Event, len(src))
	copy(out, src)
	return out
}

func (c *eventCollector) waitCount(t *testing.T, userID string, want int, timeout time.Duration) []pubsub.Event {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := c.snapshot(userID); len(got) >= want {
			return got
		}
		time.Sleep(25 * time.Millisecond)
	}
	got := c.snapshot(userID)
	t.Fatalf("user %s: expected %d notification(s), got %d: %+v", userID, want, len(got), got)
	return got
}

func (c *eventCollector) assertNoEventsFor(t *testing.T, userID string, quiet time.Duration) {
	t.Helper()
	time.Sleep(quiet)
	assert.Empty(t, c.snapshot(userID), "user %s should not have received notifications", userID)
}

// assertEventCountStable waits quiet and asserts the observed notification
// count for a user stays at want (used after a follow-up scan that must not
// produce duplicate notifications).
func (c *eventCollector) assertEventCountStable(t *testing.T, userID string, want int, quiet time.Duration) {
	t.Helper()
	time.Sleep(quiet)
	assert.Len(t, c.snapshot(userID), want,
		"user %s notification count must stay at %d after another scan", userID, want)
}

func waitPubSubReady() error {
	c := newEventCollector(accPS)
	c.subscribe("probe-ready")
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		_ = accRepo.Publish(pubsub.TopicCategoryMatchmakeRequests, pubsub.Event{
			Subject: "probe-ready",
			Event:   "ping",
			Payload: map[string]interface{}{"ok": "1"},
		})
		time.Sleep(150 * time.Millisecond)
		if len(c.snapshot("probe-ready")) > 0 {
			return nil
		}
	}
	return errors.New("pg pubsub listener did not become ready")
}

// failingNotifier simulates a notification push failure after commit.
type failingNotifier struct {
	mu    sync.Mutex
	calls []string
}

func (f *failingNotifier) NotifyMatched(userID, gameID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, userID+":"+gameID)
	return errors.New("injected notification delivery failure")
}

func (f *failingNotifier) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// --- A1: duplicate submission returns the existing request -----------------

func TestAcceptance_A1_DuplicateSubmitReturnsExisting(t *testing.T) {
	accRequireDB(t)
	accReset(t)

	u := accUser(t, "a1")

	first, created1, err := accRepo.CreateMatchmakingRequest(u, repository.DefaultRank, 5)
	require.NoError(t, err)
	assert.True(t, created1)

	second, created2, err := accRepo.CreateMatchmakingRequest(u, repository.DefaultRank, 5)
	require.NoError(t, err)
	assert.False(t, created2, "second submit must return the existing request")
	assert.Equal(t, first.Id, second.Id)

	var rowCount int
	require.NoError(t, accDB.Get(&rowCount, `SELECT count(*) FROM matchmake_requests WHERE user_id = $1`, u.Id))
	assert.Equal(t, 1, rowCount)

	// Concurrent duplicate submissions all converge on the same row.
	const n = 16
	var wg sync.WaitGroup
	ids := make(chan string, n)
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, created, err := accRepo.CreateMatchmakingRequest(u, repository.DefaultRank, 5)
			if err != nil {
				errs <- err
				return
			}
			assert.False(t, created)
			ids <- req.Id
		}()
	}
	wg.Wait()
	close(ids)
	close(errs)
	for e := range errs {
		require.NoError(t, e)
	}
	for id := range ids {
		assert.Equal(t, first.Id, id)
	}
	require.NoError(t, accDB.Get(&rowCount, `SELECT count(*) FROM matchmake_requests WHERE user_id = $1`, u.Id))
	assert.Equal(t, 1, rowCount, "concurrent duplicates must not create extra rows")
}

// --- A2 + A8: normal pairing, full transaction and exactly-once notify ----

func TestAcceptance_A2_NormalPairingAndExactlyOnceNotification(t *testing.T) {
	accRequireDB(t)
	accReset(t)

	a := accUser(t, "a2a")
	b := accUser(t, "a2b")
	accSubmit(t, a, 10, 3) // rank 10
	accSubmit(t, b, 12, 3) // rank 12, delta 2 <= 3 both sides

	coll := newEventCollector(accPS)
	coll.subscribe(a.Id)
	coll.subscribe(b.Id)

	pool := NewDbPool(accRepo)
	accScan(pool)

	// Exactly one pairing and one game linking both players.
	assert.Equal(t, 1, accPairingCount(t))
	gamesA := accGameIDsForUser(t, a.Id)
	gamesB := accGameIDsForUser(t, b.Id)
	require.Len(t, gamesA, 1)
	require.Len(t, gamesB, 1)
	assert.Equal(t, gamesA[0], gamesB[0], "both players must be on the same game")

	game, err := accRepo.GetGameById(strconv.FormatInt(gamesA[0], 10))
	require.NoError(t, err)
	assert.Equal(t, models.GameStateNegotiation, game.State)
	edges, err := accRepo.GetUsersForGame(game.Id)
	require.NoError(t, err)
	assert.Len(t, edges, 2)

	// Queue is empty for the paired users.
	queue := accQueueUsers(t)
	assert.False(t, queue[a.Id])
	assert.False(t, queue[b.Id])

	// Outbox has two sent rows.
	notes := accNotificationRows(t)
	require.Len(t, notes, 2)
	for _, n := range notes {
		assert.Equal(t, "sent", n.Status)
	}

	// Both players received exactly one matching notification with the game id.
	evA := coll.waitCount(t, a.Id, 1, 5*time.Second)
	evB := coll.waitCount(t, b.Id, 1, 5*time.Second)
	require.Len(t, evA, 1)
	require.Len(t, evB, 1)
	assert.Equal(t, "matched", evA[0].Event)
	assert.Equal(t, game.Id, evA[0].Payload["game"])
	assert.Equal(t, game.Id, evB[0].Payload["game"])

	// A second scan must not re-pair or re-notify.
	accScan(pool)
	assert.Equal(t, 1, accPairingCount(t), "no new pairing on a follow-up scan")
	assert.Len(t, accGameIDsForUser(t, a.Id), 1)
	coll.assertEventCountStable(t, a.Id, 1, 400*time.Millisecond)
	coll.assertEventCountStable(t, b.Id, 1, 400*time.Millisecond)
}

// --- Rank delta boundary ----------------------------------------------------

func TestAcceptance_RankBoundary(t *testing.T) {
	accRequireDB(t)

	t.Run("difference exactly at boundary pairs (inclusive)", func(t *testing.T) {
		accReset(t)
		c := accUser(t, "bdry-in-a")
		d := accUser(t, "bdry-in-b")
		accSubmit(t, c, 10, 5) // |10-15| = 5 == delta both
		accSubmit(t, d, 15, 5)

		coll := newEventCollector(accPS)
		coll.subscribe(c.Id)
		coll.subscribe(d.Id)

		accScan(NewDbPool(accRepo))

		assert.Equal(t, 1, accPairingCount(t))
		assert.Len(t, accGameIDsForUser(t, c.Id), 1)
		assert.Len(t, accGameIDsForUser(t, d.Id), 1)
		coll.waitCount(t, c.Id, 1, 5*time.Second)
		coll.waitCount(t, d.Id, 1, 5*time.Second)
	})

	t.Run("difference beyond stricter delta does not pair", func(t *testing.T) {
		accReset(t)
		e := accUser(t, "bdry-out-a")
		f := accUser(t, "bdry-out-b")
		accSubmit(t, e, 10, 4) // delta 4
		accSubmit(t, f, 15, 5) // diff 5 > 4

		coll := newEventCollector(accPS)
		coll.subscribe(e.Id)
		coll.subscribe(f.Id)

		accScan(NewDbPool(accRepo))

		assert.Equal(t, 0, accPairingCount(t))
		assert.Empty(t, accGameIDsForUser(t, e.Id))
		assert.Empty(t, accGameIDsForUser(t, f.Id))
		queue := accQueueUsers(t)
		assert.True(t, queue[e.Id], "out-of-bound request stays queued")
		assert.True(t, queue[f.Id], "out-of-bound request stays queued")
		coll.assertNoEventsFor(t, e.Id, 600*time.Millisecond)
		coll.assertNoEventsFor(t, f.Id, 600*time.Millisecond)
	})
}

// --- A2 selection: closest opponent wins through the real scan --------------

func TestAcceptance_BestOpponentSelection(t *testing.T) {
	accRequireDB(t)
	accReset(t)

	g1 := accUser(t, "sel-1") // rank 10
	g2 := accUser(t, "sel-2") // rank 11 (closest to g1)
	g3 := accUser(t, "sel-3") // rank 15
	g4 := accUser(t, "sel-4") // rank 20
	accSubmit(t, g1, 10, 10)
	accSubmit(t, g2, 11, 10)
	accSubmit(t, g3, 15, 10)
	accSubmit(t, g4, 20, 10)

	accScan(NewDbPool(accRepo))

	assert.Equal(t, 2, accPairingCount(t))
	// g1 (rank10) must be paired with g2 (rank11, d=1), not g3/g4.
	g1Games := accGameIDsForUser(t, g1.Id)
	require.Len(t, g1Games, 1)
	partners, err := accRepo.GetUsersForGame(strconv.FormatInt(g1Games[0], 10))
	require.NoError(t, err)
	require.Len(t, partners, 2)
	partnerIDs := []string{partners[0].User.Id, partners[1].User.Id}
	assert.Contains(t, partnerIDs, g1.Id)
	assert.Contains(t, partnerIDs, g2.Id, "rank-10 player should match closest rank-11 opponent")
	assert.NotContains(t, partnerIDs, g3.Id)
	assert.NotContains(t, partnerIDs, g4.Id)
}

// --- A5: cancel removes the player from all future scans -------------------

func TestAcceptance_CancelExcludesFromScan(t *testing.T) {
	accRequireDB(t)
	accReset(t)

	x := accUser(t, "cancel-x")
	y := accUser(t, "cancel-y")
	reqX := accSubmit(t, x, 10, 10)
	accSubmit(t, y, 10, 10)

	coll := newEventCollector(accPS)
	coll.subscribe(x.Id)
	coll.subscribe(y.Id)

	// Cancel x before any scan.
	removed, found, err := accRepo.CancelMatchmakingRequestForUser(x.Id)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, reqX.Id, removed.Id)

	// Cancelling again is a safe no-op.
	_, found, err = accRepo.CancelMatchmakingRequestForUser(x.Id)
	require.NoError(t, err)
	assert.False(t, found)

	accScan(NewDbPool(accRepo))

	// x is never paired; y has no eligible partner left and stays queued.
	assert.Empty(t, accGameIDsForUser(t, x.Id))
	assert.Empty(t, accGameIDsForUser(t, y.Id))
	assert.Equal(t, 0, accPairingCount(t))
	queue := accQueueUsers(t)
	assert.False(t, queue[x.Id], "cancelled request must not remain in queue")
	assert.True(t, queue[y.Id])
	coll.assertNoEventsFor(t, x.Id, 600*time.Millisecond)
	coll.assertNoEventsFor(t, y.Id, 600*time.Millisecond)

	// x can submit again after cancelling and then match y. The original
	// per-user notification subscription is still active.
	reqX2 := accSubmit(t, x, 10, 10)
	assert.NotEqual(t, reqX.Id, reqX2.Id)
	accScan(NewDbPool(accRepo))

	assert.Equal(t, 1, accPairingCount(t))
	assert.Len(t, accGameIDsForUser(t, x.Id), 1)
	assert.Len(t, accGameIDsForUser(t, y.Id), 1)
	coll.waitCount(t, x.Id, 1, 5*time.Second)
	coll.waitCount(t, y.Id, 1, 5*time.Second)
}

// --- A3/A7: mid-transaction failure rolls back; retry succeeds exactly once -

func TestAcceptance_MidTransactionFailureRollsBackAndRetries(t *testing.T) {
	accRequireDB(t)
	accReset(t)

	p := accUser(t, "fail-p")
	q := accUser(t, "fail-q")
	reqP := accSubmit(t, p, 10, 10)
	reqQ := accSubmit(t, q, 11, 10)

	coll := newEventCollector(accPS)
	coll.subscribe(p.Id)
	coll.subscribe(q.Id)

	// Inject a failure at the DELETE step inside the pairing transaction.
	accInstallDeleteFailureTrigger(t)

	pool := NewDbPool(accRepo)
	err := pool.match(*reqP, *reqQ)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "injected delete failure")

	// Atomic rollback: no game/ledger/outbox, both requests still queued.
	assert.Equal(t, 0, accPairingCount(t))
	assert.Empty(t, accGameIDsForUser(t, p.Id))
	assert.Empty(t, accGameIDsForUser(t, q.Id))
	assert.Empty(t, accNotificationRows(t))
	queue := accQueueUsers(t)
	assert.True(t, queue[p.Id], "request P must survive rolled-back match")
	assert.True(t, queue[q.Id], "request Q must survive rolled-back match")
	coll.assertNoEventsFor(t, p.Id, 500*time.Millisecond)
	coll.assertNoEventsFor(t, q.Id, 500*time.Millisecond)

	// Remove the fault and retry via a full scan (the recovery path).
	accRemoveDeleteFailureTrigger(t)
	accScan(pool)

	assert.Equal(t, 1, accPairingCount(t), "retry must create exactly one pairing")
	gp := accGameIDsForUser(t, p.Id)
	gq := accGameIDsForUser(t, q.Id)
	require.Len(t, gp, 1)
	require.Len(t, gq, 1)
	assert.Equal(t, gp[0], gq[0])

	queue = accQueueUsers(t)
	assert.False(t, queue[p.Id])
	assert.False(t, queue[q.Id])

	notes := accNotificationRows(t)
	require.Len(t, notes, 2)
	for _, n := range notes {
		assert.Equal(t, "sent", n.Status)
	}
	coll.waitCount(t, p.Id, 1, 5*time.Second)
	coll.waitCount(t, q.Id, 1, 5*time.Second)

	// Another scan changes nothing and delivers nothing extra.
	accScan(pool)
	assert.Equal(t, 1, accPairingCount(t))
	coll.assertEventCountStable(t, p.Id, 1, 400*time.Millisecond)
	coll.assertEventCountStable(t, q.Id, 1, 400*time.Millisecond)
}

func accInstallDeleteFailureTrigger(t *testing.T) {
	t.Helper()
	_, err := accDB.Exec(`
		CREATE OR REPLACE FUNCTION acc_fail_mm_delete() RETURNS trigger AS $$
		BEGIN RAISE EXCEPTION 'injected delete failure'; END;
		$$ LANGUAGE plpgsql;`)
	require.NoError(t, err)
	_, err = accDB.Exec(`
		CREATE TRIGGER acc_block_mm_delete BEFORE DELETE ON matchmake_requests
		FOR EACH ROW EXECUTE FUNCTION acc_fail_mm_delete()`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = accDB.Exec(`DROP TRIGGER IF EXISTS acc_block_mm_delete ON matchmake_requests`)
		_, _ = accDB.Exec(`DROP FUNCTION IF EXISTS acc_fail_mm_delete()`)
	})
}

func accRemoveDeleteFailureTrigger(t *testing.T) {
	t.Helper()
	_, err := accDB.Exec(`DROP TRIGGER IF EXISTS acc_block_mm_delete ON matchmake_requests`)
	require.NoError(t, err)
	_, err = accDB.Exec(`DROP FUNCTION IF EXISTS acc_fail_mm_delete()`)
	require.NoError(t, err)
}

// --- A4: notification push failure after commit; game visible, no re-pair,
// outbox recovery delivers exactly once -------------------------------------

func TestAcceptance_NotificationFailureRecoversWithoutRepair(t *testing.T) {
	accRequireDB(t)
	accReset(t)

	m := accUser(t, "notif-m")
	n := accUser(t, "notif-n")
	accSubmit(t, m, 10, 10)
	accSubmit(t, n, 11, 10)

	coll := newEventCollector(accPS)
	coll.subscribe(m.Id)
	coll.subscribe(n.Id)

	bad := &failingNotifier{}
	badPool := NewDbPool(accRepo).WithNotifier(bad)

	// First scan: the pairing transaction commits, but every notification
	// push fails.
	accScan(badPool)

	assert.Equal(t, 1, accPairingCount(t))
	gm := accGameIDsForUser(t, m.Id)
	gn := accGameIDsForUser(t, n.Id)
	require.Len(t, gm, 1)
	require.Len(t, gn, 1)
	assert.Equal(t, gm[0], gn[0])

	// The committed game is queryable by both players.
	game, err := accRepo.GetGameById(strconv.FormatInt(gm[0], 10))
	require.NoError(t, err)
	edges, err := accRepo.GetUsersForGame(game.Id)
	require.NoError(t, err)
	assert.Len(t, edges, 2)

	// Requests are gone: a later scan cannot re-pair.
	queue := accQueueUsers(t)
	assert.False(t, queue[m.Id])
	assert.False(t, queue[n.Id])

	notes := accNotificationRows(t)
	require.Len(t, notes, 2)
	for _, note := range notes {
		assert.Equal(t, "pending", note.Status, "failed deliveries stay pending")
		assert.True(t, note.Attempts >= 1, "attempt counter should be incremented")
	}
	assert.True(t, bad.callCount() > 0, "failing notifier should have been invoked")
	coll.assertNoEventsFor(t, m.Id, 400*time.Millisecond)
	coll.assertNoEventsFor(t, n.Id, 400*time.Millisecond)

	// A follow-up scan with a working notifier only sweeps the outbox: no
	// new pairing is created, and both players get exactly one notification.
	goodPool := NewDbPool(accRepo)
	accScan(goodPool)

	assert.Equal(t, 1, accPairingCount(t), "notification recovery must not create a second pairing")
	assert.Len(t, accGameIDsForUser(t, m.Id), 1)
	assert.Len(t, accGameIDsForUser(t, n.Id), 1)

	notes = accNotificationRows(t)
	require.Len(t, notes, 2)
	for _, note := range notes {
		assert.Equal(t, "sent", note.Status)
	}
	evM := coll.waitCount(t, m.Id, 1, 5*time.Second)
	evN := coll.waitCount(t, n.Id, 1, 5*time.Second)
	require.Len(t, evM, 1)
	require.Len(t, evN, 1)
	assert.Equal(t, game.Id, evM[0].Payload["game"])
	assert.Equal(t, game.Id, evN[0].Payload["game"])
}

// --- A6: concurrent scans + concurrent submits never double-pair ------------

func TestAcceptance_ConcurrentScansAndSubmits(t *testing.T) {
	accRequireDB(t)
	accReset(t)

	const users = 20
	userList := make([]models.User, users)
	for i := 0; i < users; i++ {
		userList[i] = accUser(t, fmt.Sprintf("conc-%d", i))
	}

	coll := newEventCollector(accPS)
	for _, u := range userList {
		coll.subscribe(u.Id)
	}

	// Submit all requests concurrently (overlapping with the first scans).
	var submitWG sync.WaitGroup
	for _, u := range userList {
		submitWG.Add(1)
		go func(u models.User) {
			defer submitWG.Done()
			_, _, err := accRepo.CreateMatchmakingRequest(u, 10, 100)
			assert.NoError(t, err)
		}(u)
	}

	// Hammer the scanner from multiple goroutines while submissions land.
	var scanWG sync.WaitGroup
	for w := 0; w < 8; w++ {
		scanWG.Add(1)
		go func() {
			defer scanWG.Done()
			for round := 0; round < 3; round++ {
				accScan(NewDbPool(accRepo))
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	submitWG.Wait()
	scanWG.Wait()

	// Drain any leftovers with one final sequential scan (the next round).
	accScan(NewDbPool(accRepo))

	// Every user ends in exactly one game; exactly users/2 pairings.
	assert.Equal(t, users/2, accPairingCount(t))
	for _, u := range userList {
		games := accGameIDsForUser(t, u.Id)
		assert.Len(t, games, 1, "user %s should be in exactly one game, got %d", u.Id, len(games))
	}
	assert.Empty(t, accQueueUsers(t))

	// Each player received exactly one notification.
	for _, u := range userList {
		evs := coll.waitCount(t, u.Id, 1, 8*time.Second)
		assert.Len(t, evs, 1, "user %s should receive exactly one notification", u.Id)
	}

	// No duplicate game_user edges beyond one per user/game is implied by
	// the per-user game count; verify total player edges equals users.
	var edgeCount int
	require.NoError(t, accDB.Get(&edgeCount, `SELECT count(*) FROM game_user`))
	assert.Equal(t, users, edgeCount)
}

// --- A6 variant: concurrent duplicate submits against an active queue --------

func TestAcceptance_ConcurrentDuplicateSubmits(t *testing.T) {
	accRequireDB(t)
	accReset(t)

	u := accUser(t, "conc-dup")
	const n = 32
	var wg sync.WaitGroup
	ids := make(chan string, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _, err := accRepo.CreateMatchmakingRequest(u, 10, 5)
			if assert.NoError(t, err) {
				ids <- req.Id
			}
		}()
	}
	wg.Wait()
	close(ids)

	first := ""
	for id := range ids {
		if first == "" {
			first = id
		}
		assert.Equal(t, first, id)
	}
	var count int
	require.NoError(t, accDB.Get(&count, `SELECT count(*) FROM matchmake_requests WHERE user_id = $1`, u.Id))
	assert.Equal(t, 1, count)

	// The single request can still be matched once.
	v := accUser(t, "conc-dup-opp")
	accSubmit(t, v, 10, 5)
	coll := newEventCollector(accPS)
	coll.subscribe(u.Id)
	coll.subscribe(v.Id)
	accScan(NewDbPool(accRepo))
	assert.Equal(t, 1, accPairingCount(t))
	coll.waitCount(t, u.Id, 1, 5*time.Second)
	coll.waitCount(t, v.Id, 1, 5*time.Second)
}
