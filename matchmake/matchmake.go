package matchmake

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/tengen-io/server/db"
	"github.com/tengen-io/server/models"
	"github.com/tengen-io/server/pubsub"
	"github.com/tengen-io/server/repository"
)

// pool is the queue/matching surface the scheduler depends on. The DB-backed
// DbPool implements it; tests supply an in-memory implementation.
type pool interface {
	requests() ([]models.MatchmakingRequest, error)
	match(models.MatchmakingRequest, models.MatchmakingRequest) error
}

// pendingDispatcher is implemented by pools that can deliver notifications
// left in the durable outbox after a failed/skipped delivery.
type pendingDispatcher interface {
	DispatchPendingNotifications() (int, error)
}

// Notifier delivers a "matched" notification for one player. The default
// implementation goes through PostgreSQL NOTIFY (the same channel the
// GraphQL subscription listens on). Tests inject a failing/counting fake.
type Notifier interface {
	NotifyMatched(userID, gameID string) error
}

// PGNotifier publishes the match event over the PostgreSQL pub/sub channel.
type PGNotifier struct {
	repo *repository.Repository
}

func (n PGNotifier) NotifyMatched(userID, gameID string) error {
	return n.repo.Publish(pubsub.TopicCategoryMatchmakeRequests, pubsub.Event{
		Subject: userID,
		Event:   "matched",
		Payload: map[string]interface{}{
			"game": gameID,
		},
	})
}

// DbPool is the production pool backed by PostgreSQL.
type DbPool struct {
	repo     *repository.Repository
	notifier Notifier
}

// NewDbPool wires a DB repository and the default PG NOTIFY notifier.
func NewDbPool(repo *repository.Repository) DbPool {
	return DbPool{repo: repo, notifier: PGNotifier{repo: repo}}
}

// WithNotifier returns a copy of the pool using the supplied notifier.
// Intended for tests and fault injection.
func (p DbPool) WithNotifier(n Notifier) DbPool {
	p.notifier = n
	return p
}

func (p DbPool) requests() ([]models.MatchmakingRequest, error) {
	return p.repo.GetMatchmakingRequests()
}

// match commits one pair atomically: lock the two queue rows, re-validate the
// rank bounds on the fresh rows, create the game and its two player edges,
// delete both requests, write the pairing ledger and the two notification
// outbox rows. Every statement runs in one transaction, so any failure
// rolls the whole pair back to the pre-match state (no game without queue
// deletion, no deletion without a game).
//
// The notifications are delivered only after the transaction commits; a
// delivery failure leaves the outbox rows pending for
// DispatchPendingNotifications and never causes the pair to be redone
// because the queue rows are already gone.
func (p DbPool) match(i models.MatchmakingRequest, j models.MatchmakingRequest) error {
	log.Printf("match candidate: request %s (user %s rank %d delta %d) <-> request %s (user %s rank %d delta %d)",
		i.Id, i.User.Id, i.Rank, i.Delta, j.Id, j.User.Id, j.Rank, j.Delta)

	var gameID string
	err := p.repo.WithTx(func(r *repository.Repository) error {
		locked, err := r.LockMatchmakingRequestsForPair(i.Id, j.Id)
		if err != nil {
			return err
		}

		// The lock query returns the rows ordered by id; re-validate against
		// the current contents rather than the stale scan snapshot.
		a, b := locked[0], locked[1]
		if !RankCompatible(a, b) {
			// The snapshot decision is no longer valid (ranks are immutable
			// today, but keep the guard for correctness). Roll back and let
			// a later scan replan.
			return ErrPairIncompatible
		}

		users := []models.User{
			{NodeFields: models.NodeFields{Id: a.User.Id}},
			{NodeFields: models.NodeFields{Id: b.User.Id}},
		}

		game, err := r.CreateGame(models.GameTypeStandard, 19, models.GameStateNegotiation, users)
		if err != nil {
			return err
		}
		gameID = game.Id

		if err := r.DeleteMatchmakingRequest(a); err != nil {
			return err
		}
		if err := r.DeleteMatchmakingRequest(b); err != nil {
			return err
		}

		gameIDInt, err := strconv.ParseInt(game.Id, 10, 64)
		if err != nil {
			return err
		}
		pairing, err := r.CreateMatchmakingPairing(gameIDInt, a, b)
		if err != nil {
			return err
		}

		if err := r.EnqueueMatchmakeNotifications(pairing, game.Id); err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		if errors.Is(err, repository.ErrMatchmakingRequestMissing) {
			// A concurrent scan, cancel or duplicate workflow already removed
			// one of the rows. This pair is obsolete; treat it as a successful
			// no-op so the scheduler does not log a hard failure.
			log.Printf("pair %s/%s already consumed by a concurrent operation; skipping", i.Id, j.Id)
			return nil
		}
		return err
	}

	log.Printf("matched game %s: users %s <-> %s", gameID, i.User.Id, j.User.Id)

	// Best-effort immediate delivery of this pair's outbox notifications.
	// Errors are handled inside DispatchPendingNotifications (rows stay
	// pending and are retried on later scans).
	if _, err := p.DispatchPendingNotifications(); err != nil {
		log.Printf("notification dispatch after match %s failed: %v", gameID, err)
	}
	return nil
}

// DispatchPendingNotifications delivers all undelivered outbox notifications
// via the configured Notifier and marks each row sent on success. Each claim
// runs in its own transaction with FOR UPDATE SKIP LOCKED so concurrent
// scan/dispatcher processes never deliver the same outbox row twice. A
// failed delivery increments the attempt counter and leaves the row pending
// for the next run. It returns the number of notifications successfully
// delivered.
func (p DbPool) DispatchPendingNotifications() (int, error) {
	if p.notifier == nil {
		p.notifier = PGNotifier{repo: p.repo}
	}

	delivered := 0
	const batch = 100
	for {
		var claimed []repository.MatchmakeNotification
		err := p.repo.WithTx(func(r *repository.Repository) error {
			notes, err := r.ListPendingMatchmakeNotifications(batch)
			if err != nil {
				return err
			}
			claimed = notes

			for _, n := range notes {
				gameID := notificationGameID(n.Payload)
				userID := strconv.Itoa(n.UserId)

				if err := p.notifier.NotifyMatched(userID, gameID); err != nil {
					log.Printf("notify user %s for game %s failed (attempt %d): %v; will retry",
						userID, gameID, n.Attempts+1, err)
					// Keep the row pending; record the failed attempt and let
					// the transaction commit the counter increment.
					_ = r.IncrementMatchmakeNotificationAttempt(n.Id)
					continue
				}

				if err := r.MarkMatchmakeNotificationSent(n.Id); err != nil {
					return err
				}
				delivered++
			}
			return nil
		})
		if err != nil {
			return delivered, err
		}
		if len(claimed) < batch {
			return delivered, nil
		}
	}
}

func notificationGameID(payload []byte) string {
	// Payload is the JSON {"game":"<id>"} written by the repository. Decode
	// defensively without importing encoding/json at the call site noise.
	var m map[string]interface{}
	if err := json.Unmarshal(payload, &m); err != nil {
		return ""
	}
	gameID, _ := m["game"].(string)
	return gameID
}

type match struct {
	i models.MatchmakingRequest
	j models.MatchmakingRequest
}

// ErrPairIncompatible is returned when a planned pair no longer satisfies
// the rank bounds at commit time.
var ErrPairIncompatible = errors.New("matchmaking pair no longer satisfies rank delta bounds")

// RankCompatible reports whether the rank difference is within BOTH
// requests' allowed rank_delta. The boundary is inclusive: a difference
// exactly equal to either side's delta is allowed ("在双方允许范围内").
func RankCompatible(a, b models.MatchmakingRequest) bool {
	d := abs(a.Rank - b.Rank)
	return d <= a.Delta && d <= b.Delta
}

// planPairs turns a queue snapshot into a disjoint set of pairs.
//
// For every request in snapshot order it considers every still-unused
// opponent that satisfies both deltas and picks the one with the smallest
// rank difference (ties broken by earlier snapshot position, which is id
// order for the DB-backed queue). Both members are then removed from the
// pool, guaranteeing each request appears in at most one pair per scan.
func planPairs(requests []models.MatchmakingRequest) []match {
	removed := make([]bool, len(requests))
	matches := make([]match, 0)

	for i := 0; i < len(requests); i++ {
		if removed[i] {
			continue
		}
		r1 := requests[i]

		best := -1
		bestDelta := 0
		for j := 0; j < len(requests); j++ {
			if i == j || removed[j] {
				continue
			}
			r2 := requests[j]
			if !RankCompatible(r1, r2) {
				continue
			}
			d := abs(r1.Rank - r2.Rank)
			if best == -1 || d < bestDelta {
				best = j
				bestDelta = d
			}
		}

		if best != -1 {
			removed[i] = true
			removed[best] = true
			matches = append(matches, match{i: r1, j: requests[best]})
		}
	}

	return matches
}

type matchmaker struct {
	pool         pool
	tickInterval time.Duration

	// scanMu serializes scans within this process so a periodic tick and a
	// manually triggered scan cannot run the planning/commit loop at once.
	// Cross-process safety is provided by the row locks and unique constraints
	// in the database transaction.
	scanMu sync.Mutex
}

func newMatchmaker(pool pool, tick time.Duration) *matchmaker {
	return &matchmaker{
		pool:         pool,
		tickInterval: tick,
	}
}

func (m *matchmaker) run() {
	log.Println("starting matchmaking run...")
	for {
		m.runOnce()
		time.Sleep(m.tickInterval)
	}
}

// runOnce executes a single scan: plan from the queue snapshot, commit each
// pair through the pool, then sweep the notification outbox for retries.
// Per-pair errors are logged and do not abort the rest of the scan; failed
// pairs leave their requests in the queue (atomic rollback) and are retried
// by the next scan.
func (m *matchmaker) runOnce() {
	m.scanMu.Lock()
	defer m.scanMu.Unlock()

	start := time.Now()
	matches, err := m.tick()
	if err != nil {
		log.Printf("error listing matchmaking requests: %s", err)
		return
	}
	log.Printf("matchmaking scan planned %d pair(s)", len(matches))

	for _, mt := range matches {
		if err := m.pool.match(mt.i, mt.j); err != nil {
			log.Printf("error committing pair request %s/%s: %s", mt.i.Id, mt.j.Id, err)
		}
	}

	if dp, ok := m.pool.(pendingDispatcher); ok {
		if delivered, err := dp.DispatchPendingNotifications(); err != nil {
			log.Printf("notification outbox sweep failed: %s", err)
		} else if delivered > 0 {
			log.Printf("delivered %d pending match notifications", delivered)
		}
	}

	log.Printf("matchmaking scan done: %d pair(s) committed candidate, elapsed %dms",
		len(matches), time.Since(start)/time.Millisecond)
}

// tick plans pairs from the current queue snapshot. It is kept as a thin
// wrapper around planPairs so the existing unit tests and callers keep
// working.
func (m *matchmaker) tick() ([]match, error) {
	requests, err := m.pool.requests()
	if err != nil {
		return nil, err
	}
	return planPairs(requests), nil
}

// RunOnce is the exported one-shot entry point used by the acceptance
// harness and the TENGEN_MATCHMAKE_ONCE mode.
func (m *matchmaker) RunOnce(ctx context.Context) {
	_ = ctx
	m.runOnce()
}

func Start() {
	repo := makeRepo()
	pool := NewDbPool(repo)

	log.Printf("starting matchmaker")
	tickTime := tickIntervalFromEnv("TENGEN_MATCHMAKE_TICK_TIME_MS", 1000*time.Millisecond)

	matchmaker := newMatchmaker(pool, tickTime)

	if os.Getenv("TENGEN_MATCHMAKE_ONCE") == "1" || os.Getenv("TENGEN_MATCHMAKE_ONCE") == "true" {
		log.Println("matchmaker running in one-shot mode")
		matchmaker.runOnce()
		return
	}

	matchmaker.run()
}

func tickIntervalFromEnv(name string, fallback time.Duration) time.Duration {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	ms, err := strconv.Atoi(raw)
	if err != nil || ms <= 0 {
		log.Fatalf("Could not parse %s: %v", name, err)
	}
	return time.Duration(ms) * time.Millisecond
}

func abs(n int) int {
	if n < 0 {
		return -1 * n
	}
	return n
}

func makeRepo() *repository.Repository {
	port, err := strconv.Atoi(os.Getenv("TENGEN_DB_PORT"))
	if err != nil {
		log.Fatal("Could not parse TENGEN_DB_PORT")
	}

	config := db.PostgresDBConfig{
		Host:     os.Getenv("TENGEN_DB_HOST"),
		Port:     port,
		User:     os.Getenv("TENGEN_DB_USER"),
		Database: os.Getenv("TENGEN_DB_DATABASE"),
		Password: os.Getenv("TENGEN_DB_PASSWORD"),
	}

	database, err := db.NewPostgresDb(config)
	if err != nil {
		log.Fatal("Unable to connect to DB.", err)
	}

	ps := pubsub.NewDbPubSub(config.Url())
	return repository.NewRepository(database, ps)
}
