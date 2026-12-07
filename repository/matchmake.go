package repository

import (
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/lib/pq"
	"github.com/tengen-io/server/models"
)

// DefaultQueue is the single matchmaking queue served by the matchmaker.
const DefaultQueue = "default"

// DefaultRank is used when a submission does not specify a rank.
const DefaultRank = 10

// ErrMatchmakingRequestMissing is returned when a queue row a pairing
// transaction tried to lock has already been removed (matched or cancelled
// by a concurrent scan/submission). Callers treat it as "skip this pair".
var ErrMatchmakingRequestMissing = errors.New("matchmaking request no longer exists")

// MatchmakingPairing is the durable record of a committed pair.
type MatchmakingPairing struct {
	Id         int64     `db:"id"`
	GameId     int64     `db:"game_id"`
	RequestIdA int64     `db:"request_id_a"`
	RequestIdB int64     `db:"request_id_b"`
	UserIdA    int       `db:"user_id_a"`
	UserIdB    int       `db:"user_id_b"`
	RankA      int       `db:"rank_a"`
	RankB      int       `db:"rank_b"`
	DeltaA     int       `db:"rank_delta_a"`
	DeltaB     int       `db:"rank_delta_b"`
	CreatedAt  time.Time `db:"created_at"`
}

// MatchmakeNotification is a pending/delivered outbox row.
type MatchmakeNotification struct {
	Id        int64      `db:"id"`
	PairingId int64      `db:"pairing_id"`
	UserId    int        `db:"user_id"`
	Event     string     `db:"event"`
	Payload   []byte     `db:"payload"`
	Status    string     `db:"status"`
	Attempts  int        `db:"attempts"`
	CreatedAt time.Time  `db:"created_at"`
	SentAt    *time.Time `db:"sent_at"`
}

const matchmakingRequestColumns = "id, queue, user_id, rank, rank_delta, created_at, updated_at"

func scanMatchmakingRequest(scanner interface {
	Scan(dest ...interface{}) error
}) (models.MatchmakingRequest, error) {
	var request models.MatchmakingRequest
	var id int64
	var userId int64
	var createdAt, updatedAt time.Time
	err := scanner.Scan(&id, &request.Queue, &userId, &request.Rank, &request.Delta, &createdAt, &updatedAt)
	if err != nil {
		return request, err
	}
	request.Id = strconv.FormatInt(id, 10)
	request.User.Id = strconv.FormatInt(userId, 10)
	request.CreatedAt = createdAt
	request.UpdatedAt = updatedAt
	return request, nil
}

func (r *Repository) GetMatchmakingRequests() ([]models.MatchmakingRequest, error) {
	rows, err := r.handle().Query("SELECT " + matchmakingRequestColumns + " FROM matchmake_requests ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	requests := make([]models.MatchmakingRequest, 0)
	for rows.Next() {
		request, err := scanMatchmakingRequest(rows)
		if err != nil {
			return nil, err
		}
		requests = append(requests, request)
	}
	return requests, rows.Err()
}

func (r *Repository) GetMatchmakingRequestsForUser(user models.User) ([]models.MatchmakingRequest, error) {
	rows, err := r.handle().Query("SELECT "+matchmakingRequestColumns+" FROM matchmake_requests WHERE user_id = $1 ORDER BY id", user.Id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	requests := make([]models.MatchmakingRequest, 0)
	for rows.Next() {
		request, err := scanMatchmakingRequest(rows)
		if err != nil {
			return nil, err
		}
		requests = append(requests, request)
	}
	return requests, rows.Err()
}

// GetMatchmakingRequestForUser returns the active queue request for a user.
// found is false when the user has no request waiting.
func (r *Repository) GetMatchmakingRequestForUser(userId string) (request *models.MatchmakingRequest, found bool, err error) {
	row := r.handle().QueryRowx("SELECT "+matchmakingRequestColumns+" FROM matchmake_requests WHERE user_id = $1", userId)
	req, err := scanMatchmakingRequest(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return &req, true, nil
}

// CreateMatchmakingRequest creates a queue request for the user.
//
// The (user_id) unique constraint guarantees at most one active request per
// player. The insert is idempotent: when the user already has a waiting
// request the existing row is returned with created=false instead of failing
// or producing a duplicate. It participates in the surrounding transaction
// when called from WithTx.
func (r *Repository) CreateMatchmakingRequest(user models.User, rank int, delta int) (*models.MatchmakingRequest, bool, error) {
	if rank <= 0 {
		rank = DefaultRank
	}
	now := time.Now().UTC()
	ts := pq.FormatTimestamp(now)

	row := r.handle().QueryRowx(`
		INSERT INTO matchmake_requests (queue, user_id, rank, rank_delta, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (user_id) DO NOTHING
		RETURNING `+matchmakingRequestColumns,
		DefaultQueue, user.Id, rank, delta, ts, ts)

	request, err := scanMatchmakingRequest(row)
	if err == nil {
		return &request, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, false, err
	}

	// A concurrent/earlier submission won the unique conflict: return the
	// existing active request rather than creating another one.
	existing, found, err := r.GetMatchmakingRequestForUser(user.Id)
	if err != nil {
		return nil, false, err
	}
	if !found {
		// The conflict winner removed its row in the meantime (it was
		// matched/cancelled). Retry the insert once.
		return r.CreateMatchmakingRequest(user, rank, delta)
	}
	return existing, false, nil
}

// DeleteMatchmakingRequest removes a request by its primary key. It uses the
// enclosing transaction when one is open so the deletion is atomic with the
// game creation.
func (r *Repository) DeleteMatchmakingRequest(request models.MatchmakingRequest) error {
	res, err := r.handle().Exec("DELETE FROM matchmake_requests WHERE id = $1", request.Id)
	if err != nil {
		return err
	}
	if affected, err := res.RowsAffected(); err == nil && affected == 0 {
		return ErrMatchmakingRequestMissing
	}
	return nil
}

// CancelMatchmakingRequestForUser removes the active request of a user.
// It returns the removed request (so callers can acknowledge the
// cancellation) and found=false when the user had no request. Cancellation
// is idempotent: cancelling an already-absent request is not an error.
func (r *Repository) CancelMatchmakingRequestForUser(userId string) (*models.MatchmakingRequest, bool, error) {
	row := r.handle().QueryRowx("DELETE FROM matchmake_requests WHERE user_id = $1 RETURNING "+matchmakingRequestColumns, userId)
	request, err := scanMatchmakingRequest(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return &request, true, nil
}

// LockMatchmakingRequestsForPair locks the two request rows (in ascending id
// order to keep lock acquisition deterministic across concurrent pairs) and
// returns their fresh contents. If either row has already been removed the
// returned error wraps ErrMatchmakingRequestMissing. Must be called inside a
// WithTx callback.
func (r *Repository) LockMatchmakingRequestsForPair(idA, idB string) ([]models.MatchmakingRequest, error) {
	idAInt, err := strconv.ParseInt(idA, 10, 64)
	if err != nil {
		return nil, err
	}
	idBInt, err := strconv.ParseInt(idB, 10, 64)
	if err != nil {
		return nil, err
	}
	if idAInt > idBInt {
		idAInt, idBInt = idBInt, idAInt
	}

	rows, err := r.tx.Query(`
		SELECT `+matchmakingRequestColumns+`
		FROM matchmake_requests
		WHERE id IN ($1, $2)
		ORDER BY id
		FOR UPDATE`, idAInt, idBInt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	locked := make([]models.MatchmakingRequest, 0, 2)
	for rows.Next() {
		req, err := scanMatchmakingRequest(rows)
		if err != nil {
			return nil, err
		}
		locked = append(locked, req)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(locked) != 2 {
		return nil, ErrMatchmakingRequestMissing
	}
	return locked, nil
}

// CreateMatchmakingPairing records the committed pair in the ledger. Must be
// called inside the pairing transaction.
func (r *Repository) CreateMatchmakingPairing(gameId int64, a, b models.MatchmakingRequest) (*MatchmakingPairing, error) {
	aId, _ := strconv.ParseInt(a.Id, 10, 64)
	bId, _ := strconv.ParseInt(b.Id, 10, 64)
	aUser, _ := strconv.Atoi(a.User.Id)
	bUser, _ := strconv.Atoi(b.User.Id)
	now := time.Now().UTC()
	ts := pq.FormatTimestamp(now)

	var p MatchmakingPairing
	row := r.tx.QueryRowx(`
		INSERT INTO matchmaking_pairings
			(game_id, request_id_a, request_id_b, user_id_a, user_id_b,
			 rank_a, rank_b, rank_delta_a, rank_delta_b, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		RETURNING id, game_id, request_id_a, request_id_b, user_id_a, user_id_b,
		          rank_a, rank_b, rank_delta_a, rank_delta_b, created_at`,
		gameId, aId, bId, aUser, bUser,
		a.Rank, b.Rank, a.Delta, b.Delta, ts)
	if err := row.StructScan(&p); err != nil {
		return nil, err
	}
	return &p, nil
}

// EnqueueMatchmakeNotifications writes the two outbox rows for a pairing.
// Must be called inside the pairing transaction.
func (r *Repository) EnqueueMatchmakeNotifications(pairing *MatchmakingPairing, gameId string) error {
	now := time.Now().UTC()
	ts := pq.FormatTimestamp(now)
	for _, userId := range []int{pairing.UserIdA, pairing.UserIdB} {
		payload, err := json.Marshal(map[string]interface{}{"game": gameId})
		if err != nil {
			return err
		}
		_, err = r.tx.Exec(`
			INSERT INTO matchmake_notifications
				(pairing_id, user_id, event, payload, status, attempts, created_at)
			VALUES ($1, $2, 'matched', $3::jsonb, 'pending', 0, $4)`,
			pairing.Id, userId, string(payload), ts)
		if err != nil {
			return err
		}
	}
	return nil
}

// ListPendingMatchmakeNotifications returns up to limit undelivered outbox
// rows, locking them with SKIP LOCKED so multiple dispatchers do not claim
// the same row.
func (r *Repository) ListPendingMatchmakeNotifications(limit int) ([]MatchmakeNotification, error) {
	rows, err := r.handle().Queryx(`
		SELECT id, pairing_id, user_id, event, payload, status, attempts, created_at, sent_at
		FROM matchmake_notifications
		WHERE status = 'pending'
		ORDER BY id
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]MatchmakeNotification, 0)
	for rows.Next() {
		var n MatchmakeNotification
		if err := rows.StructScan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// MarkMatchmakeNotificationSent records successful delivery.
func (r *Repository) MarkMatchmakeNotificationSent(id int64) error {
	_, err := r.handle().Exec(`
		UPDATE matchmake_notifications
		SET status = 'sent', attempts = attempts + 1, sent_at = $2
		WHERE id = $1`, id, pq.FormatTimestamp(time.Now().UTC()))
	return err
}

// IncrementMatchmakeNotificationAttempt records a failed delivery attempt.
func (r *Repository) IncrementMatchmakeNotificationAttempt(id int64) error {
	_, err := r.handle().Exec(
		"UPDATE matchmake_notifications SET attempts = attempts + 1 WHERE id = $1", id)
	return err
}

// GetLatestMatchmakingPairingForUser returns the latest pairing ledger row for
// a user (used by recovery/query helpers).
func (r *Repository) GetLatestMatchmakingPairingForUser(userId string) (*MatchmakingPairing, error) {
	userIdInt, err := strconv.Atoi(userId)
	if err != nil {
		return nil, err
	}
	var p MatchmakingPairing
	row := r.db.QueryRowx(`
		SELECT id, game_id, request_id_a, request_id_b, user_id_a, user_id_b,
		       rank_a, rank_b, rank_delta_a, rank_delta_b, created_at
		FROM matchmaking_pairings
		WHERE user_id_a = $1 OR user_id_b = $1
		ORDER BY id DESC LIMIT 1`, userIdInt)
	if err := row.StructScan(&p); err != nil {
		return nil, err
	}
	return &p, nil
}
