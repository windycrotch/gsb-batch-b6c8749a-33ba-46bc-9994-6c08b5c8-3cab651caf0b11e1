-- Durable ledger of every committed matchmaking pair.
-- A row is inserted inside the same transaction that creates the game and
-- deletes the two queue requests, so a committed pairing always has exactly
-- one game and no lingering queue rows.
CREATE TABLE matchmaking_pairings (
    id bigserial PRIMARY KEY,
    game_id integer NOT NULL REFERENCES games(id),
    request_id_a bigint NOT NULL,
    request_id_b bigint NOT NULL,
    user_id_a integer NOT NULL REFERENCES users(id),
    user_id_b integer NOT NULL REFERENCES users(id),
    rank_a integer NOT NULL,
    rank_b integer NOT NULL,
    rank_delta_a integer NOT NULL,
    rank_delta_b integer NOT NULL,
    created_at timestamp without time zone NOT NULL
);

CREATE INDEX matchmaking_pairings_game_id_idx ON matchmaking_pairings(game_id);
CREATE INDEX matchmaking_pairings_user_a_idx ON matchmaking_pairings(user_id_a);
CREATE INDEX matchmaking_pairings_user_b_idx ON matchmaking_pairings(user_id_b);

-- Transactional notification outbox. One row per player per pairing.
-- Rows are inserted with the pairing in the commit transaction; the
-- matchmaker delivers them after commit (PG NOTIFY). A delivery failure
-- leaves the row pending and a later scan retries it, while the committed
-- game stays queryable and the deleted requests prevent re-pairing.
CREATE TABLE matchmake_notifications (
    id bigserial PRIMARY KEY,
    pairing_id bigint NOT NULL REFERENCES matchmaking_pairings(id),
    user_id integer NOT NULL REFERENCES users(id),
    event text NOT NULL,
    payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'pending',
    attempts integer NOT NULL DEFAULT 0,
    created_at timestamp without time zone NOT NULL,
    sent_at timestamp without time zone
);

CREATE INDEX matchmake_notifications_pending_idx
    ON matchmake_notifications(created_at) WHERE status = 'pending';
