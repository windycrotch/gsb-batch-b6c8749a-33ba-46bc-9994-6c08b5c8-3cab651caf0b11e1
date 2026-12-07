package repository

import (
	"encoding/json"
	"github.com/jmoiron/sqlx"
	"github.com/tengen-io/server/pubsub"
)

type Repository struct {
	db     *sqlx.DB
	tx     *sqlx.Tx
	pubsub *pubsub.DbPubSub
}

func NewRepository(db *sqlx.DB, pubsub *pubsub.DbPubSub) *Repository {
	return &Repository{
		db:     db,
		pubsub: pubsub,
	}
}

func (r *Repository) WithTx(f func(r *Repository) error) error {
	tx, err := r.db.Beginx()
	if err != nil {
		return err
	}

	rTx := &Repository{
		db:     r.db,
		tx:     tx,
		pubsub: r.pubsub,
	}

	committed := false
	defer func() {
		if !committed {
			// Rollback is a no-op (returns sql.ErrTxDone) after a successful
			// commit; on any error returned by f or by Commit it undoes every
			// statement of the transaction so no partial state survives.
			_ = tx.Rollback()
		}
	}()

	if err = f(rTx); err != nil {
		return err
	}

	if err = tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

// handle is the active transaction when one is open, otherwise the
// connection pool. Both *sqlx.DB and *sqlx.Tx satisfy this interface, so
// repository methods issued inside WithTx participate in the same
// atomic transaction.
type handle interface {
	sqlx.Queryer
	sqlx.Execer
}

func (r *Repository) handle() handle {
	if r.tx != nil {
		return r.tx
	}
	return r.db
}

func (r *Repository) Publish(topic pubsub.TopicCategory, payload pubsub.Event) error {
	var tx *sqlx.Tx
	if r.tx == nil {
		itx, err := r.db.Beginx()
		if err != nil {
			return err
		}

		tx = itx
		defer tx.Rollback()
	} else {
		tx = r.tx
	}

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	_, err = tx.Exec("SELECT pg_notify($1, $2)", string(topic), string(payloadBytes))
	if err != nil {
		return err
	}

	if r.tx == nil {
		err = tx.Commit()
		if err != nil {
			return err
		}
	}

	return nil
}

func (r *Repository) Subscribe(topic pubsub.Topic) <-chan pubsub.Event {
	return r.pubsub.Subscribe(topic)
}
