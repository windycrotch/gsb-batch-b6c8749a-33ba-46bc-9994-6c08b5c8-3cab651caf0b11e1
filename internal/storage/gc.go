package storage

import (
	"context"
	"time"

	"github.com/rs/zerolog/log"
)

// StartGarbageCollector runs a background loop to clean up expired pending
// chunked transactions.
func (s *Storage) StartGarbageCollector(ctx context.Context, checkInterval time.Duration) {
	log.Info().
		Dur("interval", checkInterval).
		Msg("starting staging garbage collector")

	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Debug().Msg("stopping staging garbage collector")
			return

		case <-ticker.C:
			count := s.cleanupStaging()
			if count > 0 {
				log.Info().
					Int("expired_transactions", count).
					Msg("cleaned up expired transactions with staging garbage collector")
			}
		}
	}
}

// cleanupStaging finalizes expired PENDING transactions: their chunk buffers are
// released, the per-instance expiry counter is bumped and the records are kept
// as aborted tombstones so late chunks/commits cannot resurrect them.
// Terminal (committed/aborted) tombstones are intentionally retained for the
// lifetime of the process as the idempotency/fencing memory.
//
// It returns the number of transactions expired in this run.
func (s *Storage) cleanupStaging() int {
	s.txnMu.Lock()
	defer s.txnMu.Unlock()

	now := time.Now()
	expiredCount := 0

	for key, txn := range s.txns {
		if txn.Status != TxnPending {
			continue
		}
		if !now.After(txn.ExpiresAt) {
			continue
		}

		s.expireTxnLocked(txn)
		expiredCount++

		log.Trace().
			Str("txn", key).
			Str("instance_id", txn.InstanceID).
			Uint64("seq", txn.Seq).
			Msg("staging garbage collector drop transaction")
	}

	return expiredCount
}
