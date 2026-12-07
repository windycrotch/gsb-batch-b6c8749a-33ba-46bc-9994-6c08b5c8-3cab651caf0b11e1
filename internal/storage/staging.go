package storage

import (
	"bytes"
	"errors"
	"sort"
	"time"

	dto "github.com/prometheus/client_model/go"
)

// TxnStatus is the lifecycle state of a chunked transaction.
type TxnStatus int

const (
	// TxnPending accepts chunks and may be committed.
	TxnPending TxnStatus = iota
	// TxnCommitted reached its one successful commit; the live instance state
	// has been updated exactly once. It is kept as a tombstone.
	TxnCommitted
	// TxnAborted was discarded before a successful commit: superseded by a
	// newer transaction for the same instance, expired by TTL/GC, or lost the
	// ordering fence. It is kept as a tombstone.
	TxnAborted
)

// Transaction is the server-side record of one chunked upload identified by
// txn_hash.
type Transaction struct {
	Hash       string
	InstanceID string

	// Seq is the per-instance monotonic fence generation assigned when the
	// transaction is created (first chunk). Newer transactions have larger Seq.
	Seq uint64

	Status      TxnStatus
	CreatedAt   time.Time
	ExpiresAt   time.Time
	CommittedAt time.Time

	// Chunks maps sequence id -> raw chunk payload. It is populated only while
	// the transaction is pending and released (set to nil) on terminal state.
	Chunks map[int][]byte

	// ByteSize is the number of bytes currently held in Chunks (with dedupe of
	// overwritten sequence ids).
	ByteSize int64
}

// Sentinel errors for transaction lifecycle operations. Handlers map these to
// HTTP status codes. ErrStagingFull is declared in errors.go.
var (
	// ErrTxnNotFound means no transaction record exists for the hash.
	ErrTxnNotFound = errors.New("transaction not found")

	// ErrTxnAlreadyCommitted means the transaction already committed exactly once.
	ErrTxnAlreadyCommitted = errors.New("transaction already committed")

	// ErrTxnNotPending means the transaction was aborted/superseded/expired and
	// can no longer receive chunks or be committed.
	ErrTxnNotPending = errors.New("transaction is no longer pending")

	// ErrTxnSuperseded means the commit lost the per-instance ordering race to a
	// newer report and its data must not be applied.
	ErrTxnSuperseded = errors.New("transaction superseded by a newer report")

	// ErrTxnInstanceMismatch means the URL instance_id does not match the
	// instance the transaction was created for.
	ErrTxnInstanceMismatch = errors.New("transaction instance_id mismatch")

	// ErrTxnEmpty means a pending transaction has no usable chunks.
	ErrTxnEmpty = errors.New("transaction has no chunks")
)

// CommitOutcome describes the result of a CommitTransaction call.
type CommitOutcome struct {
	// Applied is true when this call published the payload to live state.
	Applied bool
	// AlreadyCommitted is true when the txn had already committed; the call is
	// an idempotent replay and no state was changed.
	AlreadyCommitted bool
	// Superseded is true when the txn lost the ordering fence and was retired.
	Superseded bool
	// Seq is the fence sequence of the transaction.
	Seq uint64
}

// AppendChunk stores one chunk of a chunked transaction.
//
// Semantics:
//   - The first chunk for a txn_hash creates the transaction and assigns its
//     per-instance fence sequence. Starting a new transaction for an instance
//     aborts (discards) every other PENDING transaction of that instance; their
//     chunk memory is released and their records remain as tombstones.
//   - Re-posting a chunk with an existing seq_id overwrites that chunk.
//   - Chunks for a COMMITTED or ABORTED transaction are rejected: a late chunk
//     can never resurrect a finalized transaction or overwrite committed data.
//   - A PENDING transaction past its TTL is finalized as aborted on first
//     access and the chunk is rejected; the garbage collector performs the same
//     transition periodically.
//
// The effective TTL is max(transactionTTL, the instance's known scrape
// interval), matching the historical dynamic-window behavior.
func (s *Storage) AppendChunk(txnHash string, instanceID string, seqID int, data []byte, defaultTTL time.Duration) error {
	s.txnMu.Lock()
	defer s.txnMu.Unlock()

	now := time.Now()

	txn, exists := s.txns[txnHash]
	if exists {
		if txn.InstanceID != instanceID {
			return ErrTxnInstanceMismatch
		}

		switch txn.Status {
		case TxnCommitted:
			// Late chunk after a successful commit: never touch live state.
			return ErrTxnAlreadyCommitted
		case TxnAborted:
			// Superseded or expired: never resurrect.
			return ErrTxnNotPending
		}

		// Pending but expired: finalize it (count the expiry) and reject the
		// arriving chunk instead of silently restarting the same hash.
		if now.After(txn.ExpiresAt) {
			s.expireTxnLocked(txn)
			return ErrTxnNotPending
		}
	}

	payloadSize := int64(len(data))

	if !exists {
		// A new report generation for this instance starts here: discard all
		// previous UNFINISHED transactions of the same instance and reclaim
		// their chunk buffers first, so their stale chunks can never pollute
		// the committed view and the quota accounting reflects the discard.
		// Terminal tombstones are left in place to keep rejecting late traffic.
		for _, old := range s.txns {
			if old.InstanceID == instanceID && old.Status == TxnPending {
				s.releaseTxnBytesLocked(old)
				old.Status = TxnAborted
			}
		}

		if s.txnBytes+payloadSize > s.maxTxnBytes {
			return ErrStagingFull
		}

		ttl := defaultTTL

		// Extend the window for slow uploads on slow scrape cycles, using the
		// last learned scrape interval. Lock ordering txnMu -> liveMu(R).
		s.liveMu.RLock()
		if state, ok := s.liveStore[instanceID]; ok {
			scrapeDuration := time.Duration(state.ScrapeInterval) * time.Second
			if scrapeDuration > ttl {
				ttl = scrapeDuration
			}
		}
		s.liveMu.RUnlock()

		txn = &Transaction{
			Hash:       txnHash,
			InstanceID: instanceID,
			Seq:        s.nextSeqLocked(instanceID),
			Status:     TxnPending,
			CreatedAt:  now,
			ExpiresAt:  now.Add(ttl),
			Chunks:     make(map[int][]byte),
		}
		s.txns[txnHash] = txn
	}

	// Quota delta accounts for replacing an existing chunk with the same seq.
	delta := payloadSize
	if oldChunk, ok := txn.Chunks[seqID]; ok {
		delta -= int64(len(oldChunk))
	}

	if s.txnBytes+delta > s.maxTxnBytes {
		return ErrStagingFull
	}

	txn.Chunks[seqID] = data
	txn.ByteSize += delta
	s.txnBytes += delta

	return nil
}

// AssembleTxn concatenates the chunks of a PENDING transaction into a single
// Prometheus text payload (chunks are ordered by seq id and newline-terminated
// like the historical MultiReader assembly). It snapshots the bytes and does NOT
// change the transaction state, so parsing failures leave the transaction
// committable and a racing duplicate commit is resolved by CommitTransaction.
func (s *Storage) AssembleTxn(txnHash string) (payload []byte, chunkCount int, totalBytes int, err error) {
	s.txnMu.Lock()
	defer s.txnMu.Unlock()

	txn, exists := s.txns[txnHash]
	if !exists {
		return nil, 0, 0, ErrTxnNotFound
	}

	switch txn.Status {
	case TxnCommitted:
		return nil, 0, 0, ErrTxnAlreadyCommitted
	case TxnAborted:
		return nil, 0, 0, ErrTxnNotPending
	}

	if time.Now().After(txn.ExpiresAt) {
		s.expireTxnLocked(txn)
		return nil, 0, 0, ErrTxnNotPending
	}

	if len(txn.Chunks) == 0 {
		return nil, 0, 0, ErrTxnEmpty
	}

	keys := make([]int, 0, len(txn.Chunks))
	for k := range txn.Chunks {
		keys = append(keys, k)
	}
	sort.Ints(keys)

	var buf bytes.Buffer
	for _, k := range keys {
		chunkData := txn.Chunks[k]
		buf.Write(chunkData)
		if len(chunkData) > 0 && chunkData[len(chunkData)-1] != '\n' {
			buf.WriteByte('\n')
		}
	}

	return buf.Bytes(), len(keys), buf.Len(), nil
}

// CommitTransaction atomically applies a parsed transaction payload with
// per-instance ordering fencing and transitions the transaction to its terminal
// committed state exactly once.
//
// The whole decision (transaction state, fence sequence, live-state update) runs
// under txnMu and liveMu in the established lock order, so concurrent commits
// for the same instance linearize and the newest fence sequence always wins.
func (s *Storage) CommitTransaction(
	txnHash string,
	instanceID string,
	families map[string]*dto.MetricFamily,
	bytesAdded int,
	chunksAdded int,
) (CommitOutcome, error) {
	s.txnMu.Lock()
	defer s.txnMu.Unlock()

	now := time.Now()

	txn, exists := s.txns[txnHash]
	if !exists {
		return CommitOutcome{}, ErrTxnNotFound
	}

	if txn.InstanceID != instanceID {
		return CommitOutcome{}, ErrTxnInstanceMismatch
	}

	switch txn.Status {
	case TxnCommitted:
		// Duplicate commit of an already committed txn: report the replay and
		// leave the effective instance data untouched.
		return CommitOutcome{AlreadyCommitted: true, Seq: txn.Seq}, nil

	case TxnAborted:
		// Superseded by a newer txn start, expired, or retired by a lost fence.
		return CommitOutcome{Seq: txn.Seq}, ErrTxnNotPending
	}

	if now.After(txn.ExpiresAt) {
		s.expireTxnLocked(txn)
		return CommitOutcome{Seq: txn.Seq}, ErrTxnNotPending
	}

	if len(txn.Chunks) == 0 {
		return CommitOutcome{Seq: txn.Seq}, ErrTxnEmpty
	}

	seq := txn.Seq

	// Fence + apply atomically against the live state.
	s.liveMu.Lock()
	state := s.getOrCreateState(instanceID)

	if seq <= state.AppliedSeq {
		// A newer report generation has already been applied. This older commit
		// must not overwrite it; retire the txn as aborted without touching the
		// live view.
		s.liveMu.Unlock()
		s.releaseTxnBytesLocked(txn)
		txn.Status = TxnAborted
		return CommitOutcome{Superseded: true, Seq: seq}, ErrTxnSuperseded
	}

	s.applyIngestedLocked(state, families, bytesAdded, chunksAdded, now, seq)
	s.liveMu.Unlock()

	// Exactly-once commit: terminalize and release chunk memory, but keep the
	// record as a committed tombstone for duplicate/late-chunk rejection.
	s.releaseTxnBytesLocked(txn)
	txn.Status = TxnCommitted
	txn.CommittedAt = now

	return CommitOutcome{Applied: true, Seq: seq}, nil
}

// releaseTxnBytesLocked removes the chunk payload bytes from the staging quota
// and drops the chunk map. Caller must hold s.txnMu.
func (s *Storage) releaseTxnBytesLocked(txn *Transaction) {
	if txn.Chunks != nil {
		s.txnBytes -= txn.ByteSize
		if s.txnBytes < 0 {
			s.txnBytes = 0
		}
		txn.Chunks = nil
		txn.ByteSize = 0
	}
}

// expireTxnLocked finalizes a pending transaction as aborted due to TTL expiry,
// releases its chunk memory and bumps the per-instance expiry counter. The
// record is retained as a tombstone so late chunks/commits for the same hash
// are rejected instead of resurrecting stale data.
// Caller must hold s.txnMu.
func (s *Storage) expireTxnLocked(txn *Transaction) {
	s.releaseTxnBytesLocked(txn)
	txn.Status = TxnAborted

	// Lock ordering txnMu -> liveMu.
	s.liveMu.Lock()
	state := s.getOrCreateState(txn.InstanceID)
	state.IngestStats.ExpiredTransactions++
	s.liveMu.Unlock()
}
