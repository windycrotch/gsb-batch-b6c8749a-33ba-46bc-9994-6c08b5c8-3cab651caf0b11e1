package server

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog/hlog"
	"github.com/woozymasta/metricz-exporter/internal/parser"
	"github.com/woozymasta/metricz-exporter/internal/storage"
)

func (h *Handler) handleChunkIngest(w http.ResponseWriter, r *http.Request) {
	txnHash := chi.URLParam(r, "txn_hash")
	instanceID := chi.URLParam(r, "instance_id")
	seqIDStr := chi.URLParam(r, "seq_id")
	logger := hlog.FromRequest(r)

	seqID, err := strconv.Atoi(seqIDStr)
	if err != nil {
		logger.Error().
			Err(err).
			Str("sequence_id", seqIDStr).
			Msg("failed to read sequence id")
		http.Error(w, "invalid seq_id", http.StatusBadRequest)

		return
	}

	bodyReader := http.MaxBytesReader(w, r.Body, h.cfg.App.Ingest.MaxBodySize)
	body, err := io.ReadAll(bodyReader)
	if err != nil {
		logger.Error().
			Err(err).
			Str("instance_id", instanceID).
			Msg("failed to read chunk body")
		http.Error(w, "failed to read body", http.StatusInternalServerError)

		return
	}
	defer func() { _ = r.Body.Close() }()

	err = h.store.AppendChunk(txnHash, instanceID, seqID, body, h.cfg.App.Ingest.TransactionTTL.ToDuration())
	if err != nil {
		logger.Warn().
			Err(err).
			Str("txn", txnHash).
			Str("instance_id", instanceID).
			Int("seq_id", seqID).
			Msg("staging rejected chunk")

		switch {
		case errors.Is(err, storage.ErrStagingFull):
			http.Error(w, "staging buffer full", http.StatusServiceUnavailable)
		case errors.Is(err, storage.ErrTxnAlreadyCommitted):
			// Chunk arrived after the transaction already committed: the
			// effective instance data must not change.
			http.Error(w, "transaction already committed", http.StatusConflict)
		case errors.Is(err, storage.ErrTxnNotPending):
			// The transaction was superseded/expired and discarded.
			http.Error(w, "transaction is no longer active", http.StatusConflict)
		case errors.Is(err, storage.ErrTxnInstanceMismatch):
			http.Error(w, "transaction instance_id mismatch", http.StatusBadRequest)
		default:
			http.Error(w, "failed to append chunk", http.StatusInternalServerError)
		}

		return
	}

	logger.Trace().
		Str("txn", txnHash).
		Str("instance_id", instanceID).
		Int("seq_id", seqID).
		Int("bytes", len(body)).
		Msg("chunk received")

	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte("OK"))
}

func (h *Handler) handleCommit(w http.ResponseWriter, r *http.Request) {
	instanceID := chi.URLParam(r, "instance_id")
	txnHash := chi.URLParam(r, "txn_hash")
	logger := hlog.FromRequest(r)

	// Assemble snapshots the chunks without finalizing the transaction, so a
	// parse failure leaves it retryable and concurrent duplicate commits are
	// resolved atomically inside CommitTransaction.
	payload, chunkCount, totalBytes, err := h.store.AssembleTxn(txnHash)
	if err != nil {
		logger.Warn().
			Err(err).
			Str("instance_id", instanceID).
			Str("txn", txnHash).
			Msg("commit failed to assemble transaction")

		switch {
		case errors.Is(err, storage.ErrTxnAlreadyCommitted):
			// Duplicate commit of a transaction that already succeeded. The
			// committed instance data is left untouched.
			http.Error(w, "transaction already committed", http.StatusConflict)
		case errors.Is(err, storage.ErrTxnInstanceMismatch):
			http.Error(w, "transaction instance_id mismatch", http.StatusBadRequest)
		default:
			// Unknown, aborted (superseded by a newer txn start) or expired:
			// preserve the historical "not found" contract for discarded txns.
			http.Error(w, "Transaction not found or empty", http.StatusNotFound)
		}

		return
	}

	metrics, err := parser.ParseAndValidate(bytes.NewReader(payload), instanceID, h.cfg.App.Ingest.OverwriteInstanceID)
	if err != nil {
		logger.Warn().
			Err(err).
			Str("instance_id", instanceID).
			Str("txn", txnHash).
			Int("chunks", chunkCount).
			Int("total_bytes", totalBytes).
			Msg("commit validation failed")
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	outcome, err := h.store.CommitTransaction(txnHash, instanceID, metrics, totalBytes, chunkCount)
	if err != nil {
		logger.Warn().
			Err(err).
			Str("instance_id", instanceID).
			Str("txn", txnHash).
			Int("chunks", chunkCount).
			Int("total_bytes", totalBytes).
			Msg("commit failed to apply transaction")

		switch {
		case errors.Is(err, storage.ErrTxnAlreadyCommitted):
			http.Error(w, "transaction already committed", http.StatusConflict)
		case errors.Is(err, storage.ErrTxnInstanceMismatch):
			http.Error(w, "transaction instance_id mismatch", http.StatusBadRequest)
		default:
			// ErrTxnNotFound / ErrTxnNotPending / ErrTxnSuperseded / ErrTxnEmpty
			// all mean this commit must not mutate the effective state.
			http.Error(w, "Transaction not found or empty", http.StatusNotFound)
		}

		return
	}

	if outcome.AlreadyCommitted {
		logger.Info().
			Str("instance_id", instanceID).
			Str("txn", txnHash).
			Uint64("seq", outcome.Seq).
			Msg("duplicate commit ignored, transaction already applied")
		http.Error(w, "transaction already committed", http.StatusConflict)

		return
	}

	if outcome.Superseded {
		logger.Warn().
			Str("instance_id", instanceID).
			Str("txn", txnHash).
			Uint64("seq", outcome.Seq).
			Msg("commit superseded by a newer transaction, data not applied")
		http.Error(w, "Transaction superseded by newer report", http.StatusNotFound)

		return
	}

	logger.Debug().
		Str("instance_id", instanceID).
		Str("txn", txnHash).
		Uint64("seq", outcome.Seq).
		Int("chunks", chunkCount).
		Int("total_bytes", totalBytes).
		Int("families", len(metrics)).
		Msg("transaction committed")

	// The live view changed: drop any cached public JSON for this instance and
	// the aggregate endpoint so recovery is visible immediately.
	h.invalidatePublicCache(instanceID)

	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK"))
}
