// Package storage stores instance states and exposes them to Prometheus collector.
package storage

import (
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/woozymasta/metricz-exporter/internal/config"
)

// Storage holds live and staging metrics state.
//
// Concurrency model:
//   - liveMu (RWMutex) guards liveStore and every InstanceState field that is
//     published to the read paths (Prometheus collector and public status).
//   - txnMu (Mutex) guards the chunked-transaction registry (txns), the staging
//     byte quota and the per-instance monotonic fence counters (instanceSeq).
//
// Lock ordering is always txnMu -> liveMu. The commit apply path takes both in
// that order, so the fence check and the live-state update are linearizable.
// No path ever takes liveMu and then txnMu.
type Storage struct {
	liveStore map[string]*InstanceState

	// txns is the transaction registry keyed by txn_hash. It keeps both active
	// (pending) transactions and terminal tombstones (committed/aborted/expired).
	// Terminal records are retained for the lifetime of the process so that
	// duplicate commits and late chunks of an already finalized txn can be
	// recognized and rejected instead of resurrecting the transaction.
	txns map[string]*Transaction

	// txnBytes is the total payload bytes currently held by PENDING transactions.
	txnBytes int64
	// maxTxnBytes is the staging memory quota.
	maxTxnBytes int64

	// instanceSeq assigns a monotonic, per-instance fence sequence to every new
	// report generation (a chunked txn at its first chunk, or a single-shot
	// ingest). Higher sequence == newer report.
	instanceSeq map[string]uint64

	liveMu sync.RWMutex
	txnMu  sync.Mutex
}

// InstanceState holds the metrics and metadata for a specific game server instance.
type InstanceState struct {
	LastIngestUpdate   time.Time
	IngestedFamilies   map[string]*dto.MetricFamily
	CachedStatusFamily *dto.MetricFamily
	PolledFamilies     map[string]*dto.MetricFamily
	A2SFamilies        map[string]*dto.MetricFamily
	RConFamilies       map[string]*dto.MetricFamily
	IngestStats        IngestStats
	ScrapeInterval     float64

	// AppliedSeq is the fence sequence of the newest report generation that has
	// been applied to the live state for this instance. A chunked commit whose
	// transaction sequence is <= AppliedSeq loses the ordering race and must not
	// overwrite the newer data. Guarded by liveMu.
	AppliedSeq uint64
}

// IngestStats holds technical statistics about data ingestion.
type IngestStats struct {
	LastIngest          time.Time
	TotalBytes          int64
	TotalChunks         int64
	ExpiredTransactions int64
}

// New creates a new Storage.
func New(maxStagingSize int64) *Storage {
	return &Storage{
		liveStore:   make(map[string]*InstanceState),
		txns:        make(map[string]*Transaction),
		instanceSeq: make(map[string]uint64),
		maxTxnBytes: maxStagingSize,
	}
}

// nextSeq returns the next monotonic fence sequence for the instance.
// Caller must hold s.txnMu.
func (s *Storage) nextSeqLocked(instanceID string) uint64 {
	s.instanceSeq[instanceID]++
	return s.instanceSeq[instanceID]
}

// scrapeIntervalFromFamilies extracts the advertised scrape interval (seconds)
// from a parsed payload, defaulting to 60s when the metric is absent.
func scrapeIntervalFromFamilies(families map[string]*dto.MetricFamily) float64 {
	interval := 60.0
	if mf, ok := families["dayz_metricz_scrape_interval_seconds"]; ok {
		if len(mf.Metric) > 0 && mf.Metric[0].Gauge != nil {
			interval = mf.Metric[0].Gauge.GetValue()
		}
	}
	return interval
}

// applyIngestedLocked publishes a parsed ingest payload into an instance state.
// It is the single place where push data replaces the live view, so the
// Prometheus collector and the public status API always read the same shape.
//
// Caller must hold s.liveMu.
func (s *Storage) applyIngestedLocked(
	state *InstanceState,
	families map[string]*dto.MetricFamily,
	bytesAdded int,
	chunksAdded int,
	now time.Time,
	seq uint64,
) {
	state.IngestedFamilies = families
	state.LastIngestUpdate = now
	state.ScrapeInterval = scrapeIntervalFromFamilies(families)
	if seq > state.AppliedSeq {
		state.AppliedSeq = seq
	}
	state.IngestStats.LastIngest = now
	state.IngestStats.TotalBytes += int64(bytesAdded)
	state.IngestStats.TotalChunks += int64(chunksAdded)

	if statusMF, ok := families["dayz_metricz_status"]; ok {
		state.CachedStatusFamily = statusMF
	}
}

// UpdateIngested updates the metrics received from a single-shot push
// (POST /api/v1/ingest/{instance_id}). It participates in the same per-instance
// ordering fence as chunked commits.
func (s *Storage) UpdateIngested(instanceID string, families map[string]*dto.MetricFamily, bytesAdded int, chunksAdded int) {
	// Allocate a fence generation outside liveMu to keep lock ordering
	// txnMu -> liveMu and avoid nesting the two locks in the opposite order.
	s.txnMu.Lock()
	seq := s.nextSeqLocked(instanceID)
	s.txnMu.Unlock()

	now := time.Now()

	s.liveMu.Lock()
	defer s.liveMu.Unlock()

	state := s.getOrCreateState(instanceID)
	s.applyIngestedLocked(state, families, bytesAdded, chunksAdded, now, seq)
}

// UpdatePolled updates the metrics collected by the exporter itself (A2S/RCon).
func (s *Storage) UpdatePolled(instanceID string, families map[string]*dto.MetricFamily) {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()

	state := s.getOrCreateState(instanceID)
	state.PolledFamilies = families
}

// UpdateA2S stores A2S metrics for instance.
func (s *Storage) UpdateA2S(instanceID string, families map[string]*dto.MetricFamily) {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()

	state := s.getOrCreateState(instanceID)
	state.A2SFamilies = families
}

// UpdateRCon stores RCon metrics for instance.
func (s *Storage) UpdateRCon(instanceID string, families map[string]*dto.MetricFamily) {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()

	state := s.getOrCreateState(instanceID)
	state.RConFamilies = families
}

// getOrCreateState is a helper to ensure instance state exists.
// Must be called under liveMu.Lock()
func (s *Storage) getOrCreateState(instanceID string) *InstanceState {
	state, exists := s.liveStore[instanceID]
	if !exists {
		state = &InstanceState{
			IngestStats: IngestStats{},
		}
		s.liveStore[instanceID] = state
	}

	return state
}

// GetInstanceStates returns a SAFE COPY of the current state values.
// The metric-family maps themselves are published immutably (each ingest
// replaces the pointer with a freshly parsed map), so sharing the pointers in
// the shallow copy is safe for concurrent read-only collection.
func (s *Storage) GetInstanceStates() map[string]InstanceState {
	s.liveMu.RLock()
	defer s.liveMu.RUnlock()

	result := make(map[string]InstanceState, len(s.liveStore))
	for k, v := range s.liveStore {
		result[k] = *v
	}

	return result
}

// StaleThreshold computes the staleness cutoff for an instance using the exact
// same formula as the Prometheus collector:
//
//	threshold = max(scrape_interval_seconds * multiplier, min_age)
//
// Shared by /metrics collection and the public /api/v1/status handler so both
// exits always agree on whether an instance is expired.
func StaleThreshold(state *InstanceState, staleCfg config.StaleConfig) time.Duration {
	calcThreshold := time.Duration(state.ScrapeInterval * staleCfg.StaleMultiplier * float64(time.Second))
	return max(calcThreshold, staleCfg.MinStaleAge.ToDuration())
}

// IsInstanceStale reports whether the last successful ingest for state is older
// than the configured staleness threshold at now. Instances that have never
// ingested push data are not considered stale by this predicate (there is no
// pushed view to expire); callers only invoke it when IngestedFamilies != nil.
func IsInstanceStale(state *InstanceState, staleCfg config.StaleConfig, now time.Time) bool {
	if state == nil || state.LastIngestUpdate.IsZero() || state.IngestedFamilies == nil {
		return false
	}

	return now.Sub(state.LastIngestUpdate) > StaleThreshold(state, staleCfg)
}
