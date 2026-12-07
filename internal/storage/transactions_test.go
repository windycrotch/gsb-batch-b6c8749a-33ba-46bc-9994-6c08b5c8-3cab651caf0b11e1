package storage

import (
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/woozymasta/metricz-exporter/internal/config"
)

func mzStaleTestConfig() config.StaleConfig {
	return config.StaleConfig{
		StaleMultiplier: 2.0,
		MinStaleAge:     config.Duration(30 * time.Second),
	}
}

// fakeStatusFamily builds a minimal gauge MetricFamily carrying
// dayz_metricz_status with a single sample value and an instance_id label.
func fakeStatusFamily(instanceID string, value float64) map[string]*dto.MetricFamily {
	name := "dayz_metricz_status"
	labelName := "instance_id"
	return map[string]*dto.MetricFamily{
		name: {
			Name: &name,
			Type: dto.MetricType_GAUGE.Enum(),
			Metric: []*dto.Metric{{
				Label: []*dto.LabelPair{{Name: &labelName, Value: &instanceID}},
				Gauge: &dto.Gauge{Value: &value},
			}},
		},
	}
}

func TestTransaction_AppendCommitHappyPath(t *testing.T) {
	s := New(1 << 20)
	ttl := time.Minute

	if err := s.AppendChunk("txn-1", "inst-a", 0, []byte("chunk0\n"), ttl); err != nil {
		t.Fatalf("append chunk0: %v", err)
	}
	if err := s.AppendChunk("txn-1", "inst-a", 1, []byte("chunk1"), ttl); err != nil {
		t.Fatalf("append chunk1: %v", err)
	}

	payload, chunks, bytes, err := s.AssembleTxn("txn-1")
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	if chunks != 2 || bytes != len(payload) {
		t.Fatalf("unexpected assembly metadata chunks=%d bytes=%d payload=%d", chunks, bytes, len(payload))
	}
	if string(payload) != "chunk0\nchunk1\n" {
		t.Fatalf("unexpected assembled payload: %q", string(payload))
	}

	out, err := s.CommitTransaction("txn-1", "inst-a", fakeStatusFamily("inst-a", 1), bytes, chunks)
	if err != nil || !out.Applied {
		t.Fatalf("commit: out=%+v err=%v", out, err)
	}

	states := s.GetInstanceStates()
	st := states["inst-a"]
	if st.IngestedFamilies == nil || st.CachedStatusFamily == nil {
		t.Fatal("live state was not published")
	}
	if got := st.CachedStatusFamily.Metric[0].Gauge.GetValue(); got != 1 {
		t.Fatalf("status value = %v, want 1", got)
	}
	if st.AppliedSeq != out.Seq || st.AppliedSeq == 0 {
		t.Fatalf("applied seq not recorded: state=%d out=%+v", st.AppliedSeq, out)
	}
}

func TestTransaction_DuplicateCommitAndLateChunkRejected(t *testing.T) {
	s := New(1 << 20)
	ttl := time.Minute

	mzMustAppend(t, s, "txn-dup", "inst", 0, []byte("old-payload\n"), ttl)

	out, err := s.CommitTransaction("txn-dup", "inst", fakeStatusFamily("inst", 11), 11, 1)
	if err != nil || !out.Applied {
		t.Fatalf("first commit: out=%+v err=%v", out, err)
	}

	// Duplicate commit: idempotent replay outcome, no error, no state change.
	out2, err := s.CommitTransaction("txn-dup", "inst", fakeStatusFamily("inst", 999), 999, 1)
	if err != nil {
		t.Fatalf("duplicate commit should return AlreadyCommitted outcome, got err=%v", err)
	}
	if !out2.AlreadyCommitted || out2.Applied {
		t.Fatalf("duplicate commit outcome wrong: %+v", out2)
	}

	st := s.GetInstanceStates()["inst"]
	if got := st.CachedStatusFamily.Metric[0].Gauge.GetValue(); got != 11 {
		t.Fatalf("duplicate commit mutated state to %v", got)
	}

	// Late chunk after commit must be rejected and must not resurrect the txn.
	if err := s.AppendChunk("txn-dup", "inst", 9, []byte("late\n"), ttl); err != ErrTxnAlreadyCommitted {
		t.Fatalf("late chunk error = %v, want ErrTxnAlreadyCommitted", err)
	}

	// Another commit attempt through assembly sees the committed tombstone.
	if _, _, _, err := s.AssembleTxn("txn-dup"); err != ErrTxnAlreadyCommitted {
		t.Fatalf("assemble after commit error = %v, want ErrTxnAlreadyCommitted", err)
	}

	// Unknown txn commits are not found.
	if _, err := s.CommitTransaction("nope", "inst", nil, 0, 0); err != ErrTxnNotFound {
		t.Fatalf("unknown commit error = %v, want ErrTxnNotFound", err)
	}
}

func TestTransaction_NewTxnAbortsPreviousPending(t *testing.T) {
	s := New(1 << 20)
	ttl := time.Minute

	mzMustAppend(t, s, "txn-old", "inst", 0, []byte("old\n"), ttl)

	// Starting the new transaction discards the old unfinished one.
	mzMustAppend(t, s, "txn-new", "inst", 0, []byte("new\n"), ttl)

	// Old commit must fail as not-pending (handler maps to 404).
	if _, err := s.CommitTransaction("txn-old", "inst", fakeStatusFamily("inst", 100), 4, 1); err != ErrTxnNotPending {
		t.Fatalf("old commit error = %v, want ErrTxnNotPending", err)
	}

	// Old late chunks are rejected.
	if err := s.AppendChunk("txn-old", "inst", 1, []byte("later\n"), ttl); err != ErrTxnNotPending {
		t.Fatalf("old late chunk error = %v, want ErrTxnNotPending", err)
	}

	// New commit applies the newer value.
	out, err := s.CommitTransaction("txn-new", "inst", fakeStatusFamily("inst", 200), 4, 1)
	if err != nil || !out.Applied {
		t.Fatalf("new commit: out=%+v err=%v", out, err)
	}
	if got := s.GetInstanceStates()["inst"].CachedStatusFamily.Metric[0].Gauge.GetValue(); got != 200 {
		t.Fatalf("new value not applied: %v", got)
	}
}

func TestTransaction_FenceRejectsOlderCommitAfterNewerApplied(t *testing.T) {
	s := New(1 << 20)

	// An old chunked transaction is still pending (seq 1).
	mzMustAppend(t, s, "race-old", "inst", 0, []byte("old"), time.Hour)

	// A newer report reaches the instance through the single-shot path, which
	// allocates the next fence generation (seq 2) and applies immediately
	// without aborting the pending chunked txn.
	s.UpdateIngested("inst", fakeStatusFamily("inst", 2), 3, 1)

	// The delayed old commit reaches CommitTransaction while still pending but
	// loses the per-instance ordering fence.
	outOld, err := s.CommitTransaction("race-old", "inst", fakeStatusFamily("inst", 1), 3, 1)
	if err != ErrTxnSuperseded {
		t.Fatalf("old commit error = %v, want ErrTxnSuperseded (out=%+v)", err, outOld)
	}
	if !outOld.Superseded {
		t.Fatalf("outcome should be Superseded: %+v", outOld)
	}

	if got := s.GetInstanceStates()["inst"].CachedStatusFamily.Metric[0].Gauge.GetValue(); got != 2 {
		t.Fatalf("older commit overwrote newer value: got %v want 2", got)
	}

	// The losing txn is now a tombstone: a retry is rejected as not pending.
	if _, err := s.CommitTransaction("race-old", "inst", fakeStatusFamily("inst", 1), 3, 1); err != ErrTxnNotPending {
		t.Fatalf("retry of superseded txn error = %v, want ErrTxnNotPending", err)
	}
}

func TestTransaction_GCExpiryAndRecovery(t *testing.T) {
	s := New(1 << 20)
	ttl := 60 * time.Millisecond

	mzMustAppend(t, s, "expired-txn", "recovery", 0, []byte("stale\n"), ttl)

	// Wait for the TTL to elapse before the GC run.
	time.Sleep(90 * time.Millisecond)

	// GC finalizes the expired pending transaction.
	if n := s.cleanupStaging(); n != 1 {
		t.Fatalf("cleanup removed %d txns, want 1", n)
	}

	st := s.GetInstanceStates()["recovery"]
	if st.IngestStats.ExpiredTransactions != 1 {
		t.Fatalf("expired counter = %d, want 1", st.IngestStats.ExpiredTransactions)
	}

	// Expired txn commit is now a not-found style rejection.
	if _, err := s.CommitTransaction("expired-txn", "recovery", fakeStatusFamily("recovery", 1), 5, 1); err != ErrTxnNotPending {
		t.Fatalf("expired commit error = %v, want ErrTxnNotPending", err)
	}

	// Re-reporting with a fresh transaction establishes new state.
	mzMustAppend(t, s, "fresh-txn", "recovery", 0, []byte("fresh\n"), time.Minute)
	out, err := s.CommitTransaction("fresh-txn", "recovery", fakeStatusFamily("recovery", 88), 5, 1)
	if err != nil || !out.Applied {
		t.Fatalf("recovery commit: out=%+v err=%v", out, err)
	}

	got := s.GetInstanceStates()["recovery"].CachedStatusFamily.Metric[0].Gauge.GetValue()
	if got != 88 {
		t.Fatalf("recovery value = %v, want 88", got)
	}
}

func TestTransaction_InstancesAreIndependent(t *testing.T) {
	s := New(1 << 20)
	ttl := time.Minute

	mzMustAppend(t, s, "t-a", "alpha", 0, []byte("a\n"), ttl)
	mzMustAppend(t, s, "t-b", "beta", 0, []byte("b\n"), ttl)

	if _, err := s.CommitTransaction("t-a", "alpha", fakeStatusFamily("alpha", 1), 2, 1); err != nil {
		t.Fatalf("commit alpha: %v", err)
	}
	if _, err := s.CommitTransaction("t-b", "beta", fakeStatusFamily("beta", 2), 2, 1); err != nil {
		t.Fatalf("commit beta: %v", err)
	}

	states := s.GetInstanceStates()
	if got := states["alpha"].CachedStatusFamily.Metric[0].Gauge.GetValue(); got != 1 {
		t.Fatalf("alpha = %v want 1", got)
	}
	if got := states["beta"].CachedStatusFamily.Metric[0].Gauge.GetValue(); got != 2 {
		t.Fatalf("beta = %v want 2", got)
	}

	// Cross-instance hash/URL mismatch is rejected.
	if err := s.AppendChunk("t-a", "beta", 1, []byte("x"), ttl); err != ErrTxnInstanceMismatch {
		t.Fatalf("cross-instance chunk error = %v, want mismatch", err)
	}
}

func TestIsInstanceStale_SharedThresholdFormula(t *testing.T) {
	cfg := mzStaleTestConfig()
	now := time.Now()

	// interval 10s * multiplier 2 = 20s, min_age 30s -> threshold 30s.
	state := &InstanceState{
		ScrapeInterval:   10,
		LastIngestUpdate: now.Add(-31 * time.Second),
		IngestedFamilies: map[string]*dto.MetricFamily{"x": {}},
	}
	if !IsInstanceStale(state, cfg, now) {
		t.Fatal("expected stale at 31s with 30s floor")
	}

	state.LastIngestUpdate = now.Add(-29 * time.Second)
	if IsInstanceStale(state, cfg, now) {
		t.Fatal("expected fresh at 29s with 30s floor")
	}

	// multiplier dominates: interval 10 * 5 = 50s > min 30s.
	cfg2 := mzStaleTestConfig()
	cfg2.StaleMultiplier = 5
	state.ScrapeInterval = 10
	state.LastIngestUpdate = now.Add(-40 * time.Second)
	if IsInstanceStale(state, cfg2, now) {
		t.Fatal("expected fresh at 40s with 50s threshold")
	}
	state.LastIngestUpdate = now.Add(-51 * time.Second)
	if !IsInstanceStale(state, cfg2, now) {
		t.Fatal("expected stale at 51s")
	}
}

func mzMustAppend(t *testing.T, s *Storage, hash, instance string, seq int, data []byte, ttl time.Duration) {
	t.Helper()
	if err := s.AppendChunk(hash, instance, seq, data, ttl); err != nil {
		t.Fatalf("AppendChunk(%s): %v", hash, err)
	}
}
