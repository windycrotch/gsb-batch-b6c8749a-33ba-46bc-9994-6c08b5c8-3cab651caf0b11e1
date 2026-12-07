package oplog

import (
	"bytes"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"log"
	"os"
	"sync"
	"testing"
	"time"
)

// Tests an earliest timestamp resolver with 3 mongodb shards
func TestTimestampResolverEarliest_GetResumeTimestamp_ThreeShards(t *testing.T) {
	resolver := NewTimestampResolverEarliest(3, 0, log.New(os.Stdout, "INFO ", log.Flags()))

	chanB := resolver.GetResumeTimestamp(
		// this value is not an expected result,
		// because values with source=monstache have a higher priority
		primitive.Timestamp{
			T: 3,
			I: 1,
		},
		TS_SOURCE_OPLOG,
	)
	chanC := resolver.GetResumeTimestamp(
		// this value is not an expected result,
		// because it's larger than the next one
		primitive.Timestamp{
			T: 10000,
			I: 10050,
		},
		TS_SOURCE_MONSTACHE,
	)
	chanA := resolver.GetResumeTimestamp(
		// this is  an expected result
		primitive.Timestamp{
			T: 10,
			I: 15,
		},
		TS_SOURCE_MONSTACHE,
	)

	resultA := <-chanA
	resultB := <-chanB
	resultC := <-chanC

	if resultA.T != 10 || resultA.I != 15 {
		t.Fatalf(
			"Expected an earliest timestamp to be 10.15, got %d.%d",
			resultA.T,
			resultA.I,
		)
	}

	if !resultB.Equal(resultA) || !resultC.Equal(resultA) {
		t.Fatalf(
			"An earliest timestamp must be consistent for all callers",
		)
	}

	repeatedCallResult := <-resolver.GetResumeTimestamp(primitive.Timestamp{
		T: 1,
		I: 1,
	}, TS_SOURCE_OPLOG)
	if !repeatedCallResult.Equal(resultA) {
		t.Fatalf(
			"A repeated call to GetResumeTimestamp must return a previously calculated timestamp; got %d.%d.",
			repeatedCallResult.T,
			repeatedCallResult.I,
		)
	}
}

// Tests an earliest timestamp resolver with a single mongodb shard
func TestTimestampResolverEarliest_GetResumeTimestamp_SingleShard(t *testing.T) {
	resolver := NewTimestampResolverEarliest(1, 0, log.New(os.Stdout, "INFO ", log.Flags()))

	result := <-resolver.GetResumeTimestamp(primitive.Timestamp{
		T: 1000,
		I: 3,
	}, TS_SOURCE_OPLOG)

	if result.T != 1000 || result.I != 3 {
		t.Fatalf(
			"Expected an earliest timestamp to be 1000.3, got %d.%d",
			result.T,
			result.I,
		)
	}
}

// Tests that shards reporting concurrently all observe the very same timestamp, while the
// monstache-over-oplog priority and the earlier-of-the-same-source rule keep holding.
func TestTimestampResolverEarliest_GetResumeTimestamp_ConcurrentAggregation(t *testing.T) {
	resolver := NewTimestampResolverEarliest(3, 0, log.New(os.Stdout, "INFO ", log.Flags()))

	expected := primitive.Timestamp{T: 50, I: 2}

	reports := []struct {
		ts     primitive.Timestamp
		source string
	}{
		// monstache candidate, later than the expected one
		{primitive.Timestamp{T: 100, I: 1}, TS_SOURCE_MONSTACHE},
		// earlier clock value but lower-priority source: must be ignored
		{primitive.Timestamp{T: 5, I: 1}, TS_SOURCE_OPLOG},
		// earliest monstache candidate: this is the expected result
		{expected, TS_SOURCE_MONSTACHE},
	}

	results := make([]primitive.Timestamp, len(reports))
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i, report := range reports {
		wg.Add(1)
		go func(i int, report struct {
			ts     primitive.Timestamp
			source string
		}) {
			defer wg.Done()
			<-start
			results[i] = <-resolver.GetResumeTimestamp(report.ts, report.source)
		}(i, report)
	}

	close(start)
	wg.Wait()

	for i, result := range results {
		if !result.Equal(expected) {
			t.Fatalf("caller %d got %d.%d, expected all callers to get %d.%d",
				i, result.T, result.I, expected.T, expected.I)
		}
	}

	// once finalized a repeated call must return the same result without blocking
	select {
	case repeated := <-resolver.GetResumeTimestamp(primitive.Timestamp{T: 1, I: 0}, TS_SOURCE_MONSTACHE):
		if !repeated.Equal(expected) {
			t.Fatalf("repeated call got %d.%d, expected %d.%d",
				repeated.T, repeated.I, expected.T, expected.I)
		}
	default:
		t.Fatal("a repeated call after finalization must return the result immediately")
	}
}

// Tests that a caller arriving before the aggregation is complete blocks instead of getting a
// premature result.
func TestTimestampResolverEarliest_GetResumeTimestamp_WaitsUntilComplete(t *testing.T) {
	resolver := NewTimestampResolverEarliest(2, 0, log.New(os.Stdout, "INFO ", log.Flags()))

	waitingChan := resolver.GetResumeTimestamp(primitive.Timestamp{T: 100, I: 1}, TS_SOURCE_OPLOG)

	// no result must be available while a shard has still to report
	select {
	case premature := <-waitingChan:
		t.Fatalf("got a premature result %d.%d before the aggregation completed", premature.T, premature.I)
	default:
	}

	expected := primitive.Timestamp{T: 10, I: 2}
	resolver.GetResumeTimestamp(expected, TS_SOURCE_MONSTACHE)

	select {
	case result := <-waitingChan:
		if !result.Equal(expected) {
			t.Fatalf("got %d.%d, expected %d.%d", result.T, result.I, expected.T, expected.I)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the waiting caller was not unblocked once the aggregation completed")
	}
}

// Tests that a shard which never reports does not block waiters forever: after the configured
// wait timeout the earliest timestamp gathered so far is finalized, a "timeout" warning is
// logged, and reports arriving afterwards can no longer change the result.
func TestTimestampResolverEarliest_GetResumeTimestamp_TimeoutAndLateReport(t *testing.T) {
	var logBuffer bytes.Buffer
	resolver := NewTimestampResolverEarliest(3, 100*time.Millisecond, log.New(&logBuffer, "INFO ", log.Flags()))

	expected := primitive.Timestamp{T: 10, I: 1}
	chanA := resolver.GetResumeTimestamp(expected, TS_SOURCE_MONSTACHE)
	chanB := resolver.GetResumeTimestamp(primitive.Timestamp{T: 5, I: 9}, TS_SOURCE_OPLOG)

	// the third shard never reports; both waiters must be unblocked by the timeout
	for i, ch := range []chan primitive.Timestamp{chanA, chanB} {
		select {
		case result := <-ch:
			if !result.Equal(expected) {
				t.Fatalf("caller %d got %d.%d after timeout, expected %d.%d",
					i, result.T, result.I, expected.T, expected.I)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("caller %d stayed blocked past the wait timeout", i)
		}
	}

	if !bytes.Contains(logBuffer.Bytes(), []byte("timeout")) {
		t.Fatalf("expected a log warning containing \"timeout\", got: %q", logBuffer.String())
	}

	// a late report carrying an earlier timestamp must be ignored and never rewrite the result
	late := resolver.GetResumeTimestamp(primitive.Timestamp{T: 1, I: 0}, TS_SOURCE_MONSTACHE)
	select {
	case result := <-late:
		if !result.Equal(expected) {
			t.Fatalf("late report rewrote the result to %d.%d, expected it to stay %d.%d",
				result.T, result.I, expected.T, expected.I)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a call after the timeout-based finalization must return the result immediately")
	}

	// and any further repeated call keeps observing the same immutable result
	repeated := resolver.GetResumeTimestamp(primitive.Timestamp{T: 0, I: 0}, TS_SOURCE_OPLOG)
	select {
	case result := <-repeated:
		if !result.Equal(expected) {
			t.Fatalf("repeated call got %d.%d, expected %d.%d",
				result.T, result.I, expected.T, expected.I)
		}
	default:
		t.Fatal("a repeated call after finalization must return the result immediately")
	}
}

// Tests that the timeout path still finalizes correctly when only a single shard ever reports.
func TestTimestampResolverEarliest_GetResumeTimestamp_TimeoutSingleReport(t *testing.T) {
	var logBuffer bytes.Buffer
	resolver := NewTimestampResolverEarliest(2, 100*time.Millisecond, log.New(&logBuffer, "INFO ", log.Flags()))

	expected := primitive.Timestamp{T: 42, I: 7}
	start := time.Now()
	var result primitive.Timestamp
	select {
	case result = <-resolver.GetResumeTimestamp(expected, TS_SOURCE_MONSTACHE):
	case <-time.After(2 * time.Second):
		t.Fatal("the caller stayed blocked past the wait timeout")
	}

	if !result.Equal(expected) {
		t.Fatalf("got %d.%d, expected %d.%d", result.T, result.I, expected.T, expected.I)
	}
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond {
		t.Fatalf("result returned after %s, expected it to wait for the timeout", elapsed)
	}
	if !bytes.Contains(logBuffer.Bytes(), []byte("timeout")) {
		t.Fatalf("expected a log warning containing \"timeout\", got: %q", logBuffer.String())
	}
}
