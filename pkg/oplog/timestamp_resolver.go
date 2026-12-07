package oplog

import (
	"fmt"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"log"
	"sync"
	"time"
)

// A TimestampResolver decides on a timestamp from which to start reading an oplog from.
// A result may not be immediately available (see TimestampResolverEarliest), so it is returned in a channel.
type TimestampResolver interface {
	GetResumeTimestamp(candidateTs primitive.Timestamp, source string) chan primitive.Timestamp
}

// An oplog resume timestamp saved by a monstache instance
const TS_SOURCE_MONSTACHE = "monstache"

// An oplog resume timestamp taken from the last mongodb operation
const TS_SOURCE_OPLOG = "oplog"

// A simple resolver immediately returns a timestamp it's been given.
type TimestampResolverSimple struct{}

func (r TimestampResolverSimple) GetResumeTimestamp(candidateTs primitive.Timestamp, source string) chan primitive.Timestamp {
	tmpResultChan := make(chan primitive.Timestamp, 1)
	tmpResultChan <- candidateTs

	return tmpResultChan
}

// TimestampResolverEarliest waits until oplog resume timestamps have been queried from all the available mongodb shards, and returns an earliest one.
//
// All callers taking part in the same aggregation round are guaranteed to observe the very same
// timestamp. Callers that arrive before the aggregation is complete block until a result has been
// decided. Once decided, the result never changes: it is returned immediately to every subsequent
// caller and any report arriving afterwards is ignored.
//
// If one or more shards never report, waiters do not block forever. Once waitTimeout has elapsed
// since the first report, the earliest timestamp gathered so far is finalized and a warning
// containing the word "timeout" is logged. Reports arriving after such a timeout-based
// finalization are ignored.
type TimestampResolverEarliest struct {
	connectionsTotal   int
	connectionsQueried int
	earliestTs         primitive.Timestamp
	earliestTsSource   string
	// finalized is closed once the result has been decided and can no longer change.
	finalized chan struct{}
	finalTs   primitive.Timestamp
	// timeoutOnce starts the wait timeout lazily, when the first report arrives.
	timeoutOnce sync.Once
	waitTimeout time.Duration
	logger      *log.Logger
	m           sync.Mutex
}

// NewTimestampResolverEarliest builds a resolver expecting connectionsTotal shard reports.
//
// waitTimeout bounds how long callers wait for shards that never report. A non-positive value
// disables the timeout and callers wait until every shard has reported.
func NewTimestampResolverEarliest(connectionsTotal int, waitTimeout time.Duration, logger *log.Logger) *TimestampResolverEarliest {
	return &TimestampResolverEarliest{
		connectionsTotal: connectionsTotal,
		finalized:        make(chan struct{}),
		waitTimeout:      waitTimeout,
		logger:           logger,
	}
}

// Returns a channel from which an earliest resume timestamp can be received.
//
// The channel only ever yields the single, immutable result of this aggregation round. Before the
// result is decided the receive blocks; afterwards it returns immediately.
func (resolver *TimestampResolverEarliest) GetResumeTimestamp(candidateTs primitive.Timestamp, source string) chan primitive.Timestamp {
	resolver.m.Lock()

	if resolver.isFinalized() {
		// an earliest timestamp is already calculated and can no longer change,
		// so it is just returned in a temporary channel
		resolver.logger.Printf(
			"Earliest oplog resume timestamp is already calculated: %s",
			tsToString(resolver.finalTs),
		)
		resolver.m.Unlock()
		tmpResultChan := make(chan primitive.Timestamp, 1)
		tmpResultChan <- resolver.finalTs
		return tmpResultChan
	}

	resolver.connectionsQueried++
	resolver.updateEarliestTs(source, candidateTs)

	// start the deadline on the very first report so that a shard which never reports
	// cannot leave the waiters blocked forever
	resolver.timeoutOnce.Do(resolver.startTimeoutWatcher)

	// if this function has been called for every mongodb connection,
	// then a final earliest resume timestamp can be returned to every caller
	if resolver.connectionsQueried >= resolver.connectionsTotal {
		resolver.finalizeLocked(
			"Earliest oplog resume timestamp calculated: %s, source: %s",
		)
	}

	resolver.m.Unlock()

	// every caller waits on the same signal and therefore observes the same result
	resultChan := make(chan primitive.Timestamp, 1)
	go func() {
		<-resolver.finalized
		resolver.m.Lock()
		resultChan <- resolver.finalTs
		resolver.m.Unlock()
	}()
	return resultChan
}

// isFinalized reports whether the result has already been decided. Callers must hold the mutex.
func (resolver *TimestampResolverEarliest) isFinalized() bool {
	select {
	case <-resolver.finalized:
		return true
	default:
		return false
	}
}

// finalizeLocked freezes the current earliest timestamp as the immutable result and unblocks every
// waiting caller. It is a no-op when a result was already decided (for example when the timeout
// fires at the same time as the last report). Callers must hold the mutex.
func (resolver *TimestampResolverEarliest) finalizeLocked(format string) {
	if resolver.isFinalized() {
		return
	}
	resolver.finalTs = resolver.earliestTs
	if format != "" {
		resolver.logger.Printf(format, tsToString(resolver.finalTs), resolver.earliestTsSource)
	}
	close(resolver.finalized)
}

// startTimeoutWatcher finalizes the result with the earliest timestamp gathered so far if not all
// shards have reported within waitTimeout.
func (resolver *TimestampResolverEarliest) startTimeoutWatcher() {
	if resolver.waitTimeout <= 0 {
		return
	}
	go func() {
		timer := time.NewTimer(resolver.waitTimeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			resolver.m.Lock()
			if !resolver.isFinalized() {
				resolver.logger.Printf(
					"timeout waiting for %d of %d mongodb shard(s) to report an oplog resume "+
						"timestamp after %s; finalizing with the earliest timestamp gathered so far: %s",
					resolver.connectionsTotal-resolver.connectionsQueried,
					resolver.connectionsTotal,
					resolver.waitTimeout,
					tsToString(resolver.earliestTs),
				)
				resolver.finalizeLocked("")
			}
			resolver.m.Unlock()
		case <-resolver.finalized:
			// the aggregation completed normally before the deadline, nothing to do
		}
	}()
}

// Updates a timestamp to resume syncing from
func (resolver *TimestampResolverEarliest) updateEarliestTs(source string, candidateTs primitive.Timestamp) {
	// a timestamp from oplog has a lower priority
	if resolver.earliestTsSource == TS_SOURCE_MONSTACHE && source == TS_SOURCE_OPLOG {
		return
	}

	// a timestamp from monstache has a higher priority,
	// and among timestamps from the same source, the earlier is preferred
	if resolver.earliestTs.T == 0 ||
		(resolver.earliestTsSource == TS_SOURCE_OPLOG && source == TS_SOURCE_MONSTACHE) ||
		(primitive.CompareTimestamp(candidateTs, resolver.earliestTs) < 0) {
		resolver.logger.Printf(
			"Candidate resume timestamp: %s, source: %s",
			tsToString(candidateTs),
			source,
		)
		resolver.earliestTs = candidateTs
		resolver.earliestTsSource = source
	}
}

// Converts a bson timestamp to string
func tsToString(ts primitive.Timestamp) string {
	return fmt.Sprintf(
		"%s, I=%d",
		time.Unix(int64(ts.T), 0).Format(time.RFC3339),
		ts.I,
	)
}
