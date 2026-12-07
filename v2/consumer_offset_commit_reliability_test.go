package liftbridge

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	proto "github.com/liftbridge-io/liftbridge-api/v2/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// This file covers the recoverable offset-commit semantics required by the
// consumer group client:
//   - a single sweep commits every advanced partition even when some fail, and
//     failed partitions are retried by later Checkpoint calls / auto cycles;
//   - successfully committed partitions are not re-sent while their position is
//     unchanged;
//   - Close stops the auto-commit loop, performs/awaits the final drain and
//     returns commit failures to the caller, and no SetCursor request is
//     issued after Close returns;
//   - concurrent position advancement and checkpoint sweeps produce
//     per-partition non-decreasing committed offsets.
//
// All tests run against the real gRPC mock server chain (the same mockAPI used
// by the package's existing tests); ocrCursorAPI only adds per-partition
// failure injection on top of it.

// ocrCursorAPI wraps mockAPI and injects SetCursor failures for selected
// partitions. Every request is still recorded by the embedded mock so tests
// can inspect the exact request sequence.
type ocrCursorAPI struct {
	*mockAPI

	failMu               sync.Mutex
	failLeft             map[int32]int // remaining failing calls for each partition
	failAlways           bool
	failFirstCall        bool // fail only the very next SetCursor call
	firstFailureRecorded bool
	firstFailedPartition int32
	hook                 func(*proto.SetCursorRequest)
	failures             atomic.Int64
}

func (a *ocrCursorAPI) SetCursor(ctx context.Context, in *proto.SetCursorRequest) (
	*proto.SetCursorResponse, error) {

	if a.hook != nil {
		a.hook(in)
	}

	a.failMu.Lock()
	fail := a.failAlways || a.failLeft[in.Partition] > 0 ||
		(a.failFirstCall && !a.firstFailureRecorded)
	if a.failLeft[in.Partition] > 0 {
		a.failLeft[in.Partition]--
	}
	if a.failFirstCall && !a.firstFailureRecorded {
		a.firstFailureRecorded = true
		a.firstFailedPartition = in.Partition
	}
	a.failMu.Unlock()

	if fail {
		a.failures.Add(1)
		// Record the request through the shared mock (and let it build the
		// normal success response), then surface an injected gRPC error to
		// the client. codes.Internal is not retried by the client's resilient
		// leader RPC, so each injected failure corresponds to one request.
		_, _ = a.mockAPI.SetCursor(ctx, in)
		return nil, status.Error(codes.Internal, fmt.Sprintf(
			"ocr injected SetCursor failure for stream %s partition %d offset %d",
			in.Stream, in.Partition, in.Offset))
	}
	return a.mockAPI.SetCursor(ctx, in)
}

func (a *ocrCursorAPI) ocrFirstFailedPartition() int32 {
	a.failMu.Lock()
	defer a.failMu.Unlock()
	return a.firstFailedPartition
}

func (a *ocrCursorAPI) snapshotSetCursorRequests() []*proto.SetCursorRequest {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]*proto.SetCursorRequest, len(a.setCursorRequests))
	copy(out, a.setCursorRequests)
	return out
}

// ocrHarness bundles a mock server, a connected client and a subscribed
// consumer with a multi-partition assignment.
type ocrHarness struct {
	t       *testing.T
	api     *ocrCursorAPI
	port    int
	client  Client
	cons    *Consumer
	groupID string
}

func newOCRHarness(t *testing.T, partitionMap map[string][]int32,
	messages []*proto.Message, opts ...ConsumerOption) *ocrHarness {

	t.Helper()

	api := &ocrCursorAPI{
		mockAPI:  newMockAPI(),
		failLeft: map[int32]int{},
	}
	srv := grpc.NewServer()
	proto.RegisterAPIServer(srv, api)

	listener, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(listener) }()

	port := listener.Addr().(*net.TCPAddr).Port
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		conn, dialErr := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if dialErr == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(time.Millisecond)
	}
	t.Cleanup(srv.Stop)

	const groupID = "ocr-commit-group"
	const cursorStream = "__cursors"

	streamMetadata := []*proto.StreamMetadata{{
		Name: cursorStream,
		Partitions: map[int32]*proto.PartitionMetadata{
			0: {Id: 0, Leader: "a", Replicas: []string{"a"}, Isr: []string{"a"}},
		},
	}}
	assignments := make([]*proto.PartitionAssignment, 0, len(partitionMap))
	streamNames := make([]string, 0, len(partitionMap))
	for stream, partitions := range partitionMap {
		partMeta := make(map[int32]*proto.PartitionMetadata, len(partitions))
		for _, p := range partitions {
			partMeta[p] = &proto.PartitionMetadata{
				Id: p, Leader: "a", Replicas: []string{"a"}, Isr: []string{"a"},
			}
		}
		streamMetadata = append(streamMetadata, &proto.StreamMetadata{
			Name:       stream,
			Partitions: partMeta,
		})
		assignments = append(assignments, &proto.PartitionAssignment{
			Stream:     stream,
			Partitions: partitions,
		})
		streamNames = append(streamNames, stream)
	}

	metadataResp := &proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id:   "a",
			Host: "localhost",
			Port: int32(port),
		}},
		StreamMetadata: streamMetadata,
		GroupMetadata: []*proto.ConsumerGroupMetadata{{
			GroupId:     groupID,
			Coordinator: "a",
			Epoch:       42,
		}},
	}
	api.SetupMockFetchMetadataResponse(metadataResp)
	api.SetupMockJoinConsumerGroupResponse(&proto.JoinConsumerGroupResponse{
		Coordinator:        "a",
		Epoch:              42,
		ConsumerTimeout:    int64(time.Hour),
		CoordinatorTimeout: int64(time.Hour),
	})
	api.SetupMockFetchConsumerGroupAssignmentsResponse(&proto.FetchConsumerGroupAssignmentsResponse{
		Epoch:       42,
		Assignments: assignments,
	})
	api.SetupMockFetchCursorRequestsResponse(&proto.FetchCursorResponse{Offset: -1})
	api.SetupMockSetCursorResponse(&proto.SetCursorResponse{})
	api.SetupMockLeaveConsumerGroupResponse(&proto.LeaveConsumerGroupResponse{})
	if messages != nil {
		api.SetupMockSubscribeMessages(messages)
	}

	cl, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })

	consumerOpts := append([]ConsumerOption{ConsumerID("ocr-consumer")}, opts...)
	cons, err := cl.CreateConsumer(groupID, consumerOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cons.Close() })

	subCtx, cancelSub := context.WithCancel(context.Background())
	t.Cleanup(cancelSub)
	err = cons.Subscribe(subCtx, streamNames, func(msg *Message, handlerErr error) {
		if handlerErr != nil {
			t.Errorf("unexpected consumer handler error: %v", handlerErr)
		}
	})
	require.NoError(t, err)

	return &ocrHarness{
		t:       t,
		api:     api,
		port:    port,
		client:  cl,
		cons:    cons,
		groupID: groupID,
	}
}

// ocrWaitSubscriptions waits until subscriptions for all given keys exist and
// returns the current subscription map.
func (h *ocrHarness) ocrWaitSubscriptions(keys ...string) map[string]*subscription {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got := make(map[string]*subscription)
		h.cons.subscriptions.Range(func(key, value interface{}) bool {
			got[key.(string)] = value.(*subscription)
			return true
		})
		all := true
		for _, key := range keys {
			if _, ok := got[key]; !ok {
				all = false
				break
			}
		}
		if all {
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.t.Fatalf("timed out waiting for subscriptions %v", keys)
	return nil
}

func ocrWaitOffset(t *testing.T, sub *subscription, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt64(&sub.offset) == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for offset %d (current %d)",
		want, atomic.LoadInt64(&sub.offset))
}

func ocrWaitCommitted(t *testing.T, sub *subscription, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt64(&sub.lastCommittedOffset) == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for committed offset %d (current %d)",
		want, atomic.LoadInt64(&sub.lastCommittedOffset))
}

// ocrRequestsByPartition groups recorded SetCursor offsets by
// "stream/partition" in request order.
func ocrRequestsByPartition(reqs []*proto.SetCursorRequest) map[string][]int64 {
	out := make(map[string][]int64)
	for _, req := range reqs {
		key := fmt.Sprintf("%s/%d", req.Stream, req.Partition)
		out[key] = append(out[key], req.Offset)
	}
	return out
}

// A1/A2/A6: a sweep attempts every advanced partition even when the first
// SetCursor fails; the failed partition is retried on the next Checkpoint and
// succeeds; the successful partition is not re-sent while its position is
// unchanged. This drives positions through the real mock Subscribe message
// stream and the Consumer's wrapHandler offset tracking across two partitions.
func TestConsumerOffsetCommit_PartialFailureRetrySuccess(t *testing.T) {
	partitionMap := map[string][]int32{"foo": {0, 1}}
	messages := []*proto.Message{
		{Offset: 100, Stream: "foo", Partition: 0},
		{Offset: 200, Stream: "foo", Partition: 1},
	}
	h := newOCRHarness(t, partitionMap, messages, AutoCheckpoint(0))

	subs := h.ocrWaitSubscriptions("foo-0", "foo-1")
	ocrWaitOffset(t, subs["foo-0"], 100)
	ocrWaitOffset(t, subs["foo-1"], 200)

	expectedOffset := map[int32]int64{0: 100, 1: 200}

	// Fail the very first SetCursor of the sweep no matter which partition the
	// implementation visits first. This deterministically exposes the
	// short-circuit behavior where the remaining partitions are skipped.
	h.api.failMu.Lock()
	h.api.failFirstCall = true
	h.api.failMu.Unlock()

	// First manual checkpoint: it must return the failure but still attempt
	// both partitions in the same sweep.
	err := h.cons.Checkpoint(context.Background())
	require.Error(t, err)
	require.Equal(t, int64(1), h.api.failures.Load())

	failedPartition := h.api.ocrFirstFailedPartition()
	require.Contains(t, map[int32]bool{0: true, 1: true}, failedPartition)
	failedOffset := expectedOffset[failedPartition]
	otherPartition := int32(1)
	if failedPartition == 1 {
		otherPartition = 0
	}
	otherOffset := expectedOffset[otherPartition]

	reqs := h.api.snapshotSetCursorRequests()
	byPartition := ocrRequestsByPartition(reqs)
	// The recoverable sweep covers every advanced partition.
	require.Len(t, reqs, 2, "one failing partition must not skip the others")
	require.ElementsMatch(t, []int32{0, 1},
		[]int32{reqs[0].Partition, reqs[1].Partition})
	require.Equal(t, []int64{failedOffset},
		byPartition[fmt.Sprintf("foo/%d", failedPartition)],
		"failed partition request is still recorded and attempted")
	require.Equal(t, []int64{otherOffset},
		byPartition[fmt.Sprintf("foo/%d", otherPartition)],
		"other partition must still be committed after a sibling failure")
	require.Equal(t, int64(-1),
		atomic.LoadInt64(&subs[fmt.Sprintf("foo-%d", failedPartition)].lastCommittedOffset),
		"failed partition watermark must not advance")
	require.Equal(t, otherOffset,
		atomic.LoadInt64(&subs[fmt.Sprintf("foo-%d", otherPartition)].lastCommittedOffset))

	// Second checkpoint: only the failed partition is retried and succeeds.
	require.NoError(t, h.cons.Checkpoint(context.Background()))
	reqs = h.api.snapshotSetCursorRequests()
	byPartition = ocrRequestsByPartition(reqs)
	require.Equal(t, []int64{failedOffset, failedOffset},
		byPartition[fmt.Sprintf("foo/%d", failedPartition)],
		"failed partition is re-submitted on the next Checkpoint")
	require.Equal(t, []int64{otherOffset},
		byPartition[fmt.Sprintf("foo/%d", otherPartition)],
		"already successful partition is not re-committed")
	require.Equal(t, int64(1), h.api.failures.Load())
	require.Equal(t, failedOffset,
		atomic.LoadInt64(&subs[fmt.Sprintf("foo-%d", failedPartition)].lastCommittedOffset))

	// A further checkpoint with no position advancement sends nothing new.
	require.NoError(t, h.cons.Checkpoint(context.Background()))
	require.Len(t, h.api.snapshotSetCursorRequests(), len(reqs))

	// Normal close succeeds and leaves the group exactly once.
	require.NoError(t, h.cons.Close())
	require.Len(t, h.api.GetLeaveConsumerGroupRequests(), 1)
}

// A3: the automatic checkpoint loop retries a partition whose first commit
// failed on a later cycle.
func TestConsumerOffsetCommit_AutoLoopRetriesFailedPartition(t *testing.T) {
	h := newOCRHarness(t, map[string][]int32{"foo": {0, 1}}, nil,
		AutoCheckpoint(40*time.Millisecond))
	subs := h.ocrWaitSubscriptions("foo-0", "foo-1")

	// Arm the one-shot failure before advancing positions so the first cycle
	// that sees pending work deterministically hits it.
	h.api.failMu.Lock()
	h.api.failLeft[0] = 1
	h.api.failMu.Unlock()

	atomic.StoreInt64(&subs["foo-0"].offset, 300)
	atomic.StoreInt64(&subs["foo-1"].offset, 400)

	// Both partitions reach their committed watermarks; the injected failure
	// happened exactly once and the auto loop recovered.
	ocrWaitCommitted(t, subs["foo-0"], 300)
	ocrWaitCommitted(t, subs["foo-1"], 400)
	require.Eventually(t, func() bool {
		return h.api.failures.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)

	// Several more cycles must not produce additional failures or duplicate
	// commits for the unchanged positions.
	requestCount := len(h.api.snapshotSetCursorRequests())
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, int64(1), h.api.failures.Load())
	require.Len(t, h.api.snapshotSetCursorRequests(), requestCount)

	reqs := h.api.snapshotSetCursorRequests()
	byPartition := ocrRequestsByPartition(reqs)
	require.Contains(t, byPartition["foo/0"], int64(300))
	require.Contains(t, byPartition["foo/1"], int64(400))

	require.NoError(t, h.cons.Close())
}

// A5 plus the post-close Checkpoint gate: if the final drain fails, Close
// returns the error; every partition was attempted; Leave still happens; and
// a Checkpoint after Close is rejected without issuing SetCursor.
func TestConsumerOffsetCommit_CloseReturnsCommitError(t *testing.T) {
	h := newOCRHarness(t, map[string][]int32{"foo": {0, 1}}, nil,
		AutoCheckpoint(0))
	subs := h.ocrWaitSubscriptions("foo-0", "foo-1")
	atomic.StoreInt64(&subs["foo-0"].offset, 11)
	atomic.StoreInt64(&subs["foo-1"].offset, 22)

	h.api.failMu.Lock()
	h.api.failAlways = true
	h.api.failMu.Unlock()

	closeErr := make(chan error, 1)
	go func() { closeErr <- h.cons.Close() }()
	select {
	case err := <-closeErr:
		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to commit")
		require.Contains(t, err.Error(), "partition 0")
		require.Contains(t, err.Error(), "partition 1")
	case <-time.After(10 * time.Second):
		t.Fatal("Close hung while the final commit was failing")
	}

	// The final drain attempted both partitions despite the failures.
	reqs := h.api.snapshotSetCursorRequests()
	byPartition := ocrRequestsByPartition(reqs)
	require.Equal(t, []int64{11}, byPartition["foo/0"])
	require.Equal(t, []int64{22}, byPartition["foo/1"])
	require.Equal(t, int64(2), h.api.failures.Load())

	// The consumer still leaves the group.
	require.Len(t, h.api.GetLeaveConsumerGroupRequests(), 1)

	// Checkpoint after Close returns an error and must not send a commit.
	before := len(h.api.snapshotSetCursorRequests())
	require.Error(t, h.cons.Checkpoint(context.Background()))
	require.Len(t, h.api.snapshotSetCursorRequests(), before)

	// Close is idempotent.
	require.NoError(t, h.cons.Close())
}

// A4: with auto checkpointing enabled, Close completes the final drain and no
// SetCursor request appears after Close returns, even when the auto interval
// is very short.
func TestConsumerOffsetCommit_CloseDrainsAndNoRequestsAfterClose(t *testing.T) {
	h := newOCRHarness(t, map[string][]int32{"foo": {0, 1}}, nil,
		AutoCheckpoint(20*time.Millisecond))
	subs := h.ocrWaitSubscriptions("foo-0", "foo-1")

	// First let the auto loop persist an initial position.
	atomic.StoreInt64(&subs["foo-0"].offset, 500)
	atomic.StoreInt64(&subs["foo-1"].offset, 600)
	ocrWaitCommitted(t, subs["foo-0"], 500)
	ocrWaitCommitted(t, subs["foo-1"], 600)

	// Advance again immediately before Close so the shutdown drain has
	// pending work (or the last auto cycle commits it first).
	atomic.StoreInt64(&subs["foo-0"].offset, 700)
	atomic.StoreInt64(&subs["foo-1"].offset, 800)

	require.NoError(t, h.cons.Close())

	// The advanced positions are durably tracked as committed.
	require.Equal(t, int64(700), atomic.LoadInt64(&subs["foo-0"].lastCommittedOffset))
	require.Equal(t, int64(800), atomic.LoadInt64(&subs["foo-1"].lastCommittedOffset))

	// Observation window spanning many auto intervals: the request count must
	// stay frozen after Close.
	postClose := h.api.snapshotSetCursorRequests()
	countAtClose := len(postClose)
	time.Sleep(500 * time.Millisecond)
	require.Len(t, h.api.snapshotSetCursorRequests(), countAtClose)

	byPartition := ocrRequestsByPartition(postClose)
	require.Equal(t, int64(700), byPartition["foo/0"][len(byPartition["foo/0"])-1])
	require.Equal(t, int64(800), byPartition["foo/1"][len(byPartition["foo/1"])-1])
	require.Len(t, h.api.GetLeaveConsumerGroupRequests(), 1)
}

// A7: message-position advancement (here modeled by the same atomic offset
// stores wrapHandler performs) and many concurrent Checkpoint sweeps interleave
// for a sustained window. For every partition the offsets observed by
// SetCursor must be non-decreasing in request order; the final positions must
// all be committed. A non-serializing implementation can record a stale
// snapshot after a newer one and fail this check.
func TestConsumerOffsetCommit_MonotonicUnderConcurrentAdvance(t *testing.T) {
	h := newOCRHarness(t, map[string][]int32{"foo": {0, 1, 2}}, nil,
		AutoCheckpoint(0))
	keys := []string{"foo-0", "foo-1", "foo-2"}
	subs := h.ocrWaitSubscriptions(keys...)

	for _, key := range keys {
		atomic.StoreInt64(&subs[key].offset, 0)
	}

	stop := make(chan struct{})
	var runners sync.WaitGroup

	// Three tight writers continuously publish monotonically increasing
	// offsets, mirroring wrapHandler's atomic store of message offsets.
	for _, key := range keys {
		sub := subs[key]
		runners.Add(1)
		go func(sub *subscription) {
			defer runners.Done()
			var next int64
			for {
				select {
				case <-stop:
					atomic.StoreInt64(&sub.offset, next)
					return
				default:
				}
				next++
				atomic.StoreInt64(&sub.offset, next)
			}
		}(sub)
	}

	// Eight concurrent checkpoint callers keep sweeping while positions move.
	for i := 0; i < 8; i++ {
		runners.Add(1)
		go func() {
			defer runners.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = h.cons.Checkpoint(context.Background())
			}
		}()
	}

	// Sustain the interleaving long enough for stale/new request reorderings
	// to occur in an unsynchronized implementation.
	time.Sleep(1 * time.Second)
	close(stop)
	runners.Wait()

	// One final serial sweep persists the exact published positions.
	require.NoError(t, h.cons.Checkpoint(context.Background()))
	require.Zero(t, h.api.failures.Load())

	reqs := h.api.snapshotSetCursorRequests()
	byPartition := ocrRequestsByPartition(reqs)
	for _, p := range []int32{0, 1, 2} {
		partKey := fmt.Sprintf("foo/%d", p)
		offsets := byPartition[partKey]
		require.NotEmpty(t, offsets, "partition %d never committed", p)
		for i := 1; i < len(offsets); i++ {
			require.GreaterOrEqual(t, offsets[i], offsets[i-1],
				"partition %d commit offsets regressed at request %d: %d after %d (total %d requests)",
				p, i, offsets[i], offsets[i-1], len(offsets))
		}
		finalOffset := atomic.LoadInt64(&subs["foo-"+fmt.Sprint(p)].offset)
		require.Equal(t, finalOffset, offsets[len(offsets)-1],
			"partition %d last committed request does not match final position", p)
		require.Equal(t, finalOffset,
			atomic.LoadInt64(&subs["foo-"+fmt.Sprint(p)].lastCommittedOffset))
	}

	require.NoError(t, h.cons.Close())
}

// A8 state gate: Checkpoint on a consumer that has never subscribed (and a
// Checkpoint after Close) returns an error and never issues a SetCursor
// request. Close on a never-subscribed consumer still leaves the group.
func TestConsumerOffsetCommit_CheckpointRejectedWithoutSubscription(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)

	server.SetupMockFetchMetadataResponse(&proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{
			Id: "a", Host: "localhost", Port: int32(port),
		}},
	})
	server.SetupMockSetCursorResponse(&proto.SetCursorResponse{})
	server.SetupMockLeaveConsumerGroupResponse(&proto.LeaveConsumerGroupResponse{})

	cl, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer cl.Close()

	cons, err := cl.CreateConsumer("ocr-no-sub-group", ConsumerID("ocr-no-sub-consumer"))
	require.NoError(t, err)

	err = cons.Checkpoint(context.Background())
	require.Error(t, err)
	require.Empty(t, server.GetSetCursorRequests())

	require.NoError(t, cons.Close())
	require.Len(t, server.GetLeaveConsumerGroupRequests(), 1)

	err = cons.Checkpoint(context.Background())
	require.Error(t, err)
	require.Empty(t, server.GetSetCursorRequests())
}
