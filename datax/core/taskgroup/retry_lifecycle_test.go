// Copyright 2020 the go-etl Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package taskgroup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Breeze0806/go-etl/config"
	coreconst "github.com/Breeze0806/go-etl/datax/common/config/core"
	"github.com/Breeze0806/go-etl/datax/common/plugin"
	"github.com/Breeze0806/go-etl/datax/common/plugin/loader"
	"github.com/Breeze0806/go-etl/datax/common/spi/reader"
	"github.com/Breeze0806/go-etl/datax/common/spi/writer"
	"github.com/Breeze0806/go-etl/datax/core/transport/exchange"
	"github.com/Breeze0806/go-etl/element"
)

// This file covers the retry / single-executor / drain semantics of a task
// group with in-memory mock plugins only. No external database or network is
// required.

const (
	lifecycleReaderName = "lifecycleRetryReader"
	lifecycleWriterName = "lifecycleRetryWriter"
)

var errLifecycleWriteFailed = errors.New("lifecycle: simulated batch write failure")

// lifecycleRecorder collects concurrency and accounting observations for one
// task id across all of its attempts.
type lifecycleRecorder struct {
	readerAttempts  atomic.Int64
	writerAttempts  atomic.Int64
	readerActive    atomic.Int64
	writerActive    atomic.Int64
	readerMaxActive atomic.Int64
	writerMaxActive atomic.Int64
	writtenRecords  atomic.Int64
}

func (r *lifecycleRecorder) observeMax(max *atomic.Int64, current int64) {
	for {
		old := max.Load()
		if current <= old {
			return
		}
		if max.CompareAndSwap(old, current) {
			return
		}
	}
}

// lifecyclePolicy drives the scripted mock behavior. failFirstFor maps a task
// id to the number of initial writer attempts that fail before succeeding.
type lifecyclePolicy struct {
	recordCount   int
	failFirstFor  func(taskID int64) int32
	supportFail   bool
	hold          time.Duration
	blockOnCancel bool
	maxRetry      int32
	intervalMS    int64
	workerNumber  int64
}

func (p lifecyclePolicy) failFirst(taskID int64) int32 {
	if p.failFirstFor != nil {
		return p.failFirstFor(taskID)
	}
	return 0
}

// lifecycleWorld shares recorders between the reader and writer task instances
// of the same task id.
type lifecycleWorld struct {
	policy lifecyclePolicy

	mu   sync.Mutex
	recs map[int64]*lifecycleRecorder
}

func newLifecycleWorld(policy lifecyclePolicy) *lifecycleWorld {
	return &lifecycleWorld{policy: policy, recs: make(map[int64]*lifecycleRecorder)}
}

func (w *lifecycleWorld) recorder(taskID int64) *lifecycleRecorder {
	w.mu.Lock()
	defer w.mu.Unlock()
	r, ok := w.recs[taskID]
	if !ok {
		r = &lifecycleRecorder{}
		w.recs[taskID] = r
	}
	return r
}

func (w *lifecycleWorld) recorderFor(t *testing.T, taskID int64) *lifecycleRecorder {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	r, ok := w.recs[taskID]
	if !ok {
		t.Fatalf("recorder for task %d was never created", taskID)
	}
	return r
}

// lifecyclePlugin supplies no-op Init/Destroy so the mock tasks satisfy the
// full plugin.Task interface.
type lifecyclePlugin struct{}

func (l *lifecyclePlugin) Init(ctx context.Context) error    { return nil }
func (l *lifecyclePlugin) Destroy(ctx context.Context) error { return nil }

// lifecycleScriptReader emits a fixed number of records and a terminate
// signal on every attempt, tracking overlap of reader chains across retries.
// In block mode it stays alive until its context is canceled.
type lifecycleScriptReader struct {
	*plugin.BaseTask
	*lifecyclePlugin
	world *lifecycleWorld
}

func newLifecycleScriptReader(world *lifecycleWorld) *lifecycleScriptReader {
	return &lifecycleScriptReader{
		BaseTask:        plugin.NewBaseTask(),
		lifecyclePlugin: &lifecyclePlugin{},
		world:           world,
	}
}

func (r *lifecycleScriptReader) StartRead(ctx context.Context, sender plugin.RecordSender) error {
	rec := r.world.recorder(r.TaskID())
	rec.readerAttempts.Add(1)
	active := rec.readerActive.Add(1)
	rec.observeMax(&rec.readerMaxActive, active)
	defer rec.readerActive.Add(-1)

	policy := r.world.policy
	if policy.blockOnCancel {
		// Simulate a long-running read chain that only stops on cancellation.
		<-ctx.Done()
		return ctx.Err()
	}

	if policy.hold > 0 {
		select {
		case <-time.After(policy.hold):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	for i := 0; i < policy.recordCount; i++ {
		if err := sender.SendWriter(element.NewDefaultRecord()); err != nil {
			return err
		}
	}
	return sender.Terminate()
}

// lifecycleScriptWriter fails the first failFirst(taskID) attempts (without
// consuming records) and afterwards drains the receiver exactly like a real
// batch writer, counting every record it successfully writes.
type lifecycleScriptWriter struct {
	*writer.BaseTask
	*lifecyclePlugin
	world *lifecycleWorld
}

func newLifecycleScriptWriter(world *lifecycleWorld) *lifecycleScriptWriter {
	return &lifecycleScriptWriter{
		BaseTask:        writer.NewBaseTask(),
		lifecyclePlugin: &lifecyclePlugin{},
		world:           world,
	}
}

func (w *lifecycleScriptWriter) SupportFailOver() bool {
	return w.world.policy.supportFail
}

func (w *lifecycleScriptWriter) StartWrite(ctx context.Context, receiver plugin.RecordReceiver) error {
	rec := w.world.recorder(w.TaskID())
	attempt := rec.writerAttempts.Add(1)
	active := rec.writerActive.Add(1)
	rec.observeMax(&rec.writerMaxActive, active)
	defer rec.writerActive.Add(-1)

	policy := w.world.policy
	if policy.blockOnCancel {
		// Simulate a long-running write chain that only stops on cancellation.
		<-ctx.Done()
		return ctx.Err()
	}

	// Configured batch-write failures: the chain fails before draining.
	if attempt <= int64(policy.failFirst(w.TaskID())) {
		return errLifecycleWriteFailed
	}

	if policy.hold > 0 {
		select {
		case <-time.After(policy.hold):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// Successful attempt: consume the whole stream up to the terminate record.
	var written int64
	for {
		record, err := receiver.GetFromReader()
		if err != nil {
			switch {
			case errors.Is(err, exchange.ErrTerminate):
				rec.writtenRecords.Add(written)
				return nil
			case errors.Is(err, exchange.ErrEmpty):
				// The transport was closed or the attempt context canceled.
				return nil
			default:
				return err
			}
		}
		if record != nil {
			written++
		}
	}
}

// lifecycleReaderPlugin / lifecycleWriterPlugin are the spi.Reader / spi.Writer
// factories registered with the global loader. Task() returns a fresh task
// instance per taskExecer, matching production wiring.
type lifecycleReaderPlugin struct {
	world *lifecycleWorld
}

func (p *lifecycleReaderPlugin) Job() reader.Job {
	return &lifecycleJob{BaseJob: plugin.NewBaseJob(), lifecyclePlugin: &lifecyclePlugin{}}
}

func (p *lifecycleReaderPlugin) Task() reader.Task {
	return newLifecycleScriptReader(p.world)
}

type lifecycleWriterPlugin struct {
	world *lifecycleWorld
}

func (p *lifecycleWriterPlugin) Job() writer.Job {
	return &lifecycleJob{BaseJob: plugin.NewBaseJob(), lifecyclePlugin: &lifecyclePlugin{}}
}

func (p *lifecycleWriterPlugin) Task() writer.Task {
	return newLifecycleScriptWriter(p.world)
}

// lifecycleJob is the minimal job plugin used by the loader validation.
type lifecycleJob struct {
	*plugin.BaseJob
	*lifecyclePlugin
}

func (j *lifecycleJob) Split(ctx context.Context, number int) ([]*config.JSON, error) {
	return nil, nil
}

func registerLifecyclePlugins(t *testing.T, world *lifecycleWorld) {
	t.Helper()
	resetLoader()
	loader.RegisterReader(lifecycleReaderName, &lifecycleReaderPlugin{world: world})
	loader.RegisterWriter(lifecycleWriterName, &lifecycleWriterPlugin{world: world})
	t.Cleanup(resetLoader)
}

// lifecycleContainerConfig builds a task-group JSON config with tasks taskId
// 0..taskCount-1 all using the lifecycle mock plugins and the given retry
// policy.
func lifecycleContainerConfig(t *testing.T, jobID, groupID int64, taskCount int, policy lifecyclePolicy) *config.JSON {
	t.Helper()
	workers := policy.workerNumber
	if workers <= 0 {
		workers = 4
	}
	conf := testJSONFromString(fmt.Sprintf(`{
		"core": {
			"container": {
				"job": {"id": %d, "reportInterval": 1},
				"taskGroup": {
					"id": %d,
					"reportInterval": 1,
					"maxWorkerNumber": %d
				},
				"task": {
					"failover": {
						"maxRetryTimes": %d,
						"retryIntervalInMsec": %d
					}
				}
			}
		}
	}`, jobID, groupID, workers, policy.maxRetry, policy.intervalMS))

	for i := 0; i < taskCount; i++ {
		conf.SetRawString(coreconst.DataxJobContent+fmt.Sprintf(".%d", i), fmt.Sprintf(`{
			"taskId": %d,
			"reader": {"name": "%s", "parameter": {}},
			"writer": {"name": "%s", "parameter": {}}
		}`, i, lifecycleReaderName, lifecycleWriterName))
	}
	return conf
}

// lifecycleTaskConfig builds a single-task config for direct taskExecer tests.
func lifecycleTaskConfig(t *testing.T, taskID int64) *config.JSON {
	t.Helper()
	return testJSONFromString(fmt.Sprintf(`{
		"taskId": %d,
		"reader": {"name": "%s", "parameter": {}},
		"writer": {"name": "%s", "parameter": {}}
	}`, taskID, lifecycleReaderName, lifecycleWriterName))
}

func waitUntilLifecycle(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, message)
}

func waitDoLifecycle(t *testing.T, done <-chan error, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		t.Fatalf("Container.Do() did not return within %v", timeout)
		return nil
	}
}

func assertNoActiveChains(t *testing.T, rec *lifecycleRecorder) {
	t.Helper()
	if got := rec.readerActive.Load(); got != 0 {
		t.Errorf("reader chain still active: %d", got)
	}
	if got := rec.writerActive.Load(); got != 0 {
		t.Errorf("writer chain still active: %d", got)
	}
}

// TestRetryLifecycle_RetrySuccess verifies that a task whose first write
// attempt fails is retried exactly once and then succeeds, with the records
// written exactly once (no duplicate read/write chain or double counting).
func TestRetryLifecycle_RetrySuccess(t *testing.T) {
	world := newLifecycleWorld(lifecyclePolicy{
		recordCount:  7,
		failFirstFor: func(int64) int32 { return 1 },
		supportFail:  true,
		maxRetry:     2,
		intervalMS:   5,
		workerNumber: 4,
	})
	registerLifecyclePlugins(t, world)

	c, err := NewContainer(context.Background(), lifecycleContainerConfig(t, 1, 1, 1, world.policy))
	if err != nil {
		t.Fatalf("NewContainer() error: %v", err)
	}
	if err := c.Do(); err != nil {
		t.Fatalf("Do() error = %v, want nil (retry should succeed)", err)
	}

	rec := world.recorderFor(t, 0)
	if got := rec.writerAttempts.Load(); got != 2 {
		t.Errorf("writer attempts = %d, want 2 (initial + 1 retry)", got)
	}
	if got := rec.readerAttempts.Load(); got != 2 {
		t.Errorf("reader attempts = %d, want 2", got)
	}
	if got := rec.writtenRecords.Load(); got != 7 {
		t.Errorf("records written = %d, want 7 exactly once (duplicate chains would write 14)", got)
	}
	if got := rec.readerMaxActive.Load(); got != 1 {
		t.Errorf("reader max concurrent chains = %d, want 1", got)
	}
	if got := rec.writerMaxActive.Load(); got != 1 {
		t.Errorf("writer max concurrent chains = %d, want 1", got)
	}
	assertNoActiveChains(t, rec)
}

// TestRetryLifecycle_RetryExhausted verifies that a persistently failing,
// failover-capable writer converges to a readable job error after the retry
// budget is used up, and that a writer without SupportFailOver fails on the
// first attempt without any retry.
func TestRetryLifecycle_RetryExhausted(t *testing.T) {
	t.Run("retry budget exhausted", func(t *testing.T) {
		world := newLifecycleWorld(lifecyclePolicy{
			recordCount:  3,
			failFirstFor: func(int64) int32 { return 100 },
			supportFail:  true,
			maxRetry:     2,
			intervalMS:   5,
			workerNumber: 2,
		})
		registerLifecyclePlugins(t, world)

		c, err := NewContainer(context.Background(), lifecycleContainerConfig(t, 2, 2, 1, world.policy))
		if err != nil {
			t.Fatalf("NewContainer() error: %v", err)
		}
		err = c.Do()
		if err == nil {
			t.Fatal("Do() error = nil, want non-nil after retries exhausted")
		}
		if !strings.Contains(err.Error(), errLifecycleWriteFailed.Error()) {
			t.Fatalf("Do() error = %q, want readable error containing %q", err.Error(), errLifecycleWriteFailed.Error())
		}

		rec := world.recorderFor(t, 0)
		if got := rec.writerAttempts.Load(); got != 3 {
			t.Errorf("writer attempts = %d, want 3 (1 initial + 2 retries)", got)
		}
		if got := rec.readerAttempts.Load(); got != 3 {
			t.Errorf("reader attempts = %d, want 3", got)
		}
		if got := rec.writtenRecords.Load(); got != 0 {
			t.Errorf("records written = %d, want 0 (all attempts failed)", got)
		}
		assertNoActiveChains(t, rec)
	})

	t.Run("writer does not support failover", func(t *testing.T) {
		world := newLifecycleWorld(lifecyclePolicy{
			recordCount:  3,
			failFirstFor: func(int64) int32 { return 100 },
			supportFail:  false,
			maxRetry:     5, // large budget must be ignored
			intervalMS:   5,
			workerNumber: 2,
		})
		registerLifecyclePlugins(t, world)

		c, err := NewContainer(context.Background(), lifecycleContainerConfig(t, 3, 3, 1, world.policy))
		if err != nil {
			t.Fatalf("NewContainer() error: %v", err)
		}
		err = c.Do()
		if err == nil {
			t.Fatal("Do() error = nil, want non-nil when writer does not support failover")
		}
		if !strings.Contains(err.Error(), errLifecycleWriteFailed.Error()) {
			t.Fatalf("Do() error = %q, want readable error containing %q", err.Error(), errLifecycleWriteFailed.Error())
		}

		rec := world.recorderFor(t, 0)
		if got := rec.writerAttempts.Load(); got != 1 {
			t.Errorf("writer attempts = %d, want 1 (no retry for unsupported writer)", got)
		}
		if got := rec.readerAttempts.Load(); got != 1 {
			t.Errorf("reader attempts = %d, want 1", got)
		}
		assertNoActiveChains(t, rec)
	})
}

// TestRetryLifecycle_CancelDuringRetryWait verifies that canceling the job
// while the task is waiting between attempts prevents the next attempt from
// being started, returns the cancellation promptly and leaves no chain alive.
func TestRetryLifecycle_CancelDuringRetryWait(t *testing.T) {
	world := newLifecycleWorld(lifecyclePolicy{
		recordCount:  2,
		failFirstFor: func(int64) int32 { return 100 },
		supportFail:  true,
		maxRetry:     10,
		intervalMS:   5000, // long wait so an uncanceled loop would outlive the test
	})
	registerLifecyclePlugins(t, world)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	te, err := newTaskExecer(ctx, lifecycleTaskConfig(t, 7), 7, 7, 0)
	if err != nil {
		t.Fatalf("newTaskExecer() error: %v", err)
	}
	te.setRetryPolicy(world.policy.maxRetry, time.Duration(world.policy.intervalMS)*time.Millisecond)

	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- te.Do() }()

	rec := world.recorder(7)
	// Wait until the first attempt has fully finished (counter incremented and
	// the chain gauge back to zero), i.e. the executor is entering the wait.
	waitUntilLifecycle(t, 2*time.Second, func() bool {
		return rec.writerAttempts.Load() == 1 && rec.writerActive.Load() == 0 && rec.readerActive.Load() == 0
	}, "first attempt to finish")

	cancel()
	err = waitDoLifecycle(t, done, 3*time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Do() error = %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Do() took %v after cancel; retry wait was not interrupted (5s interval)", elapsed)
	}
	if got := rec.writerAttempts.Load(); got != 1 {
		t.Errorf("writer attempts = %d, want 1 (task must not be re-pulled after cancel)", got)
	}
	if got := rec.readerAttempts.Load(); got != 1 {
		t.Errorf("reader attempts = %d, want 1", got)
	}
	assertNoActiveChains(t, rec)
}

// TestRetryLifecycle_ContainerCancelWhileChainsRunning verifies the external
// cancel ending of a whole task group: in-flight read/write chains are stopped
// and joined before Do returns, and no retry is started.
func TestRetryLifecycle_ContainerCancelWhileChainsRunning(t *testing.T) {
	world := newLifecycleWorld(lifecyclePolicy{
		blockOnCancel: true,
		supportFail:   true,
		maxRetry:      10,
		intervalMS:    5000,
		workerNumber:  2,
	})
	registerLifecyclePlugins(t, world)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := NewContainer(ctx, lifecycleContainerConfig(t, 4, 4, 1, world.policy))
	if err != nil {
		t.Fatalf("NewContainer() error: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- c.Do() }()

	rec := world.recorder(0)
	waitUntilLifecycle(t, 2*time.Second, func() bool {
		return rec.readerActive.Load() == 1 && rec.writerActive.Load() == 1
	}, "both chains to start blocking")

	cancel()
	err = waitDoLifecycle(t, done, 5*time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Do() error = %v, want context.Canceled", err)
	}
	// The drain barrier: by the time Do returned every chain goroutine has
	// exited (the mocks decrement their active gauge on return).
	assertNoActiveChains(t, rec)
	if got := rec.readerAttempts.Load(); got != 1 || rec.writerAttempts.Load() != 1 {
		t.Errorf("attempts reader=%d writer=%d, want 1/1 after cancel",
			rec.readerAttempts.Load(), rec.writerAttempts.Load())
	}
}

// TestRetryLifecycle_ConcurrentRetries runs many tasks through the same
// scheduler/manager concurrently with staggered retry counts. Every task must
// converge to success with exactly-once record accounting and never have two
// overlapping chains of its own. Designed to be run under -race as well.
func TestRetryLifecycle_ConcurrentRetries(t *testing.T) {
	const taskCount = 24
	const recordCount = 4

	world := newLifecycleWorld(lifecyclePolicy{
		recordCount: recordCount,
		failFirstFor: func(taskID int64) int32 {
			// task 0 succeeds immediately; tasks 1..23 need 1 or 2 retries.
			return int32(taskID % 3)
		},
		supportFail:  true,
		hold:         time.Millisecond,
		maxRetry:     2,
		intervalMS:   2,
		workerNumber: 8,
	})
	registerLifecyclePlugins(t, world)

	c, err := NewContainer(context.Background(),
		lifecycleContainerConfig(t, 5, 5, taskCount, world.policy))
	if err != nil {
		t.Fatalf("NewContainer() error: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- c.Do() }()
	if err := waitDoLifecycle(t, done, 30*time.Second); err != nil {
		t.Fatalf("Concurrent retry job failed: %v", err)
	}

	for id := int64(0); id < taskCount; id++ {
		rec := world.recorderFor(t, id)
		failures := world.policy.failFirst(id)
		wantAttempts := int64(1 + failures) // first attempt + `failures` retries
		if got := rec.writerAttempts.Load(); got != wantAttempts {
			t.Errorf("task %d writer attempts = %d, want %d", id, got, wantAttempts)
		}
		if got := rec.readerAttempts.Load(); got != wantAttempts {
			t.Errorf("task %d reader attempts = %d, want %d", id, got, wantAttempts)
		}
		if got := rec.writtenRecords.Load(); got != int64(recordCount) {
			t.Errorf("task %d records written = %d, want %d (exactly once)", id, got, recordCount)
		}
		if got := rec.readerMaxActive.Load(); got > 1 {
			t.Errorf("task %d reader max concurrent chains = %d, want <= 1", id, got)
		}
		if got := rec.writerMaxActive.Load(); got > 1 {
			t.Errorf("task %d writer max concurrent chains = %d, want <= 1", id, got)
		}
		assertNoActiveChains(t, rec)
	}
}
