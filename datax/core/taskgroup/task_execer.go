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
	"fmt"
	"sync"
	goatomic "sync/atomic"
	"time"

	"github.com/Breeze0806/go-etl/config"
	coreconst "github.com/Breeze0806/go-etl/datax/common/config/core"
	"github.com/Breeze0806/go-etl/datax/common/plugin/loader"
	"github.com/Breeze0806/go-etl/datax/common/spi/reader"
	"github.com/Breeze0806/go-etl/datax/common/spi/writer"
	"github.com/Breeze0806/go-etl/datax/core/taskgroup/runner"
	"github.com/Breeze0806/go-etl/datax/core/transport/channel"
	"github.com/Breeze0806/go-etl/datax/core/transport/exchange"
	"github.com/pingcap/errors"
	"go.uber.org/atomic"
)

// chainOutcome is the terminal result of one read or write chain goroutine.
type chainOutcome struct {
	role string
	err  error
}

// attemptExecution tracks the resources and lifetime of a single attempt
// (one read/write chain). The done channel is closed only after both chain
// goroutines have exited and the transport has been released.
type attemptExecution struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type taskExecer struct {
	Err error

	taskConf      *config.JSON // Task JSON Configuration - Configuration for a task in JSON format
	taskID        int64        // Task ID - Unique identifier for the task
	ctx           context.Context
	key           string
	readerTask    reader.Task   // Reader plugin task reused across attempts
	writerTask    writer.Task   // Writer plugin task reused across attempts
	retryMaxCount int32         // Maximum number of additional attempts after the first one
	retryInterval time.Duration // Waiting time between attempts

	// attemptCount is the number of attempts that have been started.
	attemptCount *atomic.Int32
	// running guards against concurrent Do calls on the same executor.
	running goatomic.Int32

	// channel is the transport of the latest attempt (used by Stats).
	channelMu sync.RWMutex
	channel   *channel.Channel

	// current tracks the active attempt so Shutdown can cancel and join it.
	currentMu sync.Mutex
	current   *attemptExecution
}

// newTaskExecer - Creates a new task executor based on the context (ctx), task configuration (taskConf), prefix key (prefixKey),
// and attempt count (attemptCount). It will report an error if the task ID does not exist, or if the configured writer or reader does not exist.

func newTaskExecer(ctx context.Context, taskConf *config.JSON,
	jobID, taskGroupID int64, attemptCount int) (t *taskExecer, err error) {
	t = &taskExecer{
		taskConf:     taskConf,
		ctx:          ctx,
		attemptCount: atomic.NewInt32(int32(attemptCount)),
		channel:      channel.NewChannel(ctx, taskConf),
	}

	t.taskID, err = taskConf.GetInt64(coreconst.TaskID)
	if err != nil {
		return nil, err
	}
	t.key = fmt.Sprintf("%v-%v-%v", jobID, taskGroupID, t.taskID)
	readName, writeName := "", ""
	readName, err = taskConf.GetString(coreconst.JobReaderName)
	if err != nil {
		return nil, err
	}

	writeName, err = taskConf.GetString(coreconst.JobWriterName)
	if err != nil {
		return nil, err
	}

	var readConf, writeConf *config.JSON
	readConf, err = taskConf.GetConfig(coreconst.JobReaderParameter)
	if err != nil {
		return nil, err
	}

	writeConf, err = taskConf.GetConfig(coreconst.JobWriterParameter)
	if err != nil {
		return nil, err
	}

	readTask, ok := loader.LoadReaderTask(readName)
	if !ok {
		return nil, errors.Errorf("reader task name (%v) does not exist", readName)
	}
	readTask.SetJobID(jobID)
	readTask.SetTaskGroupID(taskGroupID)
	readTask.SetTaskID(t.taskID)
	readTask.SetPluginJobConf(readConf)
	readTask.SetPeerPluginName(writeName)
	readTask.SetPeerPluginJobConf(writeConf)
	t.readerTask = readTask

	writeTask, ok := loader.LoadWriterTask(writeName)
	if !ok {
		return nil, errors.Errorf("writer task name (%v) does not exist", writeName)
	}
	writeTask.SetJobID(jobID)
	writeTask.SetTaskGroupID(taskGroupID)
	writeTask.SetTaskID(t.taskID)
	writeTask.SetPluginJobConf(writeConf)
	writeTask.SetPeerPluginName(readName)
	writeTask.SetPeerPluginJobConf(readConf)
	t.writerTask = writeTask

	return
}

// setRetryPolicy configures the failover retry policy used by Do.
// maxCount is the number of retries allowed after the first attempt and
// interval is the waiting time between two attempts.
func (t *taskExecer) setRetryPolicy(maxCount int32, interval time.Duration) {
	t.retryMaxCount = maxCount
	t.retryInterval = interval
}

// AttemptCount - Number of attempts started for this task
func (t *taskExecer) AttemptCount() int32 {
	return t.attemptCount.Load()
}

// Do - Executes the task on the main state axis
// "failed -> retried -> succeeded or abandoned". The retry loop is serialized:
// every attempt runs a fresh read/write chain over a fresh channel, and a new
// attempt starts only after the previous chain goroutines have exited and the
// previous channel has been released. Therefore the same task has at most one
// live read/write chain at any moment.
func (t *taskExecer) Do() (err error) {
	if !t.running.CompareAndSwap(0, 1) {
		return errors.Errorf("taskExecer %v is already running", t.key)
	}
	defer t.running.Store(0)

	log.Debugf("taskExecer %v start to do", t.key)

	for attempt := int32(1); ; attempt++ {
		// A canceled job must never start another attempt.
		if ctxErr := t.ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		t.attemptCount.Store(attempt)

		attemptErr := t.runAttempt()

		// External cancellation is the highest-priority terminal signal: once
		// the context is canceled the task converges to the cancellation error
		// (the attempt's chains have already been joined inside runAttempt),
		// regardless of whether the just-finished attempt failed.
		if ctxErr := t.ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		// The chain completed successfully.
		if attemptErr == nil {
			log.Debugf("taskExecer %v do end successfully after %v attempt(s)", t.key, attempt)
			return nil
		}

		// A writer that does not support failover cannot be retried: the task
		// must converge to the failure instead of being silently retried.
		if !t.WriterSuportFailOverport() {
			log.Debugf("taskExecer %v writer does not support failover, give up: %v", t.key, attemptErr)
			return attemptErr
		}

		// retryMaxCount counts the additional attempts after the first one.
		if attempt-1 >= t.retryMaxCount {
			log.Debugf("taskExecer %v retry count exhausted (%v retries), give up: %v",
				t.key, t.retryMaxCount, attemptErr)
			return attemptErr
		}

		log.Debugf("taskExecer %v attempt %v failed, waiting %v before retry: %v",
			t.key, attempt, t.retryInterval, attemptErr)
		if !t.waitRetryInterval() {
			log.Debugf("taskExecer %v retry wait interrupted by context cancellation", t.key)
			return t.ctx.Err()
		}
	}
}

// waitRetryInterval waits for the configured retry interval. It returns false
// when the job context is canceled while waiting, in which case the caller
// must not start another attempt.
func (t *taskExecer) waitRetryInterval() bool {
	if t.retryInterval <= 0 {
		return true
	}
	timer := time.NewTimer(t.retryInterval)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-t.ctx.Done():
		return false
	}
}

// runAttempt starts one read/write chain and blocks until both chain
// goroutines have exited. A fresh channel and exchanger are created for each
// attempt so records residual in a failed channel can never be consumed by a
// later retry or counted as successful writes.
func (t *taskExecer) runAttempt() (err error) {
	attemptCtx, cancel := context.WithCancel(t.ctx)
	defer cancel()

	ch := channel.NewChannel(attemptCtx, t.taskConf)
	exch := exchange.NewRecordExchangerWithoutTransformer(ch)
	readerRunner := runner.NewReader(t.readerTask, exch, t.key)
	writerRunner := runner.NewWriter(t.writerTask, exch, t.key)

	exec := &attemptExecution{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	t.setCurrent(exec)
	defer t.clearCurrent(exec)
	t.setChannel(ch)

	var chainWg sync.WaitGroup
	chainWg.Add(2)
	outcomes := make(chan chainOutcome, 2)

	// Writer chain: Init -> Prepare -> StartWrite -> Post -> Destroy.
	go func() {
		defer chainWg.Done()
		if runErr := writerRunner.Run(attemptCtx); runErr != nil {
			log.Errorf("writer task(%v) fail, err: %v", t.Key(), runErr)
			outcomes <- chainOutcome{role: "writer", err: runErr}
			return
		}
		outcomes <- chainOutcome{role: "writer"}
	}()

	// Reader chain: Init -> Prepare -> StartRead -> Post -> Destroy.
	go func() {
		defer chainWg.Done()
		if runErr := readerRunner.Run(attemptCtx); runErr != nil {
			log.Errorf("reader task(%v) fail, err: %v", t.Key(), runErr)
			outcomes <- chainOutcome{role: "reader", err: runErr}
			return
		}
		outcomes <- chainOutcome{role: "reader"}
	}()

	// Wait for the first chain to terminate.
	first := <-outcomes
	if first.err != nil {
		// Cancel the attempt so the peer chain and any channel-blocked I/O
		// (the record channel is bound to attemptCtx) are released promptly.
		cancel()
	}
	// Wait for the second chain to terminate as well.
	second := <-outcomes
	// The critical drain barrier: Do must not proceed to the next attempt or
	// return until every started read/write goroutine has exited.
	chainWg.Wait()

	// Release the chain components and the transport after all goroutines
	// are gone. Residual records in ch are discarded and never reported as
	// written.
	_ = readerRunner.Shutdown()
	_ = writerRunner.Shutdown()
	_ = exch.Shutdown()
	ch.Close()
	close(exec.done)

	if first.err != nil {
		return first.err
	}
	if second.err != nil {
		return second.err
	}
	return nil
}

// Shutdown cancels the active attempt and waits until all of its read/write
// goroutines have exited and the channel has been released. It is safe to
// call concurrently and when no attempt is running.
func (t *taskExecer) Shutdown() {
	t.currentMu.Lock()
	exec := t.current
	t.currentMu.Unlock()
	if exec == nil {
		return
	}
	exec.cancel()
	<-exec.done
}

func (t *taskExecer) setCurrent(exec *attemptExecution) {
	t.currentMu.Lock()
	t.current = exec
	t.currentMu.Unlock()
}

func (t *taskExecer) clearCurrent(exec *attemptExecution) {
	t.currentMu.Lock()
	if t.current == exec {
		t.current = nil
	}
	t.currentMu.Unlock()
}

func (t *taskExecer) setChannel(ch *channel.Channel) {
	t.channelMu.Lock()
	t.channel = ch
	t.channelMu.Unlock()
}

func (t *taskExecer) getChannel() *channel.Channel {
	t.channelMu.RLock()
	defer t.channelMu.RUnlock()
	return t.channel
}

// Key - A keyword or identifier used in the context of the task
func (t *taskExecer) Key() string {
	return t.key
}

// WriterSupportsFailover - Indicates whether the writer supports failover or error retry mechanisms
func (t *taskExecer) WriterSuportFailOverport() bool {
	if t.writerTask == nil {
		return false
	}
	return t.writerTask.SupportFailOver()
}

// Stats - Information or metrics related to the task's execution
type Stats struct {
	TaskID  int64             `json:"taskID"`
	Channel channel.StatsJSON `json:"channel"`
}

// Get Stats - Retrieves the statistical information related to the task's execution
func (t *taskExecer) Stats() Stats {
	return Stats{
		TaskID:  t.taskID,
		Channel: t.getChannel().StatsJSON(),
	}
}
