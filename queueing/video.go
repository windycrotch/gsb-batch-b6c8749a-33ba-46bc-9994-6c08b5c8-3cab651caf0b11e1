package queueing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/hibiken/asynq"

	"video-streaming-server/config"
)

const (
	TypeProcessVideo = "video:process:v1"

	// ProcessVideoQueue is the Asynq queue the worker consumes. It must match
	// the queue name configured in cmd/worker.
	ProcessVideoQueue = "default"

	// ProcessVideoTaskIDPrefix is prepended to a video ID to build a
	// deterministic task ID. A deterministic ID lets every enqueue path
	// (upload confirmation, client retry, background reconciliation) converge
	// on a single task per video. Asynq rejects a second enqueue with the same
	// ID while the first task is still pending, active, scheduled or retrying.
	ProcessVideoTaskIDPrefix = "video-process-"
)

type ProcessVideoPayload struct {
	VideoID string `json:"video_id"`
}

func NewProcessVideoTask(videoID string) (*asynq.Task, error) {
	payload, err := json.Marshal(ProcessVideoPayload{VideoID: videoID})
	if err != nil {
		return nil, err
	}
	return asynq.NewTask(TypeProcessVideo, payload), nil
}

// ProcessVideoTaskID returns the deterministic Asynq task ID for a video.
func ProcessVideoTaskID(videoID string) string {
	return ProcessVideoTaskIDPrefix + videoID
}

// ProcessVideoTaskOptions builds the enqueue options shared by every path
// that submits a processing task. The task ID is deterministic so duplicate
// submissions are rejected by Asynq instead of producing competing tasks.
// The unique TTL is intentionally not used: a uniqueness lock that is held
// outside the task lifecycle delays recovery of a video whose task died.
func ProcessVideoTaskOptions(videoID string, maxRetries int, timeout, retention time.Duration) []asynq.Option {
	return []asynq.Option{
		asynq.TaskID(ProcessVideoTaskID(videoID)),
		asynq.MaxRetry(maxRetries),
		asynq.Timeout(timeout),
		asynq.Retention(retention),
	}
}

// SubmitProcessVideo enqueues the processing task for a video, converging on a
// single live task per video. It reports whether a task was newly created;
// created is false when a live task already covered the video.
//
// A stale task left behind in the archived or completed state (for example a
// task whose worker was killed by a timeout before the video reached a terminal
// status) is deleted and replaced so the video can be scheduled again. Before
// deleting that stale task, stillEligible is consulted; if it reports the video
// is no longer eligible, nothing is enqueued. Any other queue error is returned
// to the caller, which must surface it so the caller can retry instead of
// silently reporting success.
func SubmitProcessVideo(ctx context.Context, client *asynq.Client, inspector *asynq.Inspector, videoID string, stillEligible func() (bool, error)) (created bool, err error) {
	options := ProcessVideoTaskOptions(
		videoID,
		config.AppConfig.VideoTaskMaxRetries,
		config.AppConfig.VideoTaskTimeout,
		config.AppConfig.VideoTaskRetention,
	)
	enqueue := func() error {
		task, err := NewProcessVideoTask(videoID)
		if err != nil {
			return err
		}
		_, err = client.EnqueueContext(ctx, task, options...)
		return err
	}
	isConflict := func(err error) bool {
		return errors.Is(err, asynq.ErrTaskIDConflict) || errors.Is(err, asynq.ErrDuplicateTask)
	}

	err = enqueue()
	if err == nil {
		return true, nil
	}
	if !isConflict(err) {
		return false, err
	}

	// The task ID already exists. Decide whether a live task is already taking
	// care of the video or whether the leftover is stale and must be replaced.
	info, infoErr := inspector.GetTaskInfo(ProcessVideoQueue, ProcessVideoTaskID(videoID))
	switch {
	case infoErr == nil && isLiveTaskState(info.State):
		return false, nil
	case infoErr == nil:
		// Archived or completed: the task will never run again.
		eligible, eligibleErr := stillEligible()
		if eligibleErr != nil {
			return false, eligibleErr
		}
		if !eligible {
			return false, nil
		}
		if deleteErr := inspector.DeleteTask(ProcessVideoQueue, ProcessVideoTaskID(videoID)); deleteErr != nil && !errors.Is(deleteErr, asynq.ErrTaskNotFound) {
			return false, fmt.Errorf("delete stale processing task for video %s: %w", videoID, deleteErr)
		}
	case errors.Is(infoErr, asynq.ErrTaskNotFound):
		// The task disappeared between the failed enqueue and this lookup.
	default:
		return false, fmt.Errorf("inspect processing task for video %s: %w", videoID, infoErr)
	}

	if retryErr := enqueue(); retryErr != nil {
		// A concurrent enqueue may have won the race after we removed the
		// stale task; that still leaves exactly one live task for the video.
		if isConflict(retryErr) {
			return false, nil
		}
		return false, retryErr
	}
	return true, nil
}

func isLiveTaskState(state asynq.TaskState) bool {
	switch state {
	case asynq.TaskStatePending, asynq.TaskStateActive, asynq.TaskStateScheduled, asynq.TaskStateRetry, asynq.TaskStateAggregating:
		return true
	default:
		return false
	}
}
