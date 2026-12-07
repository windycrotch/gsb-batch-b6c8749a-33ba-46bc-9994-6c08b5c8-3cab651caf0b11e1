package queueing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/hibiken/asynq"

	"video-streaming-server/types"
)

// EnqueueWitnessTTL is how long a recorded enqueue marker is trusted. After
// this window the reconciler re-verifies the task in the queue, so a video
// whose worker died (or was killed by a timeout) is recovered even if its task
// was archived.
const EnqueueWitnessTTL = 5 * time.Minute

// EnqueueResult describes what EnsureEnqueued did.
type EnqueueResult int

const (
	// EnqueueSkipped means the video was not eligible: it is gone, deleted, or
	// no longer pending.
	EnqueueSkipped EnqueueResult = iota
	// EnqueueAlreadyQueued means a live task already covers the video.
	EnqueueAlreadyQueued
	// EnqueueSubmitted means this call confirmed a live task in the queue.
	EnqueueSubmitted
)

// Dispatcher is the single place that moves a video from "uploaded" to
// "queued for processing". It writes an enqueue marker back to PostgreSQL so
// the queue handoff is observable and recoverable: a video row that is still
// pending without an enqueue marker can always be submitted again.
type Dispatcher struct {
	DB        *sql.DB
	Client    *asynq.Client
	Inspector *asynq.Inspector
}

// EnsureEnqueued makes sure a video that finished uploading is present in the
// processing queue. It is safe to call concurrently and repeatedly:
//
//   - the deterministic Asynq task ID makes a duplicate submission a no-op;
//   - a stale archived/completed task is replaced so a timed-out or
//     worker-restart-lost task does not strand the video;
//   - a video that already reached a terminal status is never re-queued.
//
// It only returns an error when the queue genuinely could not be reached, so
// callers must surface that error instead of reporting success.
func (d *Dispatcher) EnsureEnqueued(ctx context.Context, videoID string) (EnqueueResult, error) {
	var status types.VideoStatus
	var deleteFlag int
	err := d.DB.QueryRowContext(ctx, `SELECT status,delete_flag FROM videos WHERE video_id=$1`, videoID).Scan(&status, &deleteFlag)
	if errors.Is(err, sql.ErrNoRows) {
		return EnqueueSkipped, nil
	}
	if err != nil {
		return EnqueueSkipped, fmt.Errorf("read video %s before enqueue: %w", videoID, err)
	}
	if deleteFlag != 0 || !status.ProcessingPending() {
		return EnqueueSkipped, nil
	}
	created, err := d.submit(ctx, videoID)
	if err != nil {
		return EnqueueSkipped, err
	}
	if !created {
		return EnqueueAlreadyQueued, nil
	}
	return EnqueueSubmitted, nil
}

// ReconcilePending recovers videos that are still pending but not being worked
// on. Rows that never recorded a successful enqueue are submitted. Rows whose
// enqueue marker is older than EnqueueWitnessTTL are re-verified against the
// queue: a live task refreshes the marker, and a task that was archived by a
// timeout or lost worker is replaced.
func (d *Dispatcher) ReconcilePending(ctx context.Context) error {
	rows, err := d.DB.QueryContext(ctx, `
		SELECT video_id
		FROM videos
		WHERE delete_flag = 0
		  AND status = $1
		  AND (processing_enqueued_at IS NULL
		       OR processing_enqueued_at < NOW() - make_interval(secs => $2))
		ORDER BY upload_end_time NULLS FIRST, video_id
		LIMIT 100`, types.UploadedOnServer, int(EnqueueWitnessTTL.Seconds()))
	if err != nil {
		return fmt.Errorf("find videos needing processing recovery: %w", err)
	}
	var videoIDs []string
	for rows.Next() {
		var videoID string
		if err := rows.Scan(&videoID); err != nil {
			_ = rows.Close()
			return fmt.Errorf("read video needing processing recovery: %w", err)
		}
		videoIDs = append(videoIDs, videoID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate videos needing processing recovery: %w", err)
	}
	_ = rows.Close()

	for _, videoID := range videoIDs {
		if ctx.Err() != nil {
			return nil
		}
		if _, err := d.EnsureEnqueued(ctx, videoID); err != nil {
			return err
		}
	}
	return nil
}

// submit places the task in the queue and records the enqueue marker.
func (d *Dispatcher) submit(ctx context.Context, videoID string) (bool, error) {
	created, err := SubmitProcessVideo(ctx, d.Client, d.Inspector, videoID, func() (bool, error) {
		// Guard the stale-task replacement: never delete a leftover task for a
		// video that has meanwhile reached a terminal status or was deleted.
		return d.stillPending(ctx, videoID)
	})
	if err != nil {
		return false, err
	}
	if err := d.markEnqueued(ctx, videoID); err != nil {
		return created, err
	}
	return created, nil
}

func (d *Dispatcher) markEnqueued(ctx context.Context, videoID string) error {
	markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, err := d.DB.ExecContext(markCtx, `
		UPDATE videos
		SET processing_enqueued_at = NOW()
		WHERE video_id = $1 AND status = $2 AND delete_flag = 0`, videoID, types.UploadedOnServer)
	if err != nil {
		return fmt.Errorf("record processing enqueue for video %s: %w", videoID, err)
	}
	return nil
}

func (d *Dispatcher) stillPending(ctx context.Context, videoID string) (bool, error) {
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var pending bool
	err := d.DB.QueryRowContext(checkCtx, `SELECT EXISTS(SELECT 1 FROM videos WHERE video_id=$1 AND delete_flag=0 AND status=$2)`, videoID, types.UploadedOnServer).Scan(&pending)
	if err != nil {
		return false, fmt.Errorf("re-check video %s before replacing task: %w", videoID, err)
	}
	return pending, nil
}

// ClearEnqueueMarker makes a still-pending video eligible for reconciliation.
// The worker calls it when it exits without recording a terminal status
// (cancellation or timeout).
func ClearEnqueueMarker(ctx context.Context, db *sql.DB, videoID string) error {
	clearCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, err := db.ExecContext(clearCtx, `UPDATE videos SET processing_enqueued_at = NULL WHERE video_id=$1 AND status=$2 AND delete_flag=0`, videoID, types.UploadedOnServer)
	if err != nil {
		return fmt.Errorf("clear processing enqueue marker for video %s: %w", videoID, err)
	}
	return nil
}
