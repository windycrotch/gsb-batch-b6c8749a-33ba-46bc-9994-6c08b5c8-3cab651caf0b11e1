-- Track the queue handoff between PostgreSQL (source of truth) and Redis
-- (task transport) so a video that finished uploading but never reached the
-- queue remains recoverable.
--
-- processing_enqueued_at is set only after the queue accepted the task. NULL
-- means "uploaded, not queued" and the background reconciler may enqueue it.
-- A stale non-NULL value is re-verified against the queue by the reconciler,
-- which recovers tasks that were archived after a timeout or worker crash.
ALTER TABLE videos
    ADD COLUMN processing_enqueued_at TIMESTAMPTZ;

CREATE INDEX videos_pending_enqueue_idx
    ON videos (upload_end_time, video_id)
    WHERE delete_flag = 0 AND status = 1 AND processing_enqueued_at IS NULL;
