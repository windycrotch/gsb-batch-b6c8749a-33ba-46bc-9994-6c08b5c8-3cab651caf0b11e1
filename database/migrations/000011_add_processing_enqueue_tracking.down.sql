DROP INDEX IF EXISTS videos_pending_enqueue_idx;

ALTER TABLE videos
    DROP COLUMN IF EXISTS processing_enqueued_at;
