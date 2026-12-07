package queueing_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"

	"video-streaming-server/config"
	"video-streaming-server/queueing"
	"video-streaming-server/types"
)

// These tests need a live PostgreSQL and Redis and are therefore skipped
// unless ACCEPTANCE_DSN and ACCEPTANCE_REDIS are set. The end-to-end driver in
// testtools/acceptance covers the same behaviour through the real HTTP API;
// these tests pin the queue-level guarantees directly.
func testEnv(t *testing.T) (*sql.DB, *redis.Client) {
	t.Helper()
	dsn := os.Getenv("ACCEPTANCE_DSN")
	redisAddr := os.Getenv("ACCEPTANCE_REDIS")
	if dsn == "" || redisAddr == "" {
		t.Skip("set ACCEPTANCE_DSN and ACCEPTANCE_REDIS to run queue integration tests")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if err := db.Ping(); err != nil {
		t.Fatalf("ping db: %v", err)
	}
	client := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { client.Close() })
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}
	config.AppConfig = &config.Config{
		VideoTaskMaxRetries: 3, VideoTaskTimeout: 10 * time.Minute,
		VideoTaskRetention: time.Hour,
	}
	return db, client
}

func newDispatcher(t *testing.T, db *sql.DB, redisAddr string) *queueing.Dispatcher {
	t.Helper()
	redisOptions := &asynq.RedisClientOpt{Addr: redisAddr}
	client := asynq.NewClient(redisOptions)
	inspector := asynq.NewInspector(redisOptions)
	t.Cleanup(func() {
		_ = client.Close()
		_ = inspector.Close()
	})
	return &queueing.Dispatcher{DB: db, Client: client, Inspector: inspector}
}

func insertVideo(t *testing.T, db *sql.DB, status types.VideoStatus) string {
	t.Helper()
	videoID := "queue-test-" + time.Now().Format("150405.000000000")
	if _, err := db.Exec(`INSERT INTO videos (video_id,title,description,upload_initiate_time,status,delete_flag,source_file_key,source_file_size,video_source) VALUES ($1,'t','d',NOW(),$2,0,'raw_files/x.mp4',10,'upload_form')`, videoID, status); err != nil {
		t.Fatalf("insert video: %v", err)
	}
	t.Cleanup(func() { db.Exec(`DELETE FROM videos WHERE video_id=$1`, videoID) })
	return videoID
}

func TestEnsureEnqueuedIsIdempotent(t *testing.T) {
	db, client := testEnv(t)
	redisAddr := client.Options().Addr
	d := newDispatcher(t, db, redisAddr)
	videoID := insertVideo(t, db, types.UploadedOnServer)

	first, err := d.EnsureEnqueued(context.Background(), videoID)
	if err != nil || first != queueing.EnqueueSubmitted {
		t.Fatalf("first EnsureEnqueued = %v, %v; want submitted", first, err)
	}
	second, err := d.EnsureEnqueued(context.Background(), videoID)
	if err != nil || second != queueing.EnqueueSubmitted {
		t.Fatalf("second EnsureEnqueued = %v, %v; want submitted (already queued)", second, err)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM videos WHERE video_id=$1 AND processing_enqueued_at IS NOT NULL`, videoID).Scan(&count); err != nil {
		t.Fatalf("read marker: %v", err)
	}
	if count != 1 {
		t.Fatalf("enqueue marker not recorded")
	}
}

func TestTerminalVideoIsNotRequeued(t *testing.T) {
	db, client := testEnv(t)
	d := newDispatcher(t, db, client.Options().Addr)
	videoID := insertVideo(t, db, types.ProcessingCompleted)
	result, err := d.EnsureEnqueued(context.Background(), videoID)
	if err != nil {
		t.Fatalf("EnsureEnqueued: %v", err)
	}
	if result != queueing.EnqueueSkipped {
		t.Fatalf("terminal video result = %v; want skipped", result)
	}
}

func TestArchivedTaskIsReplaced(t *testing.T) {
	db, client := testEnv(t)
	d := newDispatcher(t, db, client.Options().Addr)
	videoID := insertVideo(t, db, types.UploadedOnServer)

	if _, err := d.EnsureEnqueued(context.Background(), videoID); err != nil {
		t.Fatalf("initial enqueue: %v", err)
	}
	// Emulate Asynq archiving the task after a timeout: remove it from the
	// queue and drop the marker so the reconciler re-examines it.
	ctx := context.Background()
	key := "asynq:{default}:t:" + queueing.ProcessVideoTaskID(videoID)
	_ = client.Del(ctx, key).Err()
	_ = client.LRem(ctx, "asynq:{default}:pending", 0, queueing.ProcessVideoTaskID(videoID)).Err()
	if _, err := db.Exec(`UPDATE videos SET processing_enqueued_at=NULL WHERE video_id=$1`, videoID); err != nil {
		t.Fatalf("clear marker: %v", err)
	}
	if _, err := d.EnsureEnqueued(context.Background(), videoID); err != nil {
		t.Fatalf("re-enqueue: %v", err)
	}
	if n, _ := client.Exists(ctx, key).Result(); n != 1 {
		t.Fatalf("task was not replaced")
	}
}
