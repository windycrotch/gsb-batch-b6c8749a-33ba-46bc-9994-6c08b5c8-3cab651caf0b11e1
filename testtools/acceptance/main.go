// Command acceptancetest drives the real Dekho API and worker through the
// upload -> enqueue -> process -> status-push lifecycle, with fault injection
// for queue and push failures. It is orchestrated by
// scripts/run_acceptance.sh, which starts the local Docker stack.
package main

import (
	"bytes"
	"context"

	"crypto/tls"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
)

type harness struct {
	apiURL   string
	redis    *redis.Client
	db       *sql.DB
	client   *http.Client
	user     string
	checks   int
	failures int
	paused   map[string]bool
	worker   string
	api      string
}

func main() {
	apiURL := flag.String("api", "http://127.0.0.1:8000", "API base URL")
	redisAddr := flag.String("redis", "127.0.0.1:6379", "Redis address")
	dsn := flag.String("dsn", "postgres://dekho:dekho@127.0.0.1:5432/dekho?sslmode=disable", "Postgres DSN")
	scenario := flag.String("scenario", "all", "scenario: all|happy|retry|cancel|push|restart")
	workerContainer := flag.String("worker", "dekho-eval-worker", "worker container name for fault injection")
	apiContainer := flag.String("api-container", "dekho-eval-api", "API container name for restart injection")
	flag.Parse()

	jar, _ := cookiejar.New(nil)
	db, err := sql.Open("pgx", *dsn)
	if err != nil {
		fmt.Println("RESULT: FAIL open postgres:", err)
		os.Exit(1)
	}
	if err := db.Ping(); err != nil {
		fmt.Println("RESULT: FAIL ping postgres:", err)
		os.Exit(1)
	}
	h := &harness{
		apiURL: strings.TrimRight(*apiURL, "/"),
		redis:  redis.NewClient(&redis.Options{Addr: *redisAddr}),
		db:     db,
		client: &http.Client{
			Jar:     jar,
			Timeout: 60 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
		},
		paused: map[string]bool{},
		worker: *workerContainer,
		api:    *apiContainer,
	}
	defer h.redis.Close()
	defer db.Close()
	defer h.resumeAll()

	if err := h.redis.Ping(context.Background()).Err(); err != nil {
		fmt.Println("RESULT: FAIL cannot reach Redis:", err)
		os.Exit(1)
	}
	if err := h.register(); err != nil {
		fmt.Println("RESULT: FAIL cannot create test user:", err)
		os.Exit(1)
	}
	if err := h.waitHealthy(); err != nil {
		fmt.Println("RESULT: FAIL API/worker not ready:", err)
		os.Exit(1)
	}

	scenarios := map[string]func() error{
		"happy":   h.scenarioHappy,
		"retry":   h.scenarioEnqueueRetry,
		"cancel":  h.scenarioCancellationReschedule,
		"push":    h.scenarioPushAuthority,
		"restart": h.scenarioRestartCompensation,
	}
	order := []string{"happy", "retry", "cancel", "push", "restart"}
	if *scenario != "all" {
		if _, ok := scenarios[*scenario]; !ok {
			fmt.Println("RESULT: FAIL unknown scenario", *scenario)
			os.Exit(2)
		}
		order = []string{*scenario}
	}
	for _, name := range order {
		fmt.Println("\n=== scenario:", name)
		if err := scenarios[name](); err != nil {
			h.fail("%s: %v", name, err)
		}
		h.resumeAll()
	}
	fmt.Printf("\nchecks=%d failures=%d\n", h.checks, h.failures)
	if h.failures > 0 {
		fmt.Println("RESULT: FAIL")
		os.Exit(1)
	}
	fmt.Println("RESULT: PASS")
}

// --- assertions ------------------------------------------------------------

func (h *harness) check(ok bool, format string, args ...any) bool {
	h.checks++
	message := fmt.Sprintf(format, args...)
	if ok {
		fmt.Println("  PASS:", message)
		return true
	}
	h.failures++
	fmt.Println("  FAIL:", message)
	return false
}

func (h *harness) fail(format string, args ...any) {
	h.failures++
	fmt.Println("  FAIL:", fmt.Sprintf(format, args...))
}

// --- setup -----------------------------------------------------------------

func (h *harness) register() error {
	h.user = fmt.Sprintf("eval%d", time.Now().UnixNano())
	email := h.user + "@example.test"
	if err := h.postJSON("/register", map[string]string{"username": h.user, "email": email, "password": "password1234", "confirm_password": "password1234"}, nil); err != nil {
		return fmt.Errorf("register: %w", err)
	}
	if err := h.postJSON("/login", map[string]string{"email": email, "password": "password1234"}, nil); err != nil {
		return fmt.Errorf("login: %w", err)
	}
	return nil
}

func (h *harness) waitHealthy() error {
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		response, err := h.client.Get(h.apiURL + "/healthz")
		if err == nil && response.StatusCode == http.StatusOK {
			response.Body.Close()
			return nil
		}
		if response != nil {
			response.Body.Close()
		}
		time.Sleep(time.Second)
	}
	return errors.New("API health check timed out")
}

func (h *harness) postJSON(path string, body any, out any) error {
	buf := new(bytes.Buffer)
	_ = json.NewEncoder(buf).Encode(body)
	response, err := h.client.Post(h.apiURL+path, "application/json", buf)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	data, _ := io.ReadAll(response.Body)
	if response.StatusCode >= 300 {
		return fmt.Errorf("%s -> HTTP %d: %s", path, response.StatusCode, strings.TrimSpace(string(data)))
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

func (h *harness) getJSON(path string, out any) error {
	response, err := h.client.Get(h.apiURL + path)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	data, _ := io.ReadAll(response.Body)
	if response.StatusCode >= 300 {
		return fmt.Errorf("GET %s -> HTTP %d: %s", path, response.StatusCode, strings.TrimSpace(string(data)))
	}
	return json.Unmarshal(data, out)
}

type videoResponse struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Status  int    `json:"status"`
	Thumb   string `json:"thumbnail"`
	FinalVC string `json:"final_video_codec"`
}

func (h *harness) findVideo(videoID string) (videoResponse, bool, error) {
	var videos []videoResponse
	if err := h.getJSON("/video/", &videos); err != nil {
		return videoResponse{}, false, err
	}
	for _, video := range videos {
		if video.ID == videoID {
			return video, true, nil
		}
	}
	return videoResponse{}, false, nil
}

type createUploadResponse struct {
	VideoID  string `json:"video_id"`
	PartSize int64  `json:"part_size"`
	Parts    []struct {
		PartNumber int32  `json:"part_number"`
		UploadURL  string `json:"upload_url"`
	} `json:"parts"`
}

type partEtag struct {
	PartNumber int32  `json:"part_number"`
	ETag       string `json:"etag"`
}

func (h *harness) createVideo(title string, _ int) (string, []partEtag, error) {
	payload, err := os.ReadFile(sampleVideoPath)
	if err != nil {
		return "", nil, fmt.Errorf("read sample video %q: %w", sampleVideoPath, err)
	}
	size := len(payload)
	create := createUploadResponse{}
	if err := h.postJSON("/video/", map[string]any{
		"title": title, "description": "acceptance test video", "file_name": title + ".mp4",
		"file_size": size, "content_type": "video/mp4",
	}, &create); err != nil {
		return "", nil, err
	}
	var completed []partEtag
	for _, target := range create.Parts {
		start := int64(target.PartNumber-1) * create.PartSize
		end := start + create.PartSize
		if end > int64(size) {
			end = int64(size)
		}
		uploadURL := h.rewriteToLocalS3(target.UploadURL)
		request, err := http.NewRequest(http.MethodPut, uploadURL, bytes.NewReader(payload[start:end]))
		if err != nil {
			return "", nil, err
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return "", nil, fmt.Errorf("upload part %d: %w", target.PartNumber, err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if response.StatusCode >= 300 {
			return "", nil, fmt.Errorf("upload part %d -> HTTP %d", target.PartNumber, response.StatusCode)
		}
		completed = append(completed, partEtag{PartNumber: target.PartNumber, ETag: response.Header.Get("ETag")})
	}
	return create.VideoID, completed, nil
}

var (
	localS3Host     = envOr("ACCEPTANCE_S3_HOST", "127.0.0.1:9000")
	sampleVideoPath = envOr("ACCEPTANCE_SAMPLE_VIDEO", ".acceptance/samples/sample.mp4")
)

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// rewriteToLocalS3 points a presigned URL at the fake S3 port published on the
// host. The fake store ignores signatures, so only the host needs correcting.
func (h *harness) rewriteToLocalS3(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	parsed.Host = localS3Host
	return parsed.String()
}

func (h *harness) confirm(videoID string, parts []partEtag) (int, string, error) {
	buf := new(bytes.Buffer)
	_ = json.NewEncoder(buf).Encode(map[string]any{"parts": parts})
	response, err := h.client.Post(h.apiURL+"/video/"+url.PathEscape(videoID)+"/complete", "application/json", buf)
	if err != nil {
		return 0, "", err
	}
	defer response.Body.Close()
	data, _ := io.ReadAll(response.Body)
	return response.StatusCode, strings.TrimSpace(string(data)), nil
}

// --- queue / database control ---------------------------------------------

// taskIDsForVideo scans the queue for task hashes whose payload names the video.
// Dekho's queue uses a deterministic "video-process-<video_id>" task ID, but
// scanning by payload keeps the harness usable against older code that used
// random task IDs.
func (h *harness) taskIDsForVideo(videoID string) []string {
	ctx := context.Background()
	keys, err := h.redis.Keys(ctx, "asynq:{default}:t:*").Result()
	if err != nil {
		return nil
	}
	var ids []string
	for _, key := range keys {
		message, _ := h.redis.HGet(ctx, key, "msg").Result()
		if strings.Contains(message, `"`+videoID+`"`) {
			ids = append(ids, strings.TrimPrefix(key, "asynq:{default}:t:"))
		}
	}
	return ids
}

func (h *harness) taskState(videoID string) string {
	ids := h.taskIDsForVideo(videoID)
	if len(ids) == 0 {
		return ""
	}
	state, err := h.redis.HGet(context.Background(), "asynq:{default}:t:"+ids[0], "state").Result()
	if errors.Is(err, redis.Nil) {
		return ""
	}
	return state
}

func (h *harness) taskExists(videoID string) bool {
	return len(h.taskIDsForVideo(videoID)) > 0
}

// forgetTask removes every task for a video, emulating a queue that never
// received it.
func (h *harness) forgetTask(videoID string) {
	ctx := context.Background()
	for _, id := range h.taskIDsForVideo(videoID) {
		_ = h.redis.Del(ctx, "asynq:{default}:t:"+id).Err()
		for _, list := range []string{"pending", "active", "aggregating"} {
			_ = h.redis.LRem(ctx, "asynq:{default}:"+list, 0, id).Err()
		}
		_ = h.redis.ZRem(ctx, "asynq:{default}:lease", id).Err()
		_ = h.redis.ZRem(ctx, "asynq:{default}:archived", id).Err()
		_ = h.redis.ZRem(ctx, "asynq:{default}:retry", id).Err()
		_ = h.redis.ZRem(ctx, "asynq:{default}:scheduled", id).Err()
		_ = h.redis.ZRem(ctx, "asynq:{default}:completed", id).Err()
	}
}

// archiveTask moves the task to the archived set, emulating Asynq retiring a
// task that timed out or whose retries were exhausted.
func (h *harness) archiveTask(videoID string) error {
	ctx := context.Background()
	ids := h.taskIDsForVideo(videoID)
	if len(ids) == 0 {
		return errors.New("no task to archive")
	}
	for _, id := range ids {
		state, _ := h.redis.HGet(ctx, "asynq:{default}:t:"+id, "state").Result()
		if state != "" {
			_ = h.redis.LRem(ctx, "asynq:{default}:"+state, 0, id).Err()
			_ = h.redis.ZRem(ctx, "asynq:{default}:"+state, id).Err()
		}
		_ = h.redis.ZRem(ctx, "asynq:{default}:lease", id).Err()
		_ = h.redis.ZAdd(ctx, "asynq:{default}:archived", redis.Z{Score: float64(time.Now().Unix()), Member: id}).Err()
		if err := h.redis.HSet(ctx, "asynq:{default}:t:"+id, "state", "archived").Err(); err != nil {
			return err
		}
	}
	return nil
}

func (h *harness) setSQL(statement string) error {
	_, err := h.db.Exec(statement)
	return err
}

func (h *harness) sqlInt(query string) int {
	var n int
	if err := h.db.QueryRow(query).Scan(&n); err != nil {
		return -1
	}
	return n
}

func (h *harness) outboxCount(videoID string) int {
	return h.sqlInt(fmt.Sprintf("SELECT COUNT(*) FROM outbox_events WHERE aggregate_id='%s'", videoID))
}

func (h *harness) outboxPublished(videoID string) bool {
	return h.sqlInt(fmt.Sprintf("SELECT COUNT(*) FROM outbox_events WHERE aggregate_id='%s' AND published_at IS NOT NULL", videoID)) > 0
}

func (h *harness) waitForStatus(videoID string, want int, timeout time.Duration) (videoResponse, bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if video, ok, err := h.findVideo(videoID); err == nil && ok && video.Status == want {
			return video, true
		}
		time.Sleep(300 * time.Millisecond)
	}
	video, ok, _ := h.findVideo(videoID)
	return video, ok && video.Status == want
}

func (h *harness) waitForTaskState(videoID string, want string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if h.taskState(videoID) == want {
			return true
		}
		time.Sleep(150 * time.Millisecond)
	}
	return false
}

func (h *harness) statusIs(videoID string, want int) bool {
	video, ok, err := h.findVideo(videoID)
	return err == nil && ok && video.Status == want
}

// --- container control -----------------------------------------------------

func (h *harness) pause(container string) error {
	if h.paused[container] {
		return nil
	}
	if err := run("docker", "pause", container); err != nil {
		return err
	}
	h.paused[container] = true
	fmt.Println("  .. paused", container)
	return nil
}

func (h *harness) resume(container string) error {
	if !h.paused[container] {
		return nil
	}
	if err := run("docker", "unpause", container); err != nil {
		return err
	}
	delete(h.paused, container)
	fmt.Println("  .. resumed", container)
	return nil
}

func (h *harness) resumeAll() {
	for container := range h.paused {
		_ = run("docker", "unpause", container)
		delete(h.paused, container)
	}
}

func run(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, output)
	}
	return nil
}

// --- scenarios -------------------------------------------------------------

func (h *harness) scenarioHappy() error {
	videoID, parts, err := h.createVideo("happy", 0)
	if err != nil {
		return err
	}
	code, _, err := h.confirm(videoID, parts)
	if !h.check(err == nil && code == http.StatusAccepted, "confirmation accepted (code=%d err=%v)", code, err) {
		return errors.New("confirmation failed")
	}
	if !h.check(h.waitForTaskState(videoID, "pending", 5*time.Second) || h.taskExists(videoID), "processing task entered the queue") {
		return errors.New("task never queued")
	}
	video, ok := h.waitForStatus(videoID, 2, 5*time.Minute)
	if !h.check(ok, "video reached ProcessingCompleted (status=%d)", video.Status) {
		return fmt.Errorf("video %s did not complete", videoID)
	}
	h.check(video.FinalVC == "h264", "final video codec recorded as h264 (got %q)", video.FinalVC)
	h.check(h.outboxCount(videoID) >= 1, "terminal status persisted an outbox event")
	return nil
}

func (h *harness) scenarioEnqueueRetry() error {
	videoID, parts, err := h.createVideo("retry", 0)
	if err != nil {
		return err
	}
	if _, _, err := h.confirm(videoID, parts); err != nil {
		return err
	}
	if !h.waitForTaskState(videoID, "pending", 10*time.Second) {
		return errors.New("task was not queued initially")
	}
	if err := h.pause(h.worker); err != nil {
		return err
	}
	// End state of "uploaded but not enqueued": row still UploadedOnServer,
	// no task in the queue, no enqueue marker.
	h.forgetTask(videoID)
	if err := h.setSQL(fmt.Sprintf("UPDATE videos SET processing_enqueued_at=NULL WHERE video_id='%s'", videoID)); err != nil {
		return err
	}
	h.check(h.statusIs(videoID, 1), "video is uploaded but not queued")
	h.check(!h.taskExists(videoID), "no processing task exists while enqueue marker is NULL")

	code, body, err := h.confirm(videoID, parts)
	if !h.check(err == nil && code == http.StatusAccepted, "retried confirmation answered accepted (code=%d body=%q)", code, body) {
		return errors.New("retried confirmation failed")
	}
	if !h.check(h.taskExists(videoID), "retried confirmation truly re-submitted the task") {
		return errors.New("retried confirmation did not re-submit")
	}
	if err := h.resume(h.worker); err != nil {
		return err
	}
	video, ok := h.waitForStatus(videoID, 2, 5*time.Minute)
	if !h.check(ok, "re-submitted video completed (status=%d)", video.Status) {
		return errors.New("video did not complete after re-submission")
	}

	// A confirmation retry on a terminal video must not queue it again.
	before := h.taskState(videoID)
	code, _, err = h.confirm(videoID, parts)
	h.check(err == nil && code == http.StatusAccepted, "confirmation retry on terminal video answered accepted (code=%d)", code)
	h.check(h.statusIs(videoID, 2), "terminal status unchanged after duplicate confirmation")
	after := h.taskState(videoID)
	h.check(after == before || after == "" || after == "completed", "terminal video was not re-queued (state %q -> %q)", before, after)
	return nil
}

func (h *harness) scenarioCancellationReschedule() error {
	videoID, parts, err := h.createVideo("cancel", 0)
	if err != nil {
		return err
	}
	if err := h.pause(h.worker); err != nil {
		return err
	}
	if _, _, err := h.confirm(videoID, parts); err != nil {
		return err
	}
	if !h.waitForTaskState(videoID, "pending", 10*time.Second) {
		return errors.New("task was not queued")
	}
	// Emulate a task that exited by cancellation/timeout: Asynq archives it,
	// the video stays UploadedOnServer, and the marker is cleared so the row is
	// eligible again.
	if err := h.archiveTask(videoID); err != nil {
		return fmt.Errorf("archive task: %w", err)
	}
	if err := h.setSQL(fmt.Sprintf("UPDATE videos SET processing_enqueued_at=NULL WHERE video_id='%s' AND status=1", videoID)); err != nil {
		return err
	}
	if !h.check(h.statusIs(videoID, 1), "cancelled video remains UploadedOnServer (not terminal)") {
		return errors.New("cancelled video became terminal")
	}
	if !h.check(h.taskState(videoID) == "archived", "cancelled task is archived, not completed") {
		return errors.New("task was not archived")
	}

	if err := h.resume(h.worker); err != nil {
		return err
	}
	// A confirmation retry must replace the archived task and re-run it.
	code, _, err := h.confirm(videoID, parts)
	h.check(err == nil && code == http.StatusAccepted, "confirmation after cancellation answered accepted (code=%d)", code)
	video, ok := h.waitForStatus(videoID, 2, 5*time.Minute)
	if !h.check(ok, "cancelled video was rescheduled and completed (status=%d)", video.Status) {
		return errors.New("video was not rescheduled")
	}

	// Deleting a video mid-processing must not resurrect it.
	videoID2, parts2, err := h.createVideo("cancel-deleted", 0)
	if err != nil {
		return err
	}
	if _, _, err := h.confirm(videoID2, parts2); err != nil {
		return err
	}
	_, _ = h.waitForStatus(videoID2, 1, 30*time.Second)
	if err := h.deleteVideo(videoID2); err != nil {
		return err
	}
	time.Sleep(3 * time.Second)
	if !h.check(!h.listContains(videoID2), "deleted video is absent from the list") {
		return errors.New("deleted video still listed")
	}
	// A terminal (retained) task is fine; what must not happen is the deleted
	// video being pulled back into processing (pending/active/retry/scheduled).
	state := h.taskState(videoID2)
	if !h.check(!h.taskIsLive(state), "deleted video is not pulled back into processing (task state %q)", state) {
		return errors.New("deleted video was re-queued")
	}
	return nil
}

func (h *harness) taskIsLive(state string) bool {
	switch state {
	case "pending", "active", "retry", "scheduled", "aggregating":
		return true
	default:
		return false
	}
}

func (h *harness) scenarioPushAuthority() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	events, stop, err := h.openSSE(ctx)
	if err != nil {
		return fmt.Errorf("open SSE: %w", err)
	}
	defer stop()
	time.Sleep(700 * time.Millisecond)

	// Video A is processed while an SSE client is connected. It must be pushed.
	videoA, partsA, err := h.createVideo("push-a", 0)
	if err != nil {
		return err
	}
	if _, _, err := h.confirm(videoA, partsA); err != nil {
		return err
	}
	event, got := waitForStatusEvent(events, videoA, 2, 5*time.Minute)
	if !h.check(got, "completion status event was pushed over SSE") {
		return errors.New("no completion event")
	}
	if got {
		h.check(event.ID != "", "pushed event carries a stable id (%q)", event.ID)
	}
	video, ok := h.waitForStatus(videoA, 2, 30*time.Second)
	h.check(ok && video.Status == 2, "list status matches the pushed terminal state (status=%d)", video.Status)

	// Video B completes while no SSE client is connected: the push cannot be
	// delivered, but the database and outbox still record the terminal state.
	stop()
	videoB, partsB, err := h.createVideo("push-b", 0)
	if err != nil {
		return err
	}
	if _, _, err := h.confirm(videoB, partsB); err != nil {
		return err
	}
	videoBResp, okB := h.waitForStatus(videoB, 2, 5*time.Minute)
	if !h.check(okB, "video completed without an SSE listener (status=%d)", videoBResp.Status) {
		return errors.New("video B did not complete")
	}
	h.check(h.outboxPublished(videoB), "terminal event was durably published even though the push failed")
	h.check(h.outboxCount(videoB) >= 1, "terminal status and outbox event were written together")

	// The event survives in the Redis stream, so a fresh page load / later
	// consumer still sees the terminal state. The authoritative read agrees.
	var detail videoResponse
	if err := h.getJSON("/video/"+url.PathEscape(videoB), &detail); err != nil {
		return err
	}
	h.check(detail.Status == 2, "detail endpoint reports the terminal state (status=%d)", detail.Status)
	h.check(h.redisStreamHasEvent(videoB), "published event is present in the Redis status stream")
	return nil
}

func (h *harness) scenarioRestartCompensation() error {
	videoID, parts, err := h.createVideo("restart", 0)
	if err != nil {
		return err
	}
	if err := h.pause(h.worker); err != nil {
		return err
	}
	if _, _, err := h.confirm(videoID, parts); err != nil {
		return err
	}
	if !h.waitForTaskState(videoID, "pending", 10*time.Second) {
		return errors.New("task was not queued")
	}
	// Prepare a row that is pending but not enqueued, then restart the API.
	// The startup reconciliation pass must re-submit it with no client request.
	h.forgetTask(videoID)
	if err := h.setSQL(fmt.Sprintf("UPDATE videos SET processing_enqueued_at=NULL WHERE video_id='%s'", videoID)); err != nil {
		return err
	}
	h.check(h.statusIs(videoID, 1) && !h.taskExists(videoID), "video is pending and not queued before restart")

	if err := run("docker", "restart", h.api); err != nil {
		return err
	}
	if err := h.waitHealthy(); err != nil {
		return err
	}
	// Restarting the API must have re-enqueued the task via startup compensation.
	deadline := time.Now().Add(60 * time.Second)
	queued := false
	for time.Now().Before(deadline) {
		if h.taskExists(videoID) {
			queued = true
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if !h.check(queued, "API restart compensation re-enqueued the pending video") {
		return errors.New("compensation did not enqueue")
	}
	if err := h.resume(h.worker); err != nil {
		return err
	}
	video, ok := h.waitForStatus(videoID, 2, 5*time.Minute)
	if !h.check(ok, "recovered video completed after compensation (status=%d)", video.Status) {
		return errors.New("compensated video did not complete")
	}
	h.check(video.Status == 2 || video.Status == -1, "final status is exactly one terminal value (status=%d)", video.Status)
	return nil
}

// --- SSE capture -----------------------------------------------------------

type sseEvent struct {
	ID    string
	Event string
	Data  json.RawMessage
}

func (h *harness) openSSE(ctx context.Context) (<-chan sseEvent, func(), error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.apiURL+"/server-events/", nil)
	if err != nil {
		return nil, nil, err
	}
	request.Header.Set("Referer", h.apiURL+"/list")
	request.Header.Set("Accept", "text/event-stream")
	response, err := h.client.Do(request)
	if err != nil {
		return nil, nil, err
	}
	if response.StatusCode >= 300 {
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		return nil, nil, fmt.Errorf("SSE -> HTTP %d: %s", response.StatusCode, body)
	}
	events := make(chan sseEvent, 64)
	stop := make(chan struct{})
	var stopOnce sync.Once
	closeStop := func() { stopOnce.Do(func() { close(stop) }) }
	go func() {
		defer close(events)
		defer response.Body.Close()
		reader := newSSEReader(response.Body)
		for {
			select {
			case <-stop:
				return
			default:
			}
			event, err := reader.next()
			if err != nil {
				return
			}
			select {
			case events <- event:
			case <-stop:
				return
			}
		}
	}()
	return events, closeStop, nil
}

func waitForStatusEvent(events <-chan sseEvent, videoID string, want int, timeout time.Duration) (sseEvent, bool) {
	deadline := time.After(timeout)
	for {
		select {
		case event, ok := <-events:
			if !ok {
				return sseEvent{}, false
			}
			if event.Event != "video_status" {
				continue
			}
			var data videoResponse
			if err := json.Unmarshal(event.Data, &data); err != nil {
				continue
			}
			if data.ID == videoID && data.Status == want {
				return event, true
			}
		case <-deadline:
			return sseEvent{}, false
		}
	}
}

type sseReader struct {
	stream *bufStream
}

func newSSEReader(r io.Reader) *sseReader {
	return &sseReader{stream: newBufStream(r)}
}

func (r *sseReader) next() (sseEvent, error) {
	block, err := r.stream.readBlock()
	if err != nil {
		return sseEvent{}, err
	}
	event := sseEvent{}
	for _, line := range strings.Split(block, "\n") {
		switch {
		case strings.HasPrefix(line, "id:"):
			event.ID = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
		case strings.HasPrefix(line, "event:"):
			event.Event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			event.Data = json.RawMessage(strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
	return event, nil
}

// bufStream incrementally reads SSE frames from a blocking response body.
type bufStream struct {
	reader io.Reader
	buf    bytes.Buffer
}

func newBufStream(r io.Reader) *bufStream { return &bufStream{reader: r} }

func (s *bufStream) readBlock() (string, error) {
	for {
		if idx := strings.Index(s.buf.String(), "\n\n"); idx >= 0 {
			block := s.buf.String()[:idx]
			s.buf.Next(idx + 2)
			return block, nil
		}
		chunk := make([]byte, 4096)
		n, err := s.reader.Read(chunk)
		if n > 0 {
			s.buf.Write(chunk[:n])
		}
		if err != nil {
			if s.buf.Len() > 0 {
				block := s.buf.String()
				s.buf.Reset()
				return block, nil
			}
			return "", err
		}
	}
}

// --- misc ------------------------------------------------------------------

func (h *harness) listContains(videoID string) bool {
	_, ok, err := h.findVideo(videoID)
	return err == nil && ok
}

func (h *harness) deleteVideo(videoID string) error {
	request, err := http.NewRequest(http.MethodDelete, h.apiURL+"/video/"+url.PathEscape(videoID), nil)
	if err != nil {
		return err
	}
	response, err := h.client.Do(request)
	if err != nil {
		return err
	}
	response.Body.Close()
	if response.StatusCode >= 300 {
		return fmt.Errorf("delete video -> HTTP %d", response.StatusCode)
	}
	return nil
}

func (h *harness) redisStreamHasEvent(videoID string) bool {
	ctx := context.Background()
	entries, err := h.redis.XRange(ctx, "dekho:events:video-status:v1", "-", "+").Result()
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if value, ok := entry.Values["video_id"].(string); ok && value == videoID {
			return true
		}
	}
	return false
}
