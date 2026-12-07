# Local acceptance runbook

This runbook describes how to verify the upload -> enqueue -> process -> status
push lifecycle locally, including the failure paths. It complements
`docs/architecture/video-processing-separation.md`.

## What is covered

The driver (`testtools/acceptance`) drives the real HTTP API, worker, PostgreSQL
and Redis, using a stand-in S3 store and a tiny generated video. It asserts:

| Scenario   | Flow under test |
|------------|-----------------|
| `happy`    | Confirm an upload, watch the task enter the queue, and reach `ProcessingCompleted` with a terminal outbox event. |
| `retry`    | "Uploaded but not enqueued": a repeated confirm must genuinely re-submit the task (not merely answer `202`). A confirm on an already-terminal video must not re-queue it. |
| `cancel`   | A task archived by cancellation/timeout leaves the video at `UploadedOnServer`; a later confirm re-submits and completes it. A deleted video is never pulled back into processing. |
| `push`     | A completion is pushed over SSE with a stable event ID while a client is connected. With no client, the database + outbox still record the terminal state, the status stream keeps the event, and the detail endpoint agrees with the list. |
| `restart`  | A video left pending-but-not-queued is re-enqueued by the API's startup compensation after a restart, then completes exactly once. |

## Running

Prerequisites: Docker (with the Compose plugin), Go 1.27+, and outbound access
to a Go module proxy.

```bash
scripts/run_acceptance.sh            # all scenarios
scripts/run_acceptance.sh retry      # one scenario
```

The script builds `Dockerfile.acceptance`, generates a self-signed certificate,
starts PostgreSQL/Redis/fake-S3, applies the migrations, starts the API, worker
and TLS terminator, and runs the driver. It tears the stack down at the end.

Passing scenarios print `RESULT: PASS`; any failed check fails the run with a
non-zero exit status.

## Why a TLS terminator

The API sets its auth cookie with `Secure`, so the browser-facing flow requires
HTTPS. The stack therefore publishes the API through `testtools/tlsproxy` on
`https://127.0.0.1:8443`, and the driver talks to that endpoint. This mirrors
production (a browser on HTTPS) without changing production cookie settings.

## Layout

| Path | Purpose |
|------|---------|
| `docker-compose.acceptance.yml` | Local stack: PostgreSQL, Redis, fake S3, API, worker, TLS terminator. |
| `Dockerfile.acceptance` | Toolchain image (Go + ffmpeg) that also builds the container-side tools. |
| `testtools/fakes3` | Minimal in-memory S3-compatible store (multipart, get/put/delete, list, list-parts). |
| `testtools/migrateup` | Applies `.up.sql` migrations for the stack (production uses golang-migrate). |
| `testtools/tlsproxy`, `testtools/gencert` | HTTPS terminator and certificate generator. |
| `testtools/acceptance` | Scenario driver. |
| `queueing/dispatch_test.go` | Queue-level idempotency tests (skipped unless `ACCEPTANCE_DSN`/`ACCEPTANCE_REDIS` are set). |
| `shared/sse_test.go` | Congestion-retry behaviour of status delivery. |

## Manual reproduction of the original defects

The scenarios were validated against the pre-fix code as well:

1. **Retried confirmation did not re-submit.** With Asynq's unique lock enabled
   (`VIDEO_TASK_UNIQUE_TTL=1h`), deleting the queued task and clearing the
   enqueue state then re-confirming returned `202` but left no task.
2. **Cancellation stranded the video.** An archived task stayed at
   `UploadedOnServer` with no reschedule.
3. **Restart did not compensate.** A pending-but-not-queued row was not
   re-enqueued on API startup.

All three pass with the current implementation. To reproduce the first two on
old code, temporarily restore the unique lock and the missing re-submission
path; the driver reports `FAIL: retried confirmation truly re-submitted the task`
and `FAIL: cancelled video was rescheduled and completed`.

## Teardown

`scripts/run_acceptance.sh` removes its containers and volumes on exit. To clean
up manually:

```bash
docker compose -p dekho-acceptance -f docker-compose.acceptance.yml down -v --remove-orphans
```
