# Atomic SQLite Pack Releases

The Scribe client discovers data packs through `GET /packs/sqlite/list` and
then downloads individual files through `GET /packs/sqlite/<name>.sqlite`.
Historically both endpoints read the same mutable directory
(`packs/sqlite`) independently while the external refresh flow overwrote
files in place (`cp -f …/*.sqlite packs/sqlite/`). During that window a
client could list a brand-new file name and download the previous content, or
download a file that was still being written.

This document describes the atomic batch-release mechanism added in
`internal/packrelease`, how to run the repeatable local sample, and the tests
that cover the required scenarios.

## Design

A release is an **immutable generation** contained in its own directory.
Exactly one generation is current at any time, selected by a single atomic
pointer. The list and download handlers resolve the same immutable
`*Release` snapshot from a `sync/atomic.Pointer` on every request.

```
<release-root>/
├── current.json                 # pointer: {"id": "gen-2", "publishedAt": …}
├── generations/
│   ├── gen-1/                   # immutable, complete batch
│   │   ├── release.json          # manifest: id, timestamp, files (size + sha256)
│   │   ├── ENLanguageData.sqlite
│   │   └── …
│   └── gen-2/
│       ├── release.json
│       └── …
└── staging/
    └── gen-2/                   # batch being assembled — never served
```

Publication (`Store.Commit`) is one serialized state transition:

1. The publisher assembles the complete batch in `staging/<id>/` (writes or
   copies files there; the directory is private and never exposed).
2. The batch is validated before anything becomes visible:
   - pack names must be plain `.sqlite` base names (no separators, no `..`,
     no control characters);
   - files must be regular, non-empty (a zero-byte file means a half-written
     pack);
   - every file is checksummed (SHA-256) into `release.json`;
   - an optional `ExpectedFiles` set enforces that the whole intended batch
     is present (no missing or extra files);
   - subdirectories inside a batch are rejected; auxiliary names such as
     `*.sqlite.tmp` are ignored.
3. The manifest is written into the staging directory, then
   `staging/<id>` is moved to `generations/<id>` with one `os.Rename` —
   atomic on both Linux and Windows because both are siblings under the
   store root.
4. `current.json` is replaced atomically via a temp file + rename (with a
   small retry loop for Windows sharing violations).
5. The in-memory `atomic.Pointer[Release]` is swapped last. This swap is the
   request-visible linearization point.

Failure semantics:

- Any validation error, switch hook error or pointer-rename failure returns
  an error and leaves the previous release untouched. A generation that was
  materialized but not pointed at is removed as a best-effort rollback.
- The failed batch never reaches `current.json`, so it never appears in the
  list and is not downloadable. The store remains usable: subsequent commits
  and HTTP requests work, and the same generation id can be retried after a
  rolled-back switch.
- Generations are immutable and are never modified or deleted by the store.
  This is what makes in-flight transfers safe.

Concurrency semantics:

- `List` and `Download` each load one `Release` snapshot and use only that
  snapshot for the whole request. They therefore share the same publication
  state — the list can never advertise generation N while a download reads
  generation M.
- `Download` opens the pack file from the pinned generation directory and
  streams the open `*os.File` through `http.ServeContent`. The open handle
  pins the inode; a switch that lands mid-transfer swaps the pointer for new
  requests but cannot change the bytes of the response already streaming.
  New requests after the switch resolve the new snapshot.
- A `X-Pack-Release: <generation-id>` response header on both endpoints lets
  clients/tests prove which generation a response came from. The JSON list
  contract (`["ENLanguageData.sqlite", …]`) and all download headers are
  unchanged.

External publisher handoff:

- The refresh process can publish out-of-process with `cmd/packpublish`
  (see below). The long-running server polls `current.json`
  (`Store.Watch`, default every 2s; interval configurable) and advances its
  snapshot only when the pointer names a fully loadable generation. A
  corrupt/unloadable pointer is logged and the server keeps serving the
  previous release. `Store.Reload` is the same handoff for embedders/tests.
- Compatibility: if no pointer exists, `setupStaticFiles` adopts the legacy
  loose directory `<fileSystem>/sqlite` as an in-memory `legacy` release.
  Existing deployments and the existing on-disk layout keep working until
  the first atomic publish; the generic `/packs/*` static file serving and
  all traversal guards are unchanged.

## Configuration

| Key / environment variable | Default | Meaning |
| --- | --- | --- |
| `packsReleaseDir` (viper/config yaml) | — | Release store root |
| `PACKS_RELEASE_DIR` (env) | — | Release store root (used when the viper key is empty) |
| — | `<parent of fileSystem>/packs-sqlite-releases` | Default root, a sibling of `./packs` so the generic file server never exposes staging/generations |
| `packsReleaseWatchInterval` / `PACKS_RELEASE_WATCH_INTERVAL` | `2s` | Pointer polling interval (Go duration) |

The SQLite endpoints remain mounted at `GET /packs/sqlite/list` and
`GET /packs/sqlite/<name>.sqlite` inside the single `/packs/*filepath`
handler in `api/server.go`.

## Repeatable local sample

The sample is a self-contained program that creates a fresh temporary
directory, prepares generations, and drives the real store + Gin handler over
HTTP. It walks through all three scenarios and exits non-zero if any
invariant is violated:

```bash
# From the repository root:
go run ./examples/packrelease-demo

# Or via the Make target / shell wrapper:
make demo-pack-release
bash scripts/demo_pack_release.sh
```

The printed transcript shows:

1. generation `gen-1` published and served by list/download;
2. `gen-2` assembled in the private staging directory while the list still
   returns `gen-1`;
3. a simulated switch failure → rollback, old content still downloads, the
   new file returns 404;
4. a healthy `gen-2-retry` switch → list and downloads move together;
5. a slow 2 MiB client downloading the big file while a `gen-3` switch
   happens mid-transfer → the complete body is exactly the `gen-2` bytes and
   carries `X-Pack-Release: gen-2-retry`; the next request sees `gen-3`.

The temporary root path is printed and kept on disk so `current.json`,
`generations/` and `staging/` can be inspected. Each run uses a new temp
directory, so the sample is repeatable. The same scenario also runs as a
test: `go test ./examples/packrelease-demo/`.

## Publishing from the refresh pipeline

`cmd/packpublish` is the publisher-side command used by an external refresh
flow (the Python/`update_data.sh` pipeline produces
`scribe_data_sqlite_export/*.sqlite`):

```bash
go build -o ./bin/packpublish ./cmd/packpublish

./bin/packpublish \
  -root ./packs-sqlite-releases \
  -src  ./scribe_data_sqlite_export \
  -id   "$(date -u +%Y%m%dT%H%M%SZ)" \
  -expect ENLanguageData.sqlite,FRLanguageData.sqlite,DELanguageData.sqlite
```

- Exit code `0`: the batch is the new current release; the server's pointer
  watcher picks it up within the polling interval.
- Exit code `1`: validation/switch failure; the previous release remains
  active and the error is printed to stderr.
- Exit code `2`: bad arguments.

To migrate `update_data.sh`'s final copy step, replace the direct
`cp -f "$TEMP_DIR/scribe_data_sqlite_export"/*.sqlite "$PACKS_DIR/"` with
the `packpublish` invocation above (building the CLI first, as the workflow
already builds the migrate tool), and set `PACKS_RELEASE_DIR` for the server
process. The legacy `packs/sqlite` directory continues to work as the
bootstrap fallback.

## Tests

```bash
# New package: store semantics, HTTP handler and all three scenarios
go test -count=1 ./internal/packrelease/ -v

# Production wiring through the real /packs/*filepath router
go test -count=1 ./api/ -run 'PackRelease|SQLite|Static|DirectoryTraversal|OtherPacks' -v

# Race detector across every touched package
go test -race -count=1 ./internal/packrelease/ ./api/ ./cmd/packpublish/ ./examples/packrelease-demo/
```

Coverage of the three required scenarios:

| Scenario | Store/handler tests | Router-level tests | Sample |
| --- | --- | --- | --- |
| Successful switch | `TestCommitSuccessfulSwitch`, `TestPublishFromDirectory`, `TestReloadPicksUpExternalPublisherSwitch` | `TestPackReleaseRouterSuccessfulSwitch` | demo stages 1 & 4 |
| Failed switch / rollback | `TestCommitFailureRollback` (empty pack, missing expected files, hook failure, pointer-rename failure), `TestReloadPointerBranches`, `TestPackPublishRun` failure case | `TestPackReleaseRouterSwitchFailureRollback` | demo stage 3 |
| Switch concurrent with download | `TestOpenHandlePinsGeneration`, `TestHTTPDownloadCompletesAcrossSwitch`, `TestConcurrentListDownloadAndSwitch` (race-storm) | `TestPackReleaseRouterConcurrentDownloadAndSwitch` | demo stage 5 / `TestDemoScenario` |

The pre-existing `api/handlers` and `cmd/migrate/sqlite` test failures on a
Windows host without the symlink privilege / with backslash path assertions
are environmental and unrelated to this change; all packages touched by this
feature pass on Windows and under `-race`.
