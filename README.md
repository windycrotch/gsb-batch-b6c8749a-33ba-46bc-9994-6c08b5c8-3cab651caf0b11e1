# socksserver

> **Disclaimer.** This project is intended only for network protocol research, connectivity testing, and diagnostics in environments you are authorized to operate. Do not use it in any way that violates local laws or regulations, bypasses billing systems, or accesses networks without authorization. The authors accept no liability for misuse.

[<img src="https://img.shields.io/github/license/esrrhs/socksserver">](https://github.com/esrrhs/socksserver)
[<img src="https://img.shields.io/github/languages/top/esrrhs/socksserver">](https://github.com/esrrhs/socksserver)
[<img src="https://img.shields.io/github/v/release/esrrhs/socksserver">](https://github.com/esrrhs/socksserver/releases)
[<img src="https://img.shields.io/github/downloads/esrrhs/socksserver/total">](https://github.com/esrrhs/socksserver/releases)
[<img src="https://img.shields.io/docker/pulls/esrrhs/socksserver">](https://hub.docker.com/repository/docker/esrrhs/socksserver)
[<img src="https://img.shields.io/github/actions/workflow/status/esrrhs/socksserver/go.yml?branch=master">](https://github.com/esrrhs/socksserver/actions)

A lightweight, high-performance SOCKS5 proxy server with authentication and graceful shutdown support.

## Features

- **Lightweight & High Performance**: Powered by Go standard networking with zero-copy stream splicing.
- **Authentication**: Supports both unauthenticated mode and RFC 1929 username/password authentication.
- **Robust & Resilient**: Dial timeout protection and automatic connection resource reclamation to avoid leaks.
- **Observable Graceful Drain**: On `SIGINT`/`SIGTERM` the listener closes immediately (new TCP connections are refused), existing forwarding connections keep running until they finish or the configurable `-drain-timeout` ceiling is reached; remaining connections are force-closed and a summary log reports accepted / finished / force-closed counts before the process exits `0`.
- **Correct SOCKS5 Failure Replies**: The upstream target is dialed before the CONNECT reply is sent, so an unreachable/refused target yields a proper SOCKS5 failure response instead of a success reply followed by a reset.
- **Cross-Platform Packaging**: One-command cross-compilation for major OSes and architectures (Linux, macOS, Windows, ARM, etc.).
- **Minimal Docker Image**: Multi-stage Alpine build resulting in a compact ~25 MB image.

## Quick Start

### Local Execution

Without authentication:
```bash
./socksserver -l :4455
```

With username and password authentication:
```bash
./socksserver -l :1080 -u myuser -p mypassword
```

### Docker

```bash
docker run --name socksserver -d --privileged --network host --restart=always esrrhs/socksserver ./socksserver -u yourusername -p yourpassword -l :1080
```

Or pass arguments directly:
```bash
docker run --name socksserver -d --net=host --restart=always esrrhs/socksserver -u yourusername -p yourpassword -l :1080
```

## Command Line Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `-l` | (Required) | Listen address and port, e.g. `:1080` or `0.0.0.0:1080` |
| `-u` | `""` | Username for authentication (empty for no auth) |
| `-p` | `""` | Password for authentication |
| `-drain-timeout` | `30s` | Maximum time to wait for active forwarding connections to finish after `SIGINT`/`SIGTERM` before force-closing the remainder. Accepts Go duration values such as `5s`, `30s`, `1m`; `0` (or a negative value) falls back to the `30s` default |
| `-loglevel` | `info` | Log level (`debug`, `info`, `warn`, `error`) |
| `-nolog` | `0` | Disable log file output (`1` to disable writing to log files) |
| `-noprint` | `0` | Disable stdout printing (`1` to disable printing to stdout) |
| `-v` | `false` | Show version and build date |

## Graceful Shutdown & Connection Drain

The proxy is designed for rolling restarts. On receiving `SIGINT` (e.g. Ctrl+C) or `SIGTERM` (e.g. `kill`, container orchestration stop):

1. **Stop accepting immediately.** The listening socket is closed right away, so new TCP connections are rejected (connection refused / RST) instead of being silently accepted and then killed.
2. **Drain existing connections.** Every already-accepted connection keeps performing its SOCKS5 handshake and bidirectional forwarding until both directions end naturally (normal transfer completion, client disconnect, or upstream failure).
3. **Bound the wait.** Drain lasts at most `-drain-timeout` (default `30s`). If connections are still active when the ceiling is reached, the server force-closes their client and upstream sockets.
4. **Emit a summary and exit `0`.** A single summary line is logged (and printed to stdout) when the drain ends:

   ```
   socksserver shutdown summary: accepted=12 finished=10 forced_closed=2 active=0
   ```

   - `accepted` — total TCP connections accepted by this process.
   - `finished` — connections that ended on their own (including handshake, request-parse and upstream-dial failures, normal forwarding end and client early disconnect).
   - `forced_closed` — connections still active at the drain ceiling and force-closed.
   - `active` — sessions not yet fully reaped (normally `0` at exit).

   The accounting invariant `accepted == finished + forced_closed` always holds: each accepted connection is counted exactly once, independently of the two bidirectional copy goroutines closing their sockets. The process exits with status `0` even when some connections had to be force-closed.

Example with a short drain ceiling for fast rolling updates:

```bash
./socksserver -l :4455 -drain-timeout 10s
```

> On Windows, `SIGINT`/Ctrl+C and console Ctrl+Break events are handled by the Go runtime; terminating the process with `TerminateProcess` (for example `taskkill /F` or a Node/Python `kill` that maps to it) cannot run the drain — use a console interrupt/break or a supervisor that sends the equivalent graceful event. On Linux/macOS, `SIGTERM` works as usual.

## Build & Test

A handy `Makefile` is provided for standard workflows:

```bash
# Build binary
make build

# Run tests and race detector
make test
make race

# Build Docker image
make docker

# Cross-platform packaging
make pack-fast   # Quickly pack major platforms (linux/darwin/windows, amd64/arm64)
make pack        # Pack all supported architectures
```
