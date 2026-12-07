#!/usr/bin/env python3
"""End-to-end acceptance driver for the ovpn-agent convergence work.

It builds nothing itself: run `run_acceptance.sh` (or build the two binaries and pass
--agent-bin/--mock-bin). The driver starts the REAL ovpn-agent binary and the mock Xray
gRPC server, seeds the three user classes (quota-banned / expired / normal, plus a
quota+expiry precedence case) from tests/agent-convergence/sample, and verifies the
contract from the task statement over real HTTP and gRPC:

  * response codes, the mock Xray user set, and the agent SQLite/API state agree;
  * sync / reset / add / remove paths all converge on the same authority;
  * duplicate add/remove are idempotent;
  * a concurrent conflicting burst settles to a stable, DB-consistent set;
  * on POSIX, SIGTERM during an in-flight slow Add is drained without an orphan write.

Exit code is 0 only when every check passes.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))

FAILURES: list[str] = []
CHECKS = 0


def check(condition: bool, message: str) -> None:
    global CHECKS
    CHECKS += 1
    if condition:
        print(f"  PASS  {message}")
    else:
        print(f"  FAIL  {message}")
        FAILURES.append(message)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def http_request(method: str, url: str, body: bytes | None = None, timeout: float = 10.0):
    req = urllib.request.Request(url, data=body, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with NO_PROXY.open(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", "replace")
            return resp.status, raw
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")


def wait_for(url: str, predicate, label: str, timeout: float = 20.0) -> object:
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            status, raw = http_request("GET", url, timeout=3)
            last = (status, raw)
            if status == 200:
                value = predicate(raw)
                if value:
                    return value
        except OSError:
            pass
        time.sleep(0.25)
    raise AssertionError(f"timed out waiting for {label}; last={last}")


def post_json(port: int, path: str, payload: dict | str | bytes, timeout: float = 15.0):
    if isinstance(payload, (dict, list)):
        body = json.dumps(payload).encode()
    elif isinstance(payload, str):
        body = payload.encode()
    else:
        body = payload
    return http_request("POST", f"http://127.0.0.1:{port}{path}", body, timeout=timeout)


def get_json(port: int, path: str):
    status, raw = http_request("GET", f"http://127.0.0.1:{port}{path}", timeout=10)
    try:
        return status, json.loads(raw)
    except json.JSONDecodeError:
        return status, {"_raw": raw}


def mock_state(mock_port: int) -> dict:
    _, data = get_json(mock_port, "/state")
    return data


def wait_mock_members(mock_port: int, expected: list[str], timeout: float = 10.0) -> dict:
    def pred(raw: str):
        data = json.loads(raw)
        members = data.get("members", {}).get("vless-reality", [])
        return data if members == expected else None

    return wait_for(f"http://127.0.0.1:{mock_port}/state", pred, f"mock members={expected}", timeout)


def seed_traffic(db_path: Path) -> None:
    """Insert 100 bytes (60 up + 40 down) inside the rolling window for banned/both."""
    hour_start = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    window = hour_start.strftime("%Y-%m-%dT%H:%M:%SZ")
    conn = sqlite3.connect(db_path, timeout=10)
    try:
        for email in ("banned@accept.test", "both@accept.test"):
            conn.execute(
                "INSERT INTO user_traffic_daily (email, window_start, uplink_bytes, downlink_bytes) "
                "VALUES (?, ?, 60, 40) ON CONFLICT(email, window_start) DO UPDATE SET "
                "uplink_bytes=user_traffic_daily.uplink_bytes+60, "
                "downlink_bytes=user_traffic_daily.downlink_bytes+40",
                (email, window),
            )
        conn.commit()
    finally:
        conn.close()


def terminate(process: subprocess.Popen, grace: float = 5.0) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--agent-bin", default=str(HERE / ".bin" / ("ovpn-agent.exe" if os.name == "nt" else "ovpn-agent")))
    parser.add_argument("--mock-bin", default=str(HERE / ".bin" / ("mockxray.exe" if os.name == "nt" else "mockxray")))
    parser.add_argument("--work-dir", default=None)
    parser.add_argument("--keep-work", action="store_true")
    args = parser.parse_args()

    agent_bin = Path(args.agent_bin)
    mock_bin = Path(args.mock_bin)
    if not agent_bin.exists() or not mock_bin.exists():
        print(f"ERROR: binaries not found: agent={agent_bin.exists()} mock={mock_bin.exists()}")
        print("Run tests/agent-convergence/run_acceptance.sh first (or build with go build).")
        return 2

    work = Path(args.work_dir) if args.work_dir else Path(__import__("tempfile").mkdtemp(prefix="ovpn-conv-"))
    data_dir = work / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    agent_log = open(work / "ovpn-agent.log", "wb")
    mock_log = open(work / "mockxray.log", "wb")

    grpc_port = free_port()
    mock_http_port = free_port()
    agent_port = free_port()

    print(f"work dir: {work}")
    print(f"ports: mock gRPC={grpc_port} mock HTTP={mock_http_port} agent HTTP={agent_port}")

    mock_proc = subprocess.Popen(
        [str(mock_bin), f"--grpc-addr=127.0.0.1:{grpc_port}", f"--http-addr=127.0.0.1:{mock_http_port}"],
        stdout=mock_log, stderr=subprocess.STDOUT, cwd=str(ROOT),
    )
    agent_proc: subprocess.Popen | None = None
    try:
        wait_for(f"http://127.0.0.1:{mock_http_port}/health", lambda raw: json.loads(raw).get("ok") == "true", "mock health")

        agent_proc = subprocess.Popen(
            [
                str(agent_bin),
                f"--listen=127.0.0.1:{agent_port}",
                f"--xray-api=127.0.0.1:{grpc_port}",
                f"--db-path={data_dir}",
                "--poll-interval=1h",
                "--log-level=info",
            ],
            stdout=agent_log, stderr=subprocess.STDOUT, cwd=str(ROOT),
            env={**os.environ, "OVPN_AGENT_TOKEN": ""},
        )

        health = wait_for(
            f"http://127.0.0.1:{agent_port}/health",
            lambda raw: (lambda d: d if d.get("ok") is True else None)(json.loads(raw)),
            "agent health",
            timeout=25,
        )
        check(health.get("xray_api_reachable") is True,
              f"agent reports mock Xray API reachable (health={health})")

        db_path = data_dir / "stats.db"
        wait_for_file(db_path, "agent SQLite database")
        seed_traffic(db_path)
        print("  seeded rolling-window traffic for banned/both (100 bytes at cap)")

        users_sample = json.loads((HERE / "sample" / "users-sync.sample.json").read_text())
        quota_sample = json.loads((HERE / "sample" / "quota-sync.sample.json").read_text())
        normal = "normal@accept.test"
        banned = "banned@accept.test"
        expired = "expired@accept.test"
        both = "both@accept.test"
        tag = "vless-reality"

        print("\n== 1. users sync first (mirrors CLI persistAndSyncPolicies order) ==")
        status, raw = post_json(agent_port, "/users/sync", users_sample)
        check(status == 200 and json.loads(raw).get("users") == 4, f"POST /users/sync -> 200 users=4 (got {status}: {raw[:200]})")
        # With no quota policies yet, only expiry/disabled rules apply: banned+normal eligible.
        time.sleep(0.5)
        members = mock_state(mock_http_port).get("members", {}).get(tag, [])
        check(set(members) == {banned, normal}, f"users-only sync projects expiry state (set={members})")

        print("\n== 2. quota sync converges with precedence ==")
        status, raw = post_json(agent_port, "/quota/sync", quota_sample)
        check(status == 200 and json.loads(raw).get("users") == 4, f"POST /quota/sync -> 200 users=4 (got {status}: {raw[:200]})")
        state = wait_mock_members(mock_http_port, [normal])
        check(state["members"][tag] == [normal], f"Xray set converges to exactly normal (got {state['members']})")

        print("\n== 3. database state agrees ==")

        def quota_row(email: str) -> dict:
            _, data = get_json(agent_port, f"/quota/status?email={email}")
            users = data.get("users", [])
            return users[0] if users else {}

        def user_row(email: str) -> dict:
            _, data = get_json(agent_port, f"/users/status?email={email}")
            users = data.get("users", [])
            return users[0] if users else {}

        check(quota_row(banned).get("blocked_by_quota") is True, "DB /quota/status banned blocked_by_quota=true")
        check(quota_row(both).get("blocked_by_quota") is True, "DB /quota/status both blocked_by_quota=true")
        check(quota_row(normal).get("blocked_by_quota") is False, "DB /quota/status normal not blocked")
        ue = user_row(expired)
        check(ue.get("expired") is True and ue.get("effective_enabled") is False,
              f"DB /users/status expired EffectiveEnabled=false (row={ue})")
        ub = user_row(both)
        check(ub.get("expired") is True and ub.get("blocked_by_quota") is True,
              f"DB both shows expiry + quota ban (row={ub})")

        print("\n== 4. manual reset truthfulness ==")
        status, raw = post_json(agent_port, "/quota/reset", {"email": banned})
        rb = json.loads(raw)
        check(status == 200 and rb.get("runtime_readd") is False and rb.get("reason") == "quota",
              f"reset banned -> 200 runtime_readd=false reason=quota (got {status} {raw[:200]})")
        check(quota_row(banned).get("blocked_by_quota") is True, "banned remains quota-blocked in DB after reset")
        check(mock_state(mock_http_port)["members"][tag] == [normal], "Xray still excludes banned after reset")

        status, raw = post_json(agent_port, "/quota/reset", {"email": expired})
        rb = json.loads(raw)
        check(status == 200 and rb.get("runtime_readd") is False and rb.get("reason") == "expiry",
              f"reset expired -> runtime_readd=false reason=expiry (got {raw[:200]})")
        check(mock_state(mock_http_port)["members"][tag] == [normal], "Xray still excludes expired after reset")

        status, raw = post_json(agent_port, "/quota/reset", {"email": both})
        rb = json.loads(raw)
        check(rb.get("reason") == "quota" and rb.get("runtime_readd") is False,
              f"reset both reports quota precedence (got {raw[:200]})")

        status, raw = post_json(agent_port, "/quota/reset", {"email": normal})
        rb = json.loads(raw)
        check(status == 200 and rb.get("runtime_readd") is True and rb.get("restored") is True,
              f"reset normal restores runtime identity (got {status} {raw[:200]})")
        check(mock_state(mock_http_port)["members"][tag] == [normal], "Xray set still exactly normal after normal reset")

        print("\n== 5. runtime add/remove guards and idempotency ==")
        status, raw = post_json(agent_port, "/runtime/user/add",
                                {"email": banned, "uuid": "11111111-1111-4111-8111-000000000001", "inbound_tag": tag})
        check(status == 409 and "blocked by rolling 30d quota" in raw, f"add banned -> 409 quota (got {status})")
        status, raw = post_json(agent_port, "/runtime/user/add",
                                {"email": expired, "uuid": "11111111-1111-4111-8111-000000000002", "inbound_tag": tag})
        check(status == 409 and "disabled or expired" in raw, f"add expired -> 409 expiry (got {status})")
        status, raw = post_json(agent_port, "/runtime/user/add",
                                {"email": both, "uuid": "11111111-1111-4111-8111-000000000004", "inbound_tag": tag})
        check(status == 409 and "blocked by rolling 30d quota" in raw, f"add both -> 409 quota precedence (got {status})")
        status, raw = post_json(agent_port, "/runtime/user/add",
                                {"email": normal, "uuid": "11111111-1111-4111-8111-000000000003", "inbound_tag": tag})
        check(status == 200 and json.loads(raw).get("ok") is True, f"add normal (duplicate) -> 200 (got {status} {raw[:120]})")

        status, raw = post_json(agent_port, "/runtime/user/remove", {"email": normal, "inbound_tag": tag})
        check(status == 200 and json.loads(raw).get("ok") is True, f"remove normal -> 200 (got {status})")
        check(mock_state(mock_http_port).get("members", {}).get(tag, []) == [], "Xray set empty after remove")
        status, raw = post_json(agent_port, "/runtime/user/remove", {"email": normal, "inbound_tag": tag})
        check(status == 200 and json.loads(raw).get("absent") is True, f"duplicate remove -> 200 absent=true (got {status} {raw[:120]})")
        status, _ = post_json(agent_port, "/runtime/user/remove", {"email": banned, "inbound_tag": tag})
        check(status == 200, "remove never-present banned -> 200 idempotent")
        status, raw = post_json(agent_port, "/runtime/user/add",
                                {"email": normal, "uuid": "11111111-1111-4111-8111-000000000003", "inbound_tag": tag})
        check(status == 200, f"re-add normal -> 200 (got {status})")
        wait_mock_members(mock_http_port, [normal])

        print("\n== 6. stability of repeated reads ==")
        for i in range(5):
            st = mock_state(mock_http_port)["members"][tag]
            check(st == [normal], f"stable read #{i+1}: set={st}")
            time.sleep(0.2)

        print("\n== 7. concurrent conflicting burst ==")
        race_email = "race@accept.test"
        race_uuid = "22222222-2222-4222-8222-000000000009"
        # Sync payloads carry the FULL authoritative set (the four sample users plus the
        # race user), exactly like a real operator sync; the conflict churn targets race.
        full_users_body = dict(users_sample)
        full_users_body["users"] = users_sample["users"] + [{
            "username": "race", "email": race_email, "uuid": race_uuid,
            "enabled": True, "inbound_tag": tag,
        }]
        full_quota_body = dict(quota_sample)
        full_quota_body["users"] = quota_sample["users"] + [{
            "email": race_email, "uuid": race_uuid, "inbound_tag": tag,
            "quota_enabled": True, "monthly_quota_byte": 1099511627776,
        }]
        post_json(agent_port, "/users/sync", full_users_body)
        post_json(agent_port, "/quota/sync", full_quota_body)
        add_body = json.dumps({"email": race_email, "uuid": race_uuid, "inbound_tag": tag})
        rm_body = json.dumps({"email": race_email, "inbound_tag": tag})
        reset_body = json.dumps({"email": race_email})
        full_users_raw = json.dumps(full_users_body)
        full_quota_raw = json.dumps(full_quota_body)

        jobs = []
        for _ in range(24):
            jobs += [
                ("/runtime/user/add", add_body),
                ("/runtime/user/remove", rm_body),
                ("/quota/reset", reset_body),
                ("/users/sync", full_users_raw),
                ("/quota/sync", full_quota_raw),
            ]

        burst_errors: list[str] = []

        def run_job(job):
            path, body = job
            status, raw = post_json(agent_port, path, body, timeout=30)
            if status != 200:
                return f"{path} -> {status}: {raw[:200]}"
            return None

        with ThreadPoolExecutor(max_workers=16) as pool:
            for err in pool.map(run_job, jobs):
                if err:
                    burst_errors.append(err)
        check(not burst_errors, f"all {len(jobs)} concurrent conflicting requests returned 200 ({len(burst_errors)} errors)")
        for err in burst_errors[:5]:
            print("    burst error:", err)

        # Final full authoritative sync settles the burst; the desired set is normal + race
        # (banned/both stay quota-blocked, expired/both stay expiry-blocked).
        status, raw = post_json(agent_port, "/users/sync", full_users_body)
        check(status == 200, f"final full users sync after burst -> 200 (got {status} {raw[:200]})")
        expected_union = sorted([normal, race_email])
        deadline = time.monotonic() + 10
        settled = False
        last_members: list[str] = []
        while time.monotonic() < deadline:
            last_members = sorted(mock_state(mock_http_port)["members"].get(tag, []))
            if last_members == expected_union:
                settled = True
                break
            time.sleep(0.25)
        check(settled, f"post-burst set converges to DB authority {expected_union} (last={last_members})")
        stable = True
        for _ in range(4):
            time.sleep(0.4)
            if sorted(mock_state(mock_http_port)["members"].get(tag, [])) != expected_union:
                stable = False
                break
        check(stable, "post-burst reads are stable over time")

        print("\n== 8. SIGTERM drain of an in-flight slow write (POSIX only) ==")
        if os.name == "nt":
            print("  SKIP  Windows cannot deliver catchable SIGTERM to a native process; "
                  "drain semantics are covered by go test TestCoordinatorShutdownDrainsInFlightWrite")
        else:
            status, _ = http_request("POST", f"http://127.0.0.1:{mock_http_port}/control/add-delay?ms=1500")
            check(status == 200, "mock add delay set to 1500ms")
            before = mock_state(mock_http_port)["add_calls"]
            add_result: dict = {}

            def slow_add():
                st, raw = post_json(agent_port, "/runtime/user/add",
                                    {"email": "shut@accept.test", "uuid": "33333333-3333-4333-8333-000000000007", "inbound_tag": tag},
                                    timeout=30)
                add_result["status"] = st
                add_result["raw"] = raw

            t = threading.Thread(target=slow_add)
            t.start()
            # Wait until the delayed Add has reached the mock.
            reached = False
            end = time.monotonic() + 5
            while time.monotonic() < end:
                if mock_state(mock_http_port)["add_calls"] > before:
                    reached = True
                    break
                time.sleep(0.1)
            check(reached, "slow add reached mock Xray before shutdown")
            time.sleep(0.3)
            agent_proc.send_signal(signal.SIGTERM)
            try:
                rc = agent_proc.wait(timeout=20)
                exited = True
            except subprocess.TimeoutExpired:
                rc = None
                exited = False
                agent_proc.kill()
            check(exited and rc == 0, f"agent exited cleanly after SIGTERM within 20s (rc={rc})")
            t.join(timeout=10)
            check(add_result.get("status") == 200, f"in-flight add completed with 200 during drain (got {add_result.get('status')})")
            time.sleep(0.5)
            state_after = mock_state(mock_http_port)
            check("shut@accept.test" in state_after["members"].get(tag, []), "in-flight write landed in Xray (no orphan/lost write)")
            calls_after_exit = state_after["add_calls"]
            time.sleep(1.0)
            calls_later = mock_state(mock_http_port)["add_calls"]
            check(calls_later == calls_after_exit, f"no Xray writes after agent exit (calls {calls_after_exit} -> {calls_later})")
            http_request("POST", f"http://127.0.0.1:{mock_http_port}/control/add-delay?ms=0")
            agent_proc = None  # handled by outer teardown guard

    except Exception as exc:  # noqa: BLE001 - driver reports any harness failure
        import traceback
        traceback.print_exc()
        check(False, f"driver exception: {exc}")
    finally:
        if agent_proc is not None:
            terminate(agent_proc)
        terminate(mock_proc)
        agent_log.close()
        mock_log.close()
        if not args.keep_work:
            import shutil
            shutil.rmtree(work, ignore_errors=True)
        else:
            print(f"logs kept in {work}")

    print(f"\n==== {CHECKS - len(FAILURES)}/{CHECKS} checks passed ====")
    if FAILURES:
        print("FAILURES:")
        for msg in FAILURES:
            print("  -", msg)
        return 1
    print("ACCEPTANCE PASSED")
    return 0


def wait_for_file(path: Path, label: str, timeout: float = 10.0) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if path.exists():
            return
        time.sleep(0.1)
    raise AssertionError(f"timed out waiting for {label} at {path}")


if __name__ == "__main__":
    sys.exit(main())
