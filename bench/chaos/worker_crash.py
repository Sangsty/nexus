#!/usr/bin/env python3
"""Chaos test: kill an extractor worker mid-batch and prove effectively-once processing.

What it does
  1. Runs N extractor replicas with an artificial delay before each commit (widens the crash window).
  2. Submits T tasks through the public API.
  3. Once some tasks are done, SIGKILLs one worker (no graceful shutdown, no offset commit).
  4. Waits for the consumer group to rebalance and the survivors to finish everything.
  5. Checks invariants directly in Postgres and writes a JSON report to bench/results/.

Invariants (the script exits non-zero if any fail)
  - every task reaches `extracted`                          -> nothing lost
  - exactly one document.extracted outbox event per task    -> nothing duplicated
  - exactly one processed_events row per submitted event    -> the ledger agrees

Usage (from the repo root, with the stack running):
  python bench/chaos/worker_crash.py --tasks 60 --replicas 3

Standard library only, so it runs anywhere Python 3.11+ and Docker are installed.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TERMINAL = ("extracted", "dead_lettered", "failed")


# ---------------------------------------------------------------- helpers

def sh(args: list[str], env: dict | None = None, check: bool = True) -> str:
    res = subprocess.run(args, cwd=ROOT, env=env, capture_output=True, text=True)
    if check and res.returncode != 0:
        sys.exit(f"command failed: {' '.join(args)}\n{res.stderr}")
    return res.stdout.strip()


def sql(query: str) -> list[list[str]]:
    out = sh(["docker", "compose", "exec", "-T", "postgres",
              "psql", "-U", "nexus", "-d", "nexus", "-At", "-F", "|", "-c", query])
    return [line.split("|") for line in out.splitlines() if line]


def api(method: str, url: str, token: str | None = None, body: bytes | None = None,
        content_type: str = "application/json", headers: dict | None = None) -> dict:
    req = urllib.request.Request(url, data=body, method=method)
    req.add_header("Content-Type", content_type)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        sys.exit(f"{method} {url} -> {e.code}: {e.read().decode()}")


def multipart(field: str, filename: str, data: bytes, ctype: str) -> tuple[bytes, str]:
    boundary = uuid.uuid4().hex
    body = (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"{field}\"; filename=\"{filename}\"\r\n"
        f"Content-Type: {ctype}\r\n\r\n"
    ).encode() + data + f"\r\n--{boundary}--\r\n".encode()
    return body, f"multipart/form-data; boundary={boundary}"


def extractor_containers() -> list[str]:
    return [c for c in sh(["docker", "compose", "--profile", "app", "ps", "-q", "extractor"]).splitlines() if c]


def scale_extractors(n: int, slowdown_ms: int) -> None:
    env = {**os.environ, "EXTRACTOR_SLOWDOWN_MS": str(slowdown_ms)}
    sh(["docker", "compose", "--profile", "app", "up", "-d", "--no-deps",
        "--scale", f"extractor={n}", "--force-recreate", "extractor"], env=env)


def status_counts(ids_sql: str) -> dict[str, int]:
    rows = sql(f"SELECT status, count(*) FROM tasks WHERE id = ANY({ids_sql}) GROUP BY status")
    return {s: int(n) for s, n in rows}


# ---------------------------------------------------------------- main

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--tasks", type=int, default=60)
    ap.add_argument("--replicas", type=int, default=3)
    ap.add_argument("--slowdown-ms", type=int, default=300, help="per-task delay before commit")
    ap.add_argument("--kill-at", type=float, default=0.25, help="kill once this fraction is done")
    ap.add_argument("--timeout", type=int, default=300)
    args = ap.parse_args()

    print(f"[1/6] starting {args.replicas} extractor replicas (slowdown {args.slowdown_ms} ms)")
    scale_extractors(args.replicas, args.slowdown_ms)
    time.sleep(8)  # let the group form

    print("[2/6] creating user and uploading a document")
    email = f"chaos-{uuid.uuid4().hex[:8]}@nexus.dev"
    creds = json.dumps({"email": email, "password": "chaos-pass-123"}).encode()
    api("POST", f"{args.api}/v1/auth/register", body=creds)
    form = f"username={email}&password=chaos-pass-123".encode()
    token = api("POST", f"{args.api}/v1/auth/token", body=form,
                content_type="application/x-www-form-urlencoded")["access_token"]
    text = ("Nexus chaos test document. " * 400 + uuid.uuid4().hex).encode()
    body, ctype = multipart("file", "chaos.txt", text, "text/plain")
    doc = api("POST", f"{args.api}/v1/documents", token=token, body=body, content_type=ctype)

    print(f"[3/6] submitting {args.tasks} tasks")
    task_ids = []
    t_submit = time.time()
    for _ in range(args.tasks):
        t = api("POST", f"{args.api}/v1/tasks", token=token,
                body=json.dumps({"document_id": doc["id"], "type": "summarize"}).encode(),
                headers={"Idempotency-Key": uuid.uuid4().hex})
        task_ids.append(t["id"])
    ids_sql = "ARRAY[" + ",".join(f"'{i}'" for i in task_ids) + "]::uuid[]"
    keys_sql = "ARRAY[" + ",".join(f"'{i}'" for i in task_ids) + "]::text[]"

    target = int(args.tasks * args.kill_at)
    print(f"[4/6] waiting until {target} tasks are extracted, then killing a worker")
    deadline = time.time() + args.timeout
    while status_counts(ids_sql).get("extracted", 0) < target:
        if time.time() > deadline:
            sys.exit("timed out before kill point; is the extractor running? `docker compose logs extractor`")
        time.sleep(0.5)
    victim = extractor_containers()[0]
    done_at_kill = status_counts(ids_sql).get("extracted", 0)
    sh(["docker", "kill", "--signal", "SIGKILL", victim])
    t_kill = time.time()
    print(f"      killed {victim[:12]} with {done_at_kill}/{args.tasks} done")

    print("[5/6] waiting for survivors to finish")
    while True:
        counts = status_counts(ids_sql)
        finished = sum(counts.get(s, 0) for s in TERMINAL)
        print(f"      {str(counts):<70}", end="\r")
        if finished == args.tasks:
            break
        if time.time() > deadline:
            print()
            sys.exit(f"timed out: {counts}")
        time.sleep(1)
    t_done = time.time()
    print()

    print("[6/6] verifying invariants in Postgres")
    extracted = status_counts(ids_sql).get("extracted", 0)
    ev_total, ev_distinct = map(int, sql(
        f"SELECT count(*), count(DISTINCT key) FROM outbox_events "
        f"WHERE topic = 'nexus.documents.extracted' AND key = ANY({keys_sql})")[0])
    ledger = int(sql(
        f"SELECT count(*) FROM processed_events WHERE consumer = 'extractor' AND event_id IN ("
        f"  SELECT payload->>'event_id' FROM outbox_events "
        f"  WHERE topic = 'nexus.tasks.submitted' AND key = ANY({keys_sql}))")[0][0])
    finish_times = sorted(float(r[0]) for r in sql(
        f"SELECT extract(epoch FROM updated_at) FROM tasks WHERE id = ANY({ids_sql})"))
    after_kill = [t for t in finish_times if t >= t_kill]
    first_after_kill = (after_kill[0] - t_kill) if after_kill else None
    longest_gap = max((b - a for a, b in zip(finish_times, finish_times[1:], strict=False)), default=0.0)
    logs = sh(["docker", "compose", "--profile", "app", "logs", "--no-color", "extractor"], check=False)
    duplicates_absorbed = logs.count("duplicate event skipped") + logs.count("duplicate detected at commit")

    checks = {
        "all_tasks_extracted": extracted == args.tasks,
        "one_event_per_task": ev_total == args.tasks and ev_distinct == args.tasks,
        "ledger_matches": ledger == args.tasks,
    }
    report = {
        "scenario": "SIGKILL one extractor replica mid-batch",
        "timestamp": datetime.now(UTC).isoformat(),
        "tasks": args.tasks,
        "replicas": args.replicas,
        "slowdown_ms": args.slowdown_ms,
        "done_at_kill": done_at_kill,
        "extracted": extracted,
        "document_extracted_events": ev_total,
        "processed_events_rows": ledger,
        "duplicate_deliveries_absorbed": duplicates_absorbed,
        "seconds_to_first_completion_after_kill": round(first_after_kill, 2) if first_after_kill is not None else None,
        "longest_completion_gap_seconds": round(longest_gap, 2),
        "total_seconds": round(t_done - t_submit, 2),
        "checks": checks,
        "passed": all(checks.values()),
    }

    out_dir = ROOT / "bench" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"worker_crash_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    out.write_text(json.dumps(report, indent=2))

    print()
    width = max(len(k) for k in report)
    for k, v in report.items():
        if k != "checks":
            print(f"  {k:<{width}}  {v}")
    for k, ok in checks.items():
        print(f"  {'PASS' if ok else 'FAIL'}  {k}")
    print(f"\nreport written to {out.relative_to(ROOT)}")

    print("restoring a single extractor without slowdown")
    scale_extractors(1, 0)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
