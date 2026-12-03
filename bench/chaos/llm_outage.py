#!/usr/bin/env python3
"""Chaos test: cut the AI worker off from the LLM while tasks are queued, then restore it.

What it does
  1. Creates a user, uploads the fixture handbook and runs one Q&A task (warms the model and index).
  2. Stops `llm-proxy`, the only network path from the worker to Ollama (embeddings and generation).
  3. Submits N Q&A tasks during the outage. The API must keep accepting work (202).
  4. Holds the outage for --outage seconds while recording how many tasks sit in `retrying`.
  5. Starts `llm-proxy` again and waits for every task to reach a terminal state.
  6. Checks invariants in Postgres and through the API, and writes a JSON report to bench/results/.

Invariants (the script exits non-zero if any fail)
  - every task reaches `completed`, none dead-lettered  -> retries + backoff outlast the outage
  - the API accepted every submission during the outage  -> failures stay inside the worker
  - retries were actually scheduled                      -> the test exercised the retry path
  - exactly one task.completed event per task            -> retries did not duplicate results
  - every result is readable via GET /v1/tasks/{id}/result

Usage (from the repo root, with `docker compose --profile app up -d` running and Ollama up):
  python bench/chaos/llm_outage.py --tasks 8 --outage 45

Standard library only.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "bench" / "e2e" / "fixtures"
TERMINAL = ("completed", "dead_lettered", "failed")


def sh(args: list[str], check: bool = True) -> str:
    res = subprocess.run(args, cwd=ROOT, capture_output=True, text=True)
    if check and res.returncode != 0:
        sys.exit(f"command failed: {' '.join(args)}\n{res.stderr}")
    return res.stdout.strip()


def sql(query: str) -> list[list[str]]:
    out = sh(["docker", "compose", "exec", "-T", "postgres",
              "psql", "-U", "nexus", "-d", "nexus", "-At", "-F", "|", "-c", query])
    return [line.split("|") for line in out.splitlines() if line]


def api(method: str, url: str, token: str | None = None, body: bytes | None = None,
        content_type: str = "application/json", headers: dict | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(url, data=body, method=method)
    req.add_header("Content-Type", content_type)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, {"detail": e.read().decode()}


def must(result: tuple[int, dict], what: str) -> dict:
    code, body = result
    if code >= 400:
        sys.exit(f"{what} -> {code}: {body}")
    return body


def multipart(filename: str, data: bytes, ctype: str) -> tuple[bytes, str]:
    boundary = uuid.uuid4().hex
    body = (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n"
        f"Content-Type: {ctype}\r\n\r\n"
    ).encode() + data + f"\r\n--{boundary}--\r\n".encode()
    return body, f"multipart/form-data; boundary={boundary}"


def status_counts(ids_sql: str) -> dict[str, int]:
    rows = sql(f"SELECT status, count(*) FROM tasks WHERE id = ANY({ids_sql}) GROUP BY status")
    return {s: int(n) for s, n in rows}


def proxy(action: str) -> None:
    args = ["docker", "compose", "--profile", "app", action]
    if action == "stop":
        args += ["-t", "0"]
    sh([*args, "llm-proxy"])


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--tasks", type=int, default=8)
    ap.add_argument("--outage", type=int, default=45, help="seconds the LLM stays unreachable")
    ap.add_argument("--timeout", type=int, default=900)
    args = ap.parse_args()
    base = args.api
    questions = [q for q in json.loads((FIXTURES / "questions.json").read_text()) if not q.get("unanswerable")]
    if args.tasks > len(questions):
        sys.exit(f"--tasks must be <= {len(questions)} (distinct questions, so the result cache can't help)")

    print("[1/6] creating user, uploading the handbook, warm-up task")
    proxy("start")
    email = f"outage-{uuid.uuid4().hex[:8]}@nexus.dev"
    must(api("POST", f"{base}/v1/auth/register",
             body=json.dumps({"email": email, "password": "outage-pass-123"}).encode()), "register")
    token = must(api("POST", f"{base}/v1/auth/token", body=f"username={email}&password=outage-pass-123".encode(),
                     content_type="application/x-www-form-urlencoded"), "login")["access_token"]
    doc_bytes = (FIXTURES / "orion_handbook.md").read_bytes() + f"\n<!-- run {uuid.uuid4()} -->\n".encode()
    body, ctype = multipart("orion_handbook.md", doc_bytes, "text/markdown")
    doc = must(api("POST", f"{base}/v1/documents", token, body, ctype), "upload")

    def submit(question: str) -> tuple[int, dict]:
        payload = {"document_id": doc["id"], "type": "qa", "params": {"question": question}}
        return api("POST", f"{base}/v1/tasks", token, json.dumps(payload).encode(),
                   headers={"Idempotency-Key": uuid.uuid4().hex})

    warm = must(submit("What is this handbook about?"), "warm-up task")
    deadline = time.time() + args.timeout
    while (s := must(api("GET", f"{base}/v1/tasks/{warm['id']}", token), "poll"))["status"] not in TERMINAL:
        if time.time() > deadline:
            sys.exit("warm-up timed out; is Ollama running and the ai-worker healthy?")
        time.sleep(1)
    if s["status"] != "completed":
        sys.exit(f"warm-up task {s['status']}: {s.get('error')}")

    print(f"[2/6] LLM outage: stopping llm-proxy for {args.outage}s")
    proxy("stop")
    t_down = time.time()

    print(f"[3/6] submitting {args.tasks} Q&A tasks during the outage")
    codes, task_ids = [], []
    for q in questions[: args.tasks]:
        code, t = submit(q["question"])
        codes.append(code)
        if code == 202:
            task_ids.append(t["id"])
    if not task_ids:
        proxy("start")
        sys.exit(f"API rejected every submission during the outage: {codes}")
    ids_sql = "ARRAY[" + ",".join(f"'{i}'" for i in task_ids) + "]::uuid[]"
    keys_sql = "ARRAY[" + ",".join(f"'{i}'" for i in task_ids) + "]::text[]"

    print("[4/6] holding the outage")
    max_retrying = 0
    while time.time() - t_down < args.outage:
        counts = status_counts(ids_sql)
        max_retrying = max(max_retrying, counts.get("retrying", 0))
        print(f"      t+{time.time() - t_down:4.0f}s {str(counts):<70}", end="\r")
        time.sleep(1)
    print()
    proxy("start")
    t_up = time.time()

    print("[5/6] LLM restored, waiting for every task to finish")
    while True:
        counts = status_counts(ids_sql)
        max_retrying = max(max_retrying, counts.get("retrying", 0))
        print(f"      t+{time.time() - t_up:4.0f}s {str(counts):<70}", end="\r")
        if sum(counts.get(s, 0) for s in TERMINAL) == len(task_ids):
            break
        if time.time() > deadline:
            print()
            sys.exit(f"timed out: {counts}")
        time.sleep(1)
    print()

    print("[6/6] verifying invariants")
    counts = status_counts(ids_sql)
    completed_events, distinct = map(int, sql(
        f"SELECT count(*), count(DISTINCT key) FROM outbox_events "
        f"WHERE topic = 'nexus.tasks.completed' AND key = ANY({keys_sql})")[0])
    retries = int(sql(f"SELECT count(*) FROM outbox_events "
                      f"WHERE topic = 'nexus.tasks.retry' AND key = ANY({keys_sql})")[0][0])
    # AI-worker attempts per task = retry events + the final attempt. (tasks.attempts also counts the
    # extractor's pass, so it would overstate this by one.)
    per_task = dict(sql(f"SELECT key, count(*) FROM outbox_events "
                        f"WHERE topic = 'nexus.tasks.retry' AND key = ANY({keys_sql}) GROUP BY key"))
    attempts = [int(per_task.get(t, 0)) + 1 for t in task_ids]
    finish = sorted(float(r[0]) for r in sql(
        f"SELECT extract(epoch FROM updated_at) FROM tasks WHERE id = ANY({ids_sql}) AND status = 'completed'"))

    models: dict[str, int] = {}
    readable = 0
    for tid in task_ids:
        code, r = api("GET", f"{base}/v1/tasks/{tid}/result", token)
        if code == 200:
            readable += 1
            label = r.get("model") or "unknown"
            if r.get("llm_fallback_used"):
                label += " (fallback)"
            models[label] = models.get(label, 0) + 1

    checks = {
        "api_accepted_all_during_outage": codes.count(202) == args.tasks,
        "all_tasks_completed": counts.get("completed", 0) == len(task_ids),
        "none_dead_lettered": counts.get("dead_lettered", 0) == 0,
        "retries_were_scheduled": retries > 0,
        "one_completion_event_per_task": completed_events == len(task_ids) and distinct == len(task_ids),
        "all_results_readable": readable == len(task_ids),
    }
    report = {
        "scenario": "LLM unreachable (llm-proxy stopped) while Q&A tasks are queued",
        "timestamp": datetime.now(UTC).isoformat(),
        "tasks": len(task_ids),
        "outage_seconds": round(t_up - t_down, 1),
        "submit_status_codes": sorted(set(codes)),
        "max_tasks_retrying_at_once": max_retrying,
        "retries_scheduled": retries,
        "attempts_per_task_max": max(attempts, default=0),
        "attempts_per_task_mean": round(sum(attempts) / len(attempts), 2) if attempts else 0,
        "seconds_to_first_completion_after_restore": round(finish[0] - t_up, 1) if finish else None,
        "seconds_to_drain_after_restore": round(finish[-1] - t_up, 1) if finish else None,
        "final_status": counts,
        "answered_by": models,
        "task_completed_events": completed_events,
        "checks": checks,
        "passed": all(checks.values()),
    }

    out_dir = ROOT / "bench" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"llm_outage_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    out.write_text(json.dumps(report, indent=2))

    print()
    width = max(len(k) for k in report)
    for k, v in report.items():
        if k != "checks":
            print(f"  {k:<{width}}  {v}")
    for k, ok in checks.items():
        print(f"  {'PASS' if ok else 'FAIL'}  {k}")
    print(f"\nreport written to {out.relative_to(ROOT)}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
