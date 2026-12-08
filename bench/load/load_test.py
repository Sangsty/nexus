#!/usr/bin/env python3
"""Throughput and latency of the whole pipeline through the public API.

Uploads N distinct synthetic documents, submits one `summarize` task per document at a fixed
concurrency, waits for all of them and reports:

  * API latency under load: POST /v1/tasks p50 / p95 / p99 and error count
  * pipeline throughput: completed tasks per minute, from the first submit to the last completion
  * end-to-end latency per task (task `updated_at` - `created_at`, server clock): p50 / p95 / p99

Every document is unique, so the Redis result cache can never answer a task: this measures real
work (extract -> chunk -> embed -> index -> summarise), not cache hits.

Run it against the FAKE model so the numbers measure the system and not a laptop CPU's token rate:

  $env:NEXUS_LLM_PROVIDER="fake"; $env:NEXUS_RATE_LIMIT_ENABLED="false"
  docker compose --profile app up -d --build --scale extractor=3 --scale ai-worker=3
  python bench/load/load_test.py --tasks 300 --label "3 extractors, 3 ai-workers"

Rate limiting must be off for this test (one benchmark user would hit the 60/min limit by design;
the limiter has its own tests). Standard library only. Writes bench/results/load_<timestamp>.json.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TERMINAL = {"completed", "dead_lettered", "failed"}


def call(method: str, url: str, token: str | None = None, body: bytes | None = None,
         content_type: str = "application/json", headers: dict | None = None) -> tuple[int, dict, float]:
    """Returns (status, json, seconds). Never raises on HTTP errors, so the caller can count them."""
    req = urllib.request.Request(url, data=body, method=method)
    req.add_header("Content-Type", content_type)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            data = json.loads(r.read() or b"{}")
            return r.status, data, time.perf_counter() - t0
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            data = json.loads(raw or b"{}")
        except ValueError:
            data = {"detail": raw.decode(errors="replace")[:200]}
        return e.code, data, time.perf_counter() - t0
    except (urllib.error.URLError, TimeoutError) as e:
        return 0, {"detail": str(e)}, time.perf_counter() - t0


def multipart(filename: str, data: bytes) -> tuple[bytes, str]:
    b = uuid.uuid4().hex
    head = (f'--{b}\r\nContent-Disposition: form-data; name="file"; filename="{filename}"\r\n'
            "Content-Type: text/plain\r\n\r\n").encode()
    return head + data + f"\r\n--{b}--\r\n".encode(), f"multipart/form-data; boundary={b}"


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, round(p / 100 * (len(s) - 1)))]


def ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def make_doc(i: int, words: int) -> bytes:
    """Unique, deterministic text: ~`words` words of prose with the index woven in."""
    base = (f"Document {i} describes the Orion platform rollout plan. Section {i} covers on-call duties, "
            f"escalation paths, deployment windows and rollback procedures for service {i}. ")
    body = " ".join(f"Paragraph {j} of document {i} explains step {j} of the procedure in detail." for j in range(words // 12))
    return (base + body).encode()


def fail(msg: str) -> None:
    sys.exit(f"\nERROR: {msg}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--tasks", type=int, default=200, help="documents / tasks to run")
    ap.add_argument("--concurrency", type=int, default=16, help="parallel client requests")
    ap.add_argument("--words", type=int, default=600, help="approximate words per document")
    ap.add_argument("--timeout", type=int, default=900, help="seconds to wait for all tasks")
    ap.add_argument("--label", default="", help="free text recorded in the report, e.g. replica counts")
    args = ap.parse_args()
    base, n = args.api, args.tasks

    print("[1/4] creating user")
    email = f"load-{uuid.uuid4().hex[:8]}@nexus.dev"
    st, _, _ = call("POST", f"{base}/v1/auth/register", body=json.dumps({"email": email, "password": "load-pass-123"}).encode())
    if st != 201:
        fail(f"register -> {st}. Is the stack up? ({base})")
    st, tok, _ = call("POST", f"{base}/v1/auth/token", body=f"username={email}&password=load-pass-123".encode(),
                      content_type="application/x-www-form-urlencoded")
    token = tok["access_token"]

    print(f"[2/4] uploading {n} unique documents (~{args.words} words each)")

    def upload(i: int) -> tuple[int, str | None]:
        body, ctype = multipart(f"load-{i}.txt", make_doc(i, args.words))
        st, d, _ = call("POST", f"{base}/v1/documents", token, body, ctype)
        return st, d.get("id")

    with ThreadPoolExecutor(args.concurrency) as ex:
        uploads = list(ex.map(upload, range(n)))
    if any(st == 429 for st, _ in uploads):
        fail("got 429: restart the stack with NEXUS_RATE_LIMIT_ENABLED=false (see the docstring)")
    doc_ids = [d for st, d in uploads if st in (200, 201) and d]
    if len(doc_ids) < n:
        fail(f"only {len(doc_ids)}/{n} uploads succeeded (statuses: {sorted({st for st, _ in uploads})})")

    print(f"[3/4] submitting {n} tasks at concurrency {args.concurrency}")

    def submit(doc_id: str) -> tuple[int, str | None, float]:
        payload = json.dumps({"document_id": doc_id, "type": "summarize", "params": {}}).encode()
        st, d, secs = call("POST", f"{base}/v1/tasks", token, payload, headers={"Idempotency-Key": uuid.uuid4().hex})
        return st, d.get("id"), secs

    t_start = time.perf_counter()
    wall_start = time.time()
    with ThreadPoolExecutor(args.concurrency) as ex:
        subs = list(ex.map(submit, doc_ids))
    submit_secs = time.perf_counter() - t_start
    ok = [(tid, secs) for st, tid, secs in subs if st == 202 and tid]
    errors = len(subs) - len(ok)
    task_ids = {tid for tid, _ in ok}
    lat = [s * 1000 for _, s in ok]
    print(f"      {len(ok)} accepted in {submit_secs:.1f}s ({len(ok) / submit_secs:.0f} req/s), {errors} errors")

    print("[4/4] waiting for the pipeline to drain")
    deadline = time.time() + args.timeout
    done: dict[str, dict] = {}
    while len(done) < len(task_ids):
        if time.time() > deadline:
            fail(f"timed out with {len(done)}/{len(task_ids)} finished. Check `docker compose logs ai-worker extractor`.")
        offset = 0
        while True:
            st, page, _ = call("GET", f"{base}/v1/tasks?limit=100&offset={offset}", token)
            if st != 200:
                break
            for t in page["items"]:
                if t["id"] in task_ids and t["status"] in TERMINAL:
                    done[t["id"]] = t
            if len(page["items"]) < 100:
                break
            offset += 100
        print(f"      {len(done)}/{len(task_ids)} finished", end="\r")
        time.sleep(1.5)
    print()

    completed = [t for t in done.values() if t["status"] == "completed"]
    bad = [t for t in done.values() if t["status"] != "completed"]
    e2e = [ts(t["updated_at"]) - ts(t["created_at"]) for t in completed]
    first_created = min(ts(t["created_at"]) for t in done.values())
    last_done = max(ts(t["updated_at"]) for t in done.values())
    window = max(last_done - first_created, 1e-9)

    report = {
        "timestamp": datetime.now(UTC).isoformat(),
        "label": args.label,
        "params": {"tasks": n, "concurrency": args.concurrency, "words_per_doc": args.words},
        "submitted": len(ok),
        "submit_errors": errors,
        "completed": len(completed),
        "not_completed": [{"id": t["id"], "status": t["status"], "error": t.get("error")} for t in bad],
        "api_post_tasks_ms": {"p50": round(pct(lat, 50), 1), "p95": round(pct(lat, 95), 1),
                              "p99": round(pct(lat, 99), 1), "max": round(max(lat, default=0), 1)},
        "submit_rate_per_s": round(len(ok) / submit_secs, 1),
        "throughput_tasks_per_min": round(len(completed) / window * 60, 1),
        "drain_seconds": round(window, 1),
        "e2e_latency_s": {"p50": round(pct(e2e, 50), 2), "p95": round(pct(e2e, 95), 2),
                          "p99": round(pct(e2e, 99), 2), "mean": round(statistics.fmean(e2e), 2) if e2e else 0},
        "started_at": datetime.fromtimestamp(wall_start, UTC).isoformat(),
    }
    out = ROOT / "bench" / "results" / f"load_{datetime.now(UTC):%Y%m%d_%H%M%S}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2))

    print("\n==== RESULT ====")
    print(f"label                   {args.label or '-'}")
    print(f"completed               {len(completed)}/{n}  (failed/dead-lettered: {len(bad)})")
    print(f"throughput              {report['throughput_tasks_per_min']} tasks/min  (drained in {report['drain_seconds']} s)")
    print(f"POST /v1/tasks          p50 {report['api_post_tasks_ms']['p50']} ms  p95 {report['api_post_tasks_ms']['p95']} ms  "
          f"p99 {report['api_post_tasks_ms']['p99']} ms  @ {report['submit_rate_per_s']} req/s")
    print(f"end-to-end per task     p50 {report['e2e_latency_s']['p50']} s  p95 {report['e2e_latency_s']['p95']} s  "
          f"p99 {report['e2e_latency_s']['p99']} s")
    print(f"report                  {out.relative_to(ROOT)}")
    return 0 if not bad and not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
