#!/usr/bin/env python3
"""End-to-end RAG evaluation through the public API, on the real stack.

Uploads a fixture handbook, runs one summary and a set of Q&A tasks with known answers, then
measures answer accuracy, retrieval hit rate, refusal on an unanswerable question, latency and
LLM throughput. Writes a JSON report to bench/results/.

Usage (repo root, stack running with Ollama):
  python bench/e2e/rag_eval.py

Standard library only. On CPU expect roughly 15-40 s per task; the whole run takes a few minutes.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().parent / "fixtures"
TERMINAL = {"completed", "dead_lettered", "failed"}


def api(method: str, url: str, token: str | None = None, body: bytes | None = None,
        content_type: str = "application/json", headers: dict | None = None) -> dict:
    req = urllib.request.Request(url, data=body, method=method)
    req.add_header("Content-Type", content_type)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        sys.exit(f"{method} {url} -> {e.code}: {e.read().decode()}")


def multipart(filename: str, data: bytes, ctype: str) -> tuple[bytes, str]:
    b = uuid.uuid4().hex
    head = (f'--{b}\r\nContent-Disposition: form-data; name="file"; filename="{filename}"\r\n'
            f"Content-Type: {ctype}\r\n\r\n").encode()
    return head + data + f"\r\n--{b}--\r\n".encode(), f"multipart/form-data; boundary={b}"


def ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, round(p / 100 * (len(s) - 1)))]


def wait_all(base: str, token: str, ids: list[str], timeout: int) -> dict[str, dict]:
    deadline, done = time.time() + timeout, {}
    while len(done) < len(ids):
        if time.time() > deadline:
            sys.exit(f"timed out; finished {len(done)}/{len(ids)}. Check `docker compose logs ai-worker`.")
        for i in ids:
            if i not in done:
                t = api("GET", f"{base}/v1/tasks/{i}", token)
                if t["status"] in TERMINAL:
                    done[i] = t
        print(f"      {len(done)}/{len(ids)} finished", end="\r")
        time.sleep(2)
    print()
    return done


def matches(answer: str, expect: list[str], require_all: bool) -> bool:
    a = answer.lower()
    hits = [e.lower() in a for e in expect]
    return all(hits) if require_all else any(hits)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--timeout", type=int, default=1800)
    ap.add_argument("--no-cache-phase", action="store_true", help="skip re-asking every question to measure the cache")
    args = ap.parse_args()
    base = args.api

    questions = json.loads((FIXTURES / "questions.json").read_text())
    doc_bytes = (FIXTURES / "orion_handbook.md").read_bytes()

    print("[1/5] creating user and uploading the fixture handbook")
    email = f"eval-{uuid.uuid4().hex[:8]}@nexus.dev"
    api("POST", f"{base}/v1/auth/register", body=json.dumps({"email": email, "password": "eval-pass-123"}).encode())
    token = api("POST", f"{base}/v1/auth/token", body=f"username={email}&password=eval-pass-123".encode(),
                content_type="application/x-www-form-urlencoded")["access_token"]
    body, ctype = multipart("orion_handbook.md", doc_bytes, "text/markdown")
    doc = api("POST", f"{base}/v1/documents", token, body, ctype)

    def submit(task_type: str, params: dict | None = None) -> str:
        payload = {"document_id": doc["id"], "type": task_type, "params": params or {}}
        return api("POST", f"{base}/v1/tasks", token, json.dumps(payload).encode(),
                   headers={"Idempotency-Key": uuid.uuid4().hex})["id"]

    print("[2/5] summary task (cold: builds the vector index)")
    summary_id = submit("summarize")
    summary_task = wait_all(base, token, [summary_id], args.timeout)[summary_id]
    if summary_task["status"] != "completed":
        sys.exit(f"summary task {summary_task['status']}: {summary_task.get('error')}")
    summary = api("GET", f"{base}/v1/tasks/{summary_id}/result", token)

    print(f"[3/5] {len(questions)} Q&A tasks (warm: index reused)")
    qa_ids = [submit("qa", {"question": q["question"]}) for q in questions]
    tasks = wait_all(base, token, qa_ids, args.timeout)

    print("[4/5] scoring")
    rows, e2e, service, tps = [], [], [], []
    for q, tid in zip(questions, qa_ids, strict=True):
        t = tasks[tid]
        row = {"question": q["question"], "status": t["status"]}
        if t["status"] != "completed":
            row["error"] = t.get("error")
            rows.append(row)
            continue
        r = api("GET", f"{base}/v1/tasks/{tid}/result", token)
        sources = r.get("sources", [])
        unanswerable = q.get("unanswerable", False)
        exp, need_all = q["expect"], q.get("all", False)
        row.update(
            answer=r["answer"],
            correct=matches(r["answer"], exp, need_all),
            unanswerable=unanswerable,
            hit_at_1=None if unanswerable else bool(sources) and matches(sources[0]["text"], exp, need_all),
            hit_at_k=None if unanswerable else any(matches(s["text"], exp, need_all) for s in sources),
            embedding_cached=r.get("embedding_cached"),
            timings_ms=r.get("timings_ms"),
            tokens_per_second=r.get("llm", {}).get("tokens_per_second"),
        )
        e2e.append(ts(t["updated_at"]) - ts(t["created_at"]))
        service.append(sum((r.get("timings_ms") or {}).values()) / 1000)
        if row["tokens_per_second"]:
            tps.append(row["tokens_per_second"])
        rows.append(row)

    answerable = [r for r in rows if r.get("unanswerable") is False]
    refusals = [r for r in rows if r.get("unanswerable") is True]
    completed = [r for r in rows if r["status"] == "completed"]

    def rate(items: list[dict], key: str) -> float:
        return round(sum(1 for r in items if r.get(key)) / len(items), 3) if items else 0.0

    report = {
        "scenario": "RAG eval on fixture handbook",
        "timestamp": datetime.now(UTC).isoformat(),
        "llm_model": summary.get("model"),
        "embed_model": summary.get("embed_model"),
        "questions": len(questions),
        "completed": len(completed),
        "answer_accuracy": rate(answerable, "correct"),
        "retrieval_hit_at_1": rate(answerable, "hit_at_1"),
        "retrieval_hit_at_k": rate(answerable, "hit_at_k"),
        "unanswerable_refused": rate(refusals, "correct"),
        "embedding_reused_on_qa": rate(completed, "embedding_cached"),
        "summary": {
            "strategy": summary.get("strategy"),
            "llm_calls": summary.get("llm", {}).get("calls"),
            "seconds_end_to_end": round(ts(summary_task["updated_at"]) - ts(summary_task["created_at"]), 1),
            "embed_ms_cold": summary.get("timings_ms", {}).get("embed"),
        },
        "qa_service_seconds_p50": round(pct(service, 50), 2),
        "qa_service_seconds_p95": round(pct(service, 95), 2),
        "qa_end_to_end_seconds_p50": round(pct(e2e, 50), 2),
        "qa_end_to_end_seconds_p95": round(pct(e2e, 95), 2),
        "llm_tokens_per_second_mean": round(statistics.mean(tps), 2) if tps else None,
        "rows": rows,
    }

    if not args.no_cache_phase:
        # Same questions again: served from the Redis result cache, no embedding or LLM call.
        print(f"[4b/5] re-asking {len(questions)} questions (cache phase)")
        again = [submit("qa", {"question": q["question"]}) for q in questions]
        warm = wait_all(base, token, again, args.timeout)
        hits, warm_e2e, same = 0, [], 0
        for tid, first in zip(again, qa_ids, strict=True):
            if warm[tid]["status"] != "completed":
                continue
            r = api("GET", f"{base}/v1/tasks/{tid}/result", token)
            hits += bool(r.get("cache_hit"))
            warm_e2e.append(ts(warm[tid]["updated_at"]) - ts(warm[tid]["created_at"]))
            if tasks[first]["status"] == "completed":
                same += r.get("answer") == api("GET", f"{base}/v1/tasks/{first}/result", token).get("answer")
        report["cache"] = {
            "hit_rate": round(hits / len(questions), 3),
            "identical_answers": same,
            "end_to_end_seconds_p50": round(pct(warm_e2e, 50), 2) if warm_e2e else None,
            "end_to_end_seconds_p95": round(pct(warm_e2e, 95), 2) if warm_e2e else None,
        }

    out_dir = ROOT / "bench" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"rag_eval_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    out.write_text(json.dumps(report, indent=2))

    print("[5/5] results\n")
    for r in rows:
        mark = "OK " if r.get("correct") else "MISS"
        print(f"  {mark} {r['question'][:60]:<60} -> {str(r.get('answer', r.get('error')))[:70]!r}")
    print()
    for k, v in report.items():
        if k not in ("rows", "summary", "cache"):
            print(f"  {k:<30} {v}")
    print(f"  {'summary':<30} {report['summary']}")
    if "cache" in report:
        print(f"  {'cache':<30} {report['cache']}")
    print(f"\nreport written to {out.relative_to(ROOT)}")
    print("note: queued Q&A tasks wait behind each other on one CPU, so end-to-end > service time.")
    return 0 if len(completed) == len(questions) else 1


if __name__ == "__main__":
    sys.exit(main())
