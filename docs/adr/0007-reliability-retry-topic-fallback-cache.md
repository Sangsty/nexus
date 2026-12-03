# ADR-0007: Reliability: retry topic, LLM fallback, result cache, rate limits, graceful shutdown

**Status:** Accepted · **Date:** 2026-12-03

## Context
After M3 the AI worker retried transient failures *in place*: it slept with backoff while holding the
partition. One task stuck on a slow or down model blocked every task behind it (head-of-line blocking),
and a deploy that killed the worker mid-task left the group in `Stable` until the session timed out.
The LLM is the least reliable dependency we have (one CPU, a 3B model, ~13 s per answer), so its
failures have to be absorbed without losing or duplicating tasks and without the API noticing.

## Decision
1. **Retry topic instead of in-place sleeps.** A transient failure writes a `task.retry` envelope
   (`attempt`, `not_before`, `last_error`, the original event) to `nexus.tasks.retry` **through the
   outbox, in the same transaction** that claims the event in the ledger and sets the task to
   `retrying`. The main consumer commits and moves on. A separate consumer group
   (`nexus-ai-worker-retry`) waits until `not_before` and runs the attempt again. Retries keep the
   effectively-once guarantee from ADR-0005: the retry event is itself ledgered.
2. **Equal-jitter exponential backoff**, base 5 s, cap 60 s, 6 attempts:
   `delay = step/2 + uniform(0, step/2)`, `step = min(60, 5·2^(n-1))`. Equal jitter (not full jitter)
   guarantees a floor, so the retry budget is at least 67.5 s: enough to ride out a model restart.
   Exhausted retries go to the DLQ with the full error history.
3. **Circuit breaker + fallback model.** `FallbackLLM` wraps `llama3.2:3b` with a breaker
   (3 consecutive failures open it for 60 s, then one half-open probe). While it is open, generation
   goes straight to `qwen2.5:1.5b` instead of waiting on timeouts. Permanent errors (HTTP 400) are not
   retried on the fallback. Results record `model` and `llm_fallback_used`, so degraded answers are
   visible to clients and to the eval, never silent.
4. **Redis result cache.** Key = sha256 of task type, document, LLM model, embedding model,
   `PROMPT_VERSION` and normalised params (case and whitespace folded). Changing any of them is a
   miss, so a prompt change never serves stale answers. A hit still goes through the ledger and the
   `task.completed` outbox, so downstream consumers see no difference. **Fallback answers are not
   cached**, so a degraded answer cannot outlive the outage. Redis errors fail open: the task runs
   uncached.
5. **Per-user rate limits in the gateway** (fixed window in Redis, `INCR` + `EXPIRE NX` in one
   `MULTI`): 60 task submissions and 20 uploads per minute. Over the limit: `429` with `Retry-After`
   and `X-RateLimit-*` headers. Fails open on Redis errors: the limiter protects capacity, it must not
   become an outage of its own.
6. **Graceful shutdown.** On SIGTERM the worker stops fetching, lets the in-flight task finish
   (90 s grace, `stop_grace_period: 2m` in compose), rewinds any record it had not started, and leaves
   the consumer group so partitions move immediately. A retry that is still waiting for `not_before`
   is rewound without a commit and resumes on the next worker.
7. **A reproducible LLM outage.** The worker reaches Ollama only through `llm-proxy` (socat, alias
   `ollama.internal`), so `docker compose stop llm-proxy` cuts embeddings and generation together,
   and `start` restores them. `bench/chaos/llm_outage.py` drives this.

## Consequences
- A failing task no longer delays healthy ones; the retry consumer absorbs the waiting.
- Worst case, a task waits ~2.5 min across retries before it is dead-lettered; that is acceptable for
  async document work and is visible as `retrying` in the API.
- Two more moving parts (Redis, the retry consumer group), both covered by tests with fakes, and
  Redis is optional by design: both users of it fail open.
- A fixed window allows bursts of up to 2x the limit across a window boundary; acceptable here, and a
  sliding log can replace it behind the same interface.
