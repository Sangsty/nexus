# AI worker (Python)

Consumes `nexus.documents.extracted`, indexes the document's chunks in Qdrant, runs the task with a
local LLM, stores the result in S3 and emits `task.completed` through the transactional outbox.

| Task | What it does | Result fields |
|---|---|---|
| `summarize` | 5-7 sentence summary; map-reduce over sampled chunks for long docs | `summary`, `strategy`, `chunks_used` |
| `qa` | Retrieve top-4 passages (owner + document filter), answer with `[n]` citations | `answer`, `sources[]` |
| `report` | Markdown: Overview / Key points / Risks and open questions | `report_markdown` |

Every result also has `model`, `embed_model`, `embedding_cached`, `cache_hit`, `llm_fallback_used`,
`timings_ms` and `llm` token usage.
Design: [ADR-0006](../../docs/adr/0006-ai-worker-local-llm-rag.md) (RAG, models),
[ADR-0007](../../docs/adr/0007-reliability-retry-topic-fallback-cache.md) (retries, fallback, cache, shutdown).

## Failure handling

| Failure | What happens |
|---|---|
| Model timeout / 5xx / 429 / connection refused | `task.retry` on `nexus.tasks.retry` (same tx as ledger + status `retrying`); retry group waits for `not_before`; equal-jitter backoff 5 s → 60 s, 6 attempts |
| Primary model fails 3x in a row | breaker opens for 60 s; generation uses `qwen2.5:1.5b`; result marked `llm_fallback_used` and not cached |
| HTTP 400, malformed event, unsupported type | DLQ immediately (`nexus.tasks.dlq`) |
| Retries exhausted | DLQ with the error history |
| Redis down | cache skipped, task runs normally |
| Postgres / S3 down | no commit, record rewound, retried after a pause |
| SIGTERM | finish the in-flight task (90 s grace), rewind the rest, leave the group |

## Layout

```
worker/providers.py   Ollama + fake embedder/LLM, error classification
worker/vectors.py     Qdrant: per-model collections, deterministic point IDs, tenant-filtered search
worker/pipeline.py    index-once, prompts, single-pass vs map-reduce, RAG
worker/processor.py   dedupe, retry topic + backoff, DLQ, cache lookup, atomic completion
worker/resilience.py  circuit breaker + fallback LLM
worker/cache.py       Redis result cache (fail-open), cache keys
worker/repo.py        Postgres (asyncpg): ledger + task + outbox in one transaction
worker/consumer.py    aiokafka loop, manual commits, rewind on infra failure / shutdown
worker/main.py        wiring: main + retry consumer groups, graceful shutdown
```

## Tests

```bash
pip install -e ".[dev]" && pytest -q        # fake LLM + in-memory Qdrant, no services needed
NEXUS_TEST_DATABASE_URL=postgresql://nexus:nexus@localhost:5432/nexus pytest -q   # + Postgres tests
```

## Configuration

| Variable | Default | |
|---|---|---|
| `NEXUS_LLM_PROVIDER` | `ollama` | `fake` runs without a model server |
| `NEXUS_OLLAMA_URL` | `http://localhost:11434` | compose: `http://ollama.internal:11434` (via `llm-proxy`) |
| `NEXUS_LLM_FALLBACK_MODEL` | `qwen2.5:1.5b` | empty disables the fallback |
| `NEXUS_LLM_PRIMARY_TIMEOUT_S` | `120` | give up on the primary after this |
| `NEXUS_LLM_BREAKER_FAILURES` / `_COOLDOWN_S` | `3` / `60` | |
| `NEXUS_REDIS_URL` | `redis://localhost:6379/0` | result cache |
| `NEXUS_CACHE_ENABLED` / `NEXUS_CACHE_TTL_S` | `true` / `86400` | |
| `NEXUS_SHUTDOWN_GRACE_S` | `90` | |
| `NEXUS_LLM_MODEL` / `NEXUS_EMBED_MODEL` | `llama3.2:3b` / `nomic-embed-text` | |
| `NEXUS_QA_TOP_K` | `4` | passages per answer |
| `NEXUS_SUMMARY_SINGLE_PASS_WORDS` | `1500` | above this, map-reduce |
| `NEXUS_SUMMARY_MAX_MAP_CHUNKS` | `6` | CPU budget for long documents |
| `NEXUS_AI_MAX_ATTEMPTS` | `6` | attempts before DLQ |
| `NEXUS_AI_BASE_BACKOFF_S` / `NEXUS_AI_MAX_BACKOFF_S` | `5` / `60` | equal jitter |
| `NEXUS_LLM_TIMEOUT_S` | `300` | |

Metrics on `:9101/metrics`: `ai_events_total{result}`, `ai_tasks_total{type}`, `ai_stage_seconds{stage}`,
`ai_llm_tokens_total{model,kind}`, `ai_embedding_cache_total{result}`, `ai_in_flight`,
`ai_result_cache_total{result}`, `ai_result_cache_errors_total`, `ai_llm_fallback_total{reason}`,
`ai_llm_circuit_open`.
