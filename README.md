# Nexus

**A fault-tolerant, event-driven platform for AI document processing.**
Upload documents, submit tasks (summarise, Q&A, report), and get results from a pipeline of
Kafka-connected Go and Python workers that survives crashes, retries, duplicate requests and broker outages.

[![ci](https://github.com/Sangsty/nexus/actions/workflows/ci.yml/badge.svg)](./.github/workflows/ci.yml)

> **Status:** M1 complete (gateway, auth, uploads, idempotent submission, transactional outbox).
> M2 complete (Go extractor, effectively-once processing, verified by a chaos test that kills a worker mid-batch).
> M3 complete (AI worker: local LLM via Ollama, Qdrant RAG with cited answers; 12/12 on the eval set).
> M4 complete (retry topic, circuit breaker + fallback model, Redis cache, rate limiting; LLM outage test: 0 lost).
> M5 complete (React + TypeScript dashboard with live status over SSE, resumable with `Last-Event-ID`).
> See [ROADMAP](docs/ROADMAP.md).

## Dashboard

![Nexus dashboard](docs/img/dashboard.png)

Register, upload a document, submit a task and watch it move through the pipeline live. See
[services/dashboard/README.md](services/dashboard/README.md) and [ADR-0008](docs/adr/0008-dashboard-sse-live-status.md).

## Architecture

```mermaid
flowchart LR
    UI[React dashboard] -->|REST + SSE| GW[FastAPI gateway]
    GW -->|tx: task + outbox row| PG[(PostgreSQL)]
    GW -->|original file| S3[(S3 / SeaweedFS)]
    RELAY[Outbox relay] -->|poll SKIP LOCKED| PG
    RELAY -->|task.submitted| K{{Kafka}}
    K --> GO[Go extractor<br/>text + chunks]
    GO -->|document.extracted| K
    K --> AI[Python AI worker<br/>embed + RAG]
    AI <--> Q[(Qdrant)]
    AI <--> R[(Redis cache)]
    AI -->|report| S3
    K -.->|after N retries| DLQ[[DLQ]]
```

Full design: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) · Decisions: [docs/adr/](docs/adr/)

## Engineering highlights (implemented so far)

| Problem | Solution | Proven by |
|---|---|---|
| Writing to DB *and* Kafka can half-fail (dual write) | **Transactional outbox** + separate relay process | `test_kafka_outage_loses_nothing_and_preserves_order` |
| Client retries create duplicate work | **Idempotency-Key** header, DB unique constraint as the arbiter, request-hash check | `test_concurrent_duplicate_submissions_create_one_task` (10 concurrent identical requests → 1 task) |
| Kafka outage takes down the API | Kafka is never on the request path; API returns `202` and events drain on recovery | same outage test: API keeps returning 202 |
| Duplicate storage of identical uploads | Content-addressed (SHA-256) dedupe per user | `test_same_bytes_deduplicated` |
| Multi-tenant data leaks | Ownership checks return 404 (not 403) so IDs aren't enumerable | `test_users_cannot_see_each_others_documents` |
| Fake file types | Magic-byte validation, bounded reads (no memory blowup) | `test_fake_pdf_rejected` |
| Kafka redelivers after a worker crash | Manual offset commits **after** a Postgres transaction that records `(consumer, event_id)` with the side effects | `bench/chaos/worker_crash.py` (SIGKILL mid-batch) |
| Two workers race on the same event during a rebalance | Primary key on the idempotency ledger picks one winner | `TestConcurrentCompletesApplyOnce` (10 racing commits on real Postgres → 1) |
| One corrupt PDF crash-loops a worker | Parser panics recovered; errors classified permanent → DLQ, transient → jittered backoff | `TestGarbageDoesNotPanic`, `TestPermanentErrorsSkipRetries` |
| LLM answers that can't be checked | RAG answers cite passages `[n]` and return them; "The document does not say." when the context lacks it | `bench/e2e/rag_eval.py` (accuracy, hit@k, refusal) |
| Re-embedding the same document for every task | Deterministic Qdrant point IDs (`uuid5(doc, chunk)`) + index-once check | `test_second_task_on_same_document_reuses_embeddings` |
| One tenant retrieving another's chunks | Every vector search filters on `owner_id` **and** `document_id` | `test_tenant_isolation_in_vector_search` |
| Model server down or slow | Timeouts/5xx/429 retried with jitter, 400 dead-lettered; CI runs a deterministic fake model | `test_ollama_error_classification`, `test_retries_exhausted_dead_letters` |
| A slow retry blocks every task behind it | Retries go to `nexus.tasks.retry` via the outbox (same tx as the ledger); a separate consumer group waits on `not_before`; equal-jitter backoff guarantees a ≥67.5 s budget | `test_transient_failure_schedules_a_retry_instead_of_blocking`, `bench/chaos/llm_outage.py` |
| Primary model keeps timing out | Circuit breaker (3 failures → open 60 s → half-open probe) routes to a smaller fallback model; results record `model` + `llm_fallback_used`; fallback answers never cached | `test_open_circuit_skips_the_primary_entirely`, `test_fallback_answers_are_recorded_and_never_cached` |
| Same question costs 13 s of CPU every time | Redis result cache keyed on type, doc, both models, prompt version, normalised params; still emits `task.completed`; fails open | `test_repeated_question_is_served_from_cache`, `test_redis_outage_fails_open` |
| One client floods the LLM queue | Per-user fixed-window limits in Redis (60 tasks, 20 uploads / min), `429` + `Retry-After`, fail-open | `test_task_submissions_over_the_limit_get_429`, `test_limits_are_per_user` |
| Deploys kill tasks mid-flight | SIGTERM: stop fetching, finish the in-flight task, rewind unstarted records, LeaveGroup | `test_shutdown_during_retry_wait_rewinds_without_commit` |
| Browser must show live progress, but workers write status straight to Postgres | SSE endpoint polls an indexed `updated_at` cursor; event `id` = `updated_at`; client resumes with `Last-Event-ID`; fetch-based client keeps the JWT out of the URL | `test_stream.py` (8 tests), headless-browser run: kill gateway → "Reconnecting…" → restart → change made while offline delivered |
| A dead connection raises no error and the UI freezes | Client idle watchdog aborts a stream silent for 35 s (2 missed heartbeats) and reconnects with backoff | `idle watchdog` tests in `sse.test.ts` |
| Open SSE streams block graceful shutdown | `--timeout-graceful-shutdown 5` (reproduced: process alive after 10 s without it) | ADR-0008 |

## Results

Benchmarks are produced by reproducible scripts in `bench/` (Milestone 6). Numbers appear here only once measured.

| Metric | Value | Conditions |
|---|---|---|
| Pipeline throughput | **2,258 tasks/min** at 6 extractors + 6 AI workers (941 → 2,149 → 2,258 at 1 / 3 / 6 replicas) | 600 unique documents per run, 0 failed, fake model so the system is measured, not CPU inference; Ryzen 5 5600H laptop running the whole stack in Docker; `bench/load/load_test.py` |
| End-to-end task latency p50 / p95 | **3.4 s / 4.2 s** at 6+6 (16.2 s / 29.0 s at 1+1) | all 600 tasks submitted in ~13 s, so this includes queue wait under burst |
| API under load: `POST /v1/tasks` p50 / p95 / p99 | **224–345 ms / 318–469 ms / 366–598 ms** | 16 concurrent clients, 47–67 req/s, one gateway process, 0 errors |
| Worker SIGKILLed mid-batch: tasks lost | **0 / 60** | 3 replicas, killed at 30/60 done, [report](bench/results/worker_crash_20261203_190202.json) |
| Worker SIGKILLed mid-batch: duplicate events emitted | **0** (60 tasks → exactly 60 `document.extracted`) | 7 redeliveries absorbed by the idempotency ledger |
| Recovery after worker kill | longest completion gap **5.4 s**; full batch done in 19.2 s | session timeout 10 s, 300 ms artificial delay per task |
| Duplicate tasks under retry storm | **0** (1 task from 10 concurrent requests) | unit test, SQLite |
| Events lost during broker outage | **0 / 5** | unit test, simulated outage |
| RAG answer accuracy | **12 / 12** (100%), up from 27% after prompt + output validation | 11 answerable + 1 unanswerable question on a fixture handbook, keyword-scored, [report](bench/results/rag_eval_20261203_202418.json) |
| Retrieval hit@1 / hit@4 | **82% / 100%** | nomic-embed-text, ~200-word chunks, owner+document filter |
| Unanswerable question refused | **100%** ("The document does not say.") | no hallucinated answer |
| Q&A service time p50 / p95 | **13.0 s / 14.4 s** | llama3.2:3b on a Ryzen 5 5600H laptop CPU, no GPU, ~13.8 tokens/s |
| Re-embedding on follow-up tasks | **0** (index reused on 100% of Q&A tasks) | deterministic Qdrant point IDs |
| LLM unreachable mid-batch: tasks lost / dead-lettered | **0 / 8 lost, 0 dead-lettered**, 8 / 8 completed, exactly 8 `task.completed` events | Ollama cut off for 47 s via `docker compose stop llm-proxy`; API kept returning `202`; [report](bench/results/llm_outage_20261203_213916.json) |
| Retries absorbed during the outage | **31** retries, ≤ 5 of 6 attempts used per task (mean 4.9) | equal-jitter backoff 5 s → 60 s |
| Recovery after LLM restored | first answer **32.6 s**, all 8 done in **190 s** | one CPU, ~13 s per answer, retries waiting on `not_before` |
| Repeated question (result cache) | **12 / 12 hits**, identical answers; end-to-end p50 **1.1 s** / p95 **5.0 s** vs 17.5 s model time per answer (p50) | same 12 questions re-asked, no embedding or LLM call; [report](bench/results/rag_eval_20261203_214334.json) |

### Scaling (what the numbers say)

| Extractors + AI workers | Throughput | End-to-end p50 / p95 |
|---|---|---|
| 1 + 1 | 941 tasks/min | 16.2 s / 29.0 s |
| 3 + 3 | 2,149 tasks/min (2.3x) | 5.8 s / 7.4 s |
| 6 + 6 | 2,258 tasks/min (2.4x) | 3.4 s / 4.2 s |

Throughput scales ~2.3x from 1 to 3 replicas, then flattens: at 6+6 the pipeline drains within ~3 s of the last
submit, so it is keeping up with arrivals and the limit has moved to ingest (one gateway process and the load
generator share the same 12 CPU threads as 12 workers, Kafka, Postgres and Qdrant; submit rate fell from 67 to
47 req/s). Next lever: several gateway workers behind the same port, and running the generator off the box.
Partitions (6 per topic) cap useful consumers per stage at 6. With the real local LLM a task costs ~13 s of CPU
(see the RAG rows above), so real-model throughput is CPU-bound at a few tasks per minute per core; the fake
model is used here to measure the platform.

## Quickstart

```bash
cp .env.example .env
ollama pull llama3.2:3b && ollama pull nomic-embed-text   # local models (https://ollama.com)
docker compose --profile app up -d --build   # Postgres, Kafka, SeaweedFS, Redis, Qdrant, gateway, relay, workers
# no Ollama? NEXUS_LLM_PROVIDER=fake docker compose --profile app up -d --build
open http://localhost:3000        # dashboard (register, upload, submit, watch live)
open http://localhost:8000/docs   # OpenAPI UI
open http://localhost:8080        # Kafka UI
```

```bash
# register, log in, upload, submit
curl -s localhost:8000/v1/auth/register -H 'content-type: application/json' \
  -d '{"email":"me@example.com","password":"s3cure-pass"}'
TOKEN=$(curl -s localhost:8000/v1/auth/token -d 'username=me@example.com&password=s3cure-pass' | jq -r .access_token)
DOC=$(curl -s localhost:8000/v1/documents -H "Authorization: Bearer $TOKEN" -F file=@paper.pdf | jq -r .id)
curl -s localhost:8000/v1/tasks -H "Authorization: Bearer $TOKEN" -H 'Idempotency-Key: demo-1' \
  -H 'content-type: application/json' -d "{\"document_id\":\"$DOC\",\"type\":\"summarize\"}"
# poll GET /v1/tasks/{id} until "completed", then:
curl -s localhost:8000/v1/tasks/$TASK/result -H "Authorization: Bearer $TOKEN"
```

## Observability

```bash
docker compose --profile app --profile obs up -d   # adds Prometheus :9090, Grafana :3001, Kafka lag exporter
open http://localhost:3001                         # "Nexus pipeline" dashboard, no login (local only)
```

![Grafana](docs/img/grafana.png)

One dashboard answers "is the pipeline healthy right now": throughput, consumer lag per group and topic, outbox backlog
and age, `POST /v1/tasks` p50/p95/p99, tasks per status, time per task, event outcomes (duplicates absorbed, retries,
dead letters), cache hits, fallback and circuit-breaker state, and running replicas. Run the load test below with the
dashboard open and you can watch the lag rise and drain. Metrics come from the gateway (`/metrics`: request count and latency
by route template, tasks per status, outbox backlog), the Go extractor, the AI worker, and a Kafka exporter. Prometheus
discovers scaled replicas through DNS, so `--scale ...=N` needs no config change.

## Load test

```powershell
$env:NEXUS_LLM_PROVIDER="fake"; $env:NEXUS_RATE_LIMIT_ENABLED="false"
docker compose --profile app up -d --build --scale extractor=3 --scale ai-worker=3
python bench/load/load_test.py --tasks 300 --label "3 extractors, 3 ai-workers"
```

Uploads N unique documents (so the result cache can never answer), submits one summary task each, and reports
API latency under load, pipeline throughput and end-to-end latency. Uses the fake model so the numbers measure the
system, not a laptop CPU's token rate. Re-run with `--scale ...=1` and `=6` (6 = the partition count) to see scaling.

## Development

```bash
cd services/gateway && pip install -e ".[dev]"
make test      # gateway: 47 tests, SQLite + in-memory fakes, ~5s
make test-ai   # AI worker: 76 tests, fake LLM + in-memory Qdrant (+ Postgres tests in CI)
make lint
make test-dashboard   # React/TS: 38 tests (vitest) + type-check + production build
make dashboard-dev    # Vite dev server on :5173, proxies /api to the gateway
make test-extractor   # Go: unit tests + race detector, in Docker (no local Go needed)
make chaos-worker     # kill a worker mid-batch, verify nothing lost or duplicated
make eval-rag         # RAG accuracy + latency on the real stack (needs Ollama)
make load             # throughput + p95 through the API (fake model, rate limit off; see bench/load/)
```

## Repository layout

```
services/gateway/   FastAPI gateway + outbox relay (Python)
services/extractor/ Go extraction worker (consumer group, effectively-once)
services/ai-worker/ Embeddings -> Qdrant, RAG Q&A, summaries, reports (Python, Ollama)
services/dashboard/ React + TypeScript dashboard, SSE client, nginx image
infra/              Kafka topics, k8s manifests, Terraform
bench/              Load + chaos test scripts and results
docs/               Architecture, ADRs, roadmap
```

## Tech stack

Python (FastAPI, SQLAlchemy 2 async, Alembic, asyncio) · Go · Ollama (llama3.2, nomic-embed-text) · Kafka (KRaft) · PostgreSQL · Redis · Qdrant ·
S3 (SeaweedFS locally) · React + TypeScript · Docker · Kubernetes · Terraform · Prometheus · Grafana · OpenTelemetry
