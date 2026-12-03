# Nexus

**A fault-tolerant, event-driven platform for AI document processing.**
Upload documents, submit tasks (summarise, Q&A, report), and get results from a pipeline of
Kafka-connected Go and Python workers that survives crashes, retries, duplicate requests and broker outages.

[![ci](https://github.com/Sangsty/nexus/actions/workflows/ci.yml/badge.svg)](./.github/workflows/ci.yml)

> **Status:** M1 complete (gateway, auth, uploads, idempotent submission, transactional outbox).
> M2 complete (Go extractor, effectively-once processing, verified by a chaos test that kills a worker mid-batch).
> M3 built (AI worker: local LLM via Ollama, Qdrant RAG with cited answers, summaries, reports).
> See [ROADMAP](docs/ROADMAP.md).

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

## Results

Benchmarks are produced by reproducible scripts in `bench/` (Milestone 6). Numbers appear here only once measured.

| Metric | Value | Conditions |
|---|---|---|
| Throughput (docs/min) | _pending M6_ | |
| p50 / p95 task latency | _pending M6_ | |
| Worker SIGKILLed mid-batch: tasks lost | **0 / 60** | 3 replicas, killed at 30/60 done, [report](bench/results/worker_crash_20261203_190202.json) |
| Worker SIGKILLed mid-batch: duplicate events emitted | **0** (60 tasks → exactly 60 `document.extracted`) | 7 redeliveries absorbed by the idempotency ledger |
| Recovery after worker kill | longest completion gap **5.4 s**; full batch done in 19.2 s | session timeout 10 s, 300 ms artificial delay per task |
| Duplicate tasks under retry storm | **0** (1 task from 10 concurrent requests) | unit test, SQLite |
| Events lost during broker outage | **0 / 5** | unit test, simulated outage |
| RAG answer accuracy / retrieval hit@1 / refusal on unanswerable | _run `bench/e2e/rag_eval.py`_ | llama3.2:3b + nomic-embed-text, laptop CPU |
| Q&A latency p50 / p95 (service time) | _run `bench/e2e/rag_eval.py`_ | Ryzen 5 5600H, no GPU |

## Quickstart

```bash
cp .env.example .env
ollama pull llama3.2:3b && ollama pull nomic-embed-text   # local models (https://ollama.com)
docker compose --profile app up -d --build   # Postgres, Kafka, SeaweedFS, Redis, Qdrant, gateway, relay, workers
# no Ollama? NEXUS_LLM_PROVIDER=fake docker compose --profile app up -d --build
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

## Development

```bash
cd services/gateway && pip install -e ".[dev]"
make test      # gateway: 33 tests, SQLite + in-memory fakes, ~5s
make test-ai   # AI worker: 53 tests, fake LLM + in-memory Qdrant (+ Postgres tests in CI)
make lint
make test-extractor   # Go: unit tests + race detector, in Docker (no local Go needed)
make chaos-worker     # kill a worker mid-batch, verify nothing lost or duplicated
make eval-rag         # RAG accuracy + latency on the real stack (needs Ollama)
```

## Repository layout

```
services/gateway/   FastAPI gateway + outbox relay (Python)
services/extractor/ Go extraction worker (consumer group, effectively-once)
services/ai-worker/ Embeddings -> Qdrant, RAG Q&A, summaries, reports (Python, Ollama)
web/                React + TypeScript dashboard      (M5)
infra/              Kafka topics, k8s manifests, Terraform
bench/              Load + chaos test scripts and results
docs/               Architecture, ADRs, roadmap
```

## Tech stack

Python (FastAPI, SQLAlchemy 2 async, Alembic, asyncio) · Go · Ollama (llama3.2, nomic-embed-text) · Kafka (KRaft) · PostgreSQL · Redis · Qdrant ·
S3 (SeaweedFS locally) · React + TypeScript · Docker · Kubernetes · Terraform · Prometheus · Grafana · OpenTelemetry
