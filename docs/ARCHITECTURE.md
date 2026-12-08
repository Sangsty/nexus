# Architecture

## Goals

1. **No lost work.** A task accepted with `202` is eventually completed or explicitly dead-lettered.
2. **No duplicate work.** Retries (client, producer, consumer) never produce double results.
3. **Isolation of failure.** A slow LLM, crashed worker or Kafka outage degrades one stage, not the system.
4. **Horizontal scale per stage.** Extraction and AI stages scale independently via consumer groups.
5. **Observable.** Every task is traceable end to end; every stage exports latency and lag.

## Components

| Component | Language | Responsibility | Scales by |
|---|---|---|---|
| Gateway | Python / FastAPI | Auth, validation, uploads, task submission, status reads | Replicas behind LB (stateless) |
| Outbox relay | Python | Moves committed outbox rows to Kafka | Replicas (`FOR UPDATE SKIP LOCKED`) |
| Extractor | Go | Download from S3, extract text, chunk | Consumer group on `tasks.submitted` |
| AI worker | Python | Embed chunks → Qdrant; RAG answers; reports | Consumer group on `documents.extracted` |
| Dashboard | React + TS | Upload, submit, live status (SSE) | Static hosting |

## Data ownership

| Store | Holds | Why this store |
|---|---|---|
| PostgreSQL | users, documents, tasks, outbox, `processed_events` idempotency ledger | Transactions + constraints enforce idempotency and the outbox |
| S3 / SeaweedFS | `documents/…/original`, `extracted/{doc}/text.txt` + `chunks.jsonl`, reports | Large blobs don't belong in a DB |
| Qdrant | chunk embeddings + payload (document_id, owner_id, chunk_index, text), one collection per embedding model | ANN search with payload filtering per tenant |
| Redis | embedding/LLM response cache, rate-limit counters, SSE fan-out | Low-latency, TTL-based, loss-tolerant |

MongoDB was considered for document metadata and rejected: see [ADR-0002](adr/0002-postgres-jsonb-over-mongodb.md).

## Task lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: POST /v1/tasks (row + outbox in one tx)
    pending --> queued: relay publishes task.submitted
    queued --> extracting: Go extractor picks up
    extracting --> extracted: chunks in S3 + document.extracted (one tx)
    extracted --> embedding: AI worker picks up
    embedding --> generating: index built or reused
    generating --> completed: result in S3 + task.completed (one tx)
    extracted --> completed: Redis result-cache hit
    embedding --> retrying: transient error (task.retry + outbox, one tx)
    generating --> retrying: transient error (task.retry + outbox, one tx)
    retrying --> embedding: retry consumer, after not_before
    extracting --> dead_lettered: permanent error or retries exhausted
    embedding --> dead_lettered: permanent error or retries exhausted
    generating --> dead_lettered: permanent error or retries exhausted
```

## Submission sequence

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant P as PostgreSQL
    participant R as Outbox relay
    participant K as Kafka
    C->>G: POST /v1/tasks (Idempotency-Key: k)
    G->>P: SELECT task WHERE owner, key=k
    alt key seen, same body
        G-->>C: 200 existing task (Idempotent-Replayed)
    else new
        G->>P: BEGIN; INSERT task; INSERT outbox; COMMIT
        G-->>C: 202 Accepted, Location: /v1/tasks/{id}
    end
    loop every 500ms
        R->>P: SELECT unpublished FOR UPDATE SKIP LOCKED
        R->>K: produce(key=task_id, acks=all, idempotent)
        R->>P: mark published; task -> queued; COMMIT
    end
```

## Kafka topics

| Topic | Key | Partitions | Producer → Consumer |
|---|---|---|---|
| `nexus.tasks.submitted` | task_id | 6 | relay → extractor |
| `nexus.documents.extracted` | task_id | 6 | extractor (via outbox) → AI worker |
| `nexus.tasks.completed` | task_id | 6 | AI worker (via outbox); status reaches the UI via the SSE cursor on `tasks.updated_at` (ADR-0008) |
| `nexus.tasks.retry` | task_id | 3 | any worker → re-dispatcher (delayed) |
| `nexus.tasks.dlq` | task_id | 3 | any worker (via outbox): permanent error or max attempts |

Keying by `task_id` keeps every event of one task on one partition, so its stages are processed in order.

### Event envelope

```json
{
  "event_id": "uuid",            // consumers dedupe on this
  "event_type": "task.submitted",
  "schema_version": 1,
  "occurred_at": "2026-12-03T10:00:00Z",
  "data": { "task_id": "...", "document_id": "...", "s3_key": "...", "type": "summarize", "params": {} }
}
```

## Delivery semantics

Kafka gives **at-least-once**. Nexus achieves **effectively-once processing** by combining:

1. Outbox → no event lost between DB and Kafka (may be sent twice if relay crashes mid-batch).
2. Idempotent producer (`enable_idempotence`, `acks=all`) → no duplicates from producer retries.
3. Consumers commit offsets *after* processing, and record `(consumer, event_id)` in `processed_events`
   in the same transaction as their side effects → redelivered events are skipped. Workers emit their
   next event through the same outbox, so state change and event are atomic. See ADR-0005.
4. Deterministic output keys (`results/{task_id}.json`, Qdrant point id = `uuid5(document_id, chunk_index)`) →
   re-running a stage overwrites rather than duplicates.

## Failure scenarios (each gets a reproducible demo in `bench/chaos/`)

| Scenario | Expected behaviour |
|---|---|
| Worker killed mid-task | Offset not committed → partition rebalanced → another worker reprocesses; dedupe prevents double effects |
| Kafka down | API still returns 202; outbox grows; drains in order on recovery |
| Same task submitted twice | One task; second request replays the first response |
| LLM timeout / 5xx | Bounded retries with jittered backoff → fallback model → DLQ |
| 100 concurrent tasks | Consumer lag rises then drains; HPA adds workers |

## Live status path (M5)

```
worker --UPDATE tasks SET status=…, updated_at=now()--> Postgres
browser <--SSE (id = updated_at)-- nginx --/api--> gateway --poll updated_at >= cursor, 1 s--> Postgres
```

Reconnect: client sends `Last-Event-ID`; the gateway resumes from that cursor (boundary row may repeat; client upsert is
idempotent). Heartbeat every 15 s; client idle watchdog at 35 s. Details and trade-offs: ADR-0008.

## Observability (M6)

```
gateway /metrics ──────┐
extractor :9100 ───────┤
ai-worker :9101 ───────┼──> Prometheus (5 s scrape, DNS discovery for replicas) ──> Grafana
kafka-exporter :9308 ──┘        (consumer-group lag)
```

Gateway HTTP metrics use the route *template* as the label (`/v1/tasks/{task_id}`), so label cardinality stays bounded, and
are collected by a pure ASGI middleware because `BaseHTTPMiddleware` would buffer the SSE stream. Database-derived gauges
(tasks per status, outbox backlog and oldest age) are refreshed by a background task every 5 s, not on each scrape.
Consumer lag is the signal the Kubernetes milestone autoscales on.
