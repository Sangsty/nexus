# ADR-0005: Extractor worker: effectively-once processing on an at-least-once log

**Status:** Accepted · **Date:** 2026-12-03

## Context
Kafka delivers at-least-once. A worker can be killed after doing its work but before committing
its offset; a rebalance can move a partition mid-batch; the outbox relay can re-send. Every one of
these produces a duplicate delivery. Without care, a duplicate means a second `document.extracted`
event, which means embeddings and an LLM call twice: wasted money and duplicated results.

## Decision
1. **Language: Go.** Extraction is CPU- and IO-bound per document; goroutines give per-partition
   concurrency with a small, static, ~15 MB distroless image. Kafka client: `franz-go`
   (pure Go, no librdkafka/CGO, first-class manual commits and rebalance control).
2. **Manual offset commits, after side effects.** Auto-commit is off. A batch is processed, then only
   the records that were fully handled are committed. `BlockRebalanceOnPoll` stops a partition from
   being revoked halfway through a batch.
3. **Idempotency ledger in the same transaction.** `processed_events(consumer, event_id)` is
   inserted in the same Postgres transaction as the task-status update and the next event's outbox
   row. A redelivery hits the primary key → the transaction is a no-op. A cheap pre-check skips the
   expensive work on obvious redeliveries; the transactional insert is what guarantees correctness.
4. **Workers publish via the outbox too.** The extractor never produces to Kafka directly; it writes
   `document.extracted` to `outbox_events` and the existing relay publishes it. One publishing path,
   one set of guarantees, and the event can't exist without the state change that caused it.
5. **Idempotent external effects.** S3 keys are derived from the document ID
   (`extracted/{document_id}/chunks.jsonl`) and chunking is deterministic, so a redo overwrites
   identical bytes.
6. **Error classification.** Permanent errors (unsupported type, corrupt or text-less PDF, missing
   object, invalid UTF-8) go straight to the DLQ. Transient errors (network, 5xx) retry with
   exponential backoff and full jitter, then dead-letter after `EXTRACTOR_MAX_ATTEMPTS`. If even the
   DLQ write fails (database down), the record is retried and its offset is **not** committed.
7. **Hostile input.** The PDF library can panic on malformed files; panics are recovered and turned
   into permanent errors so one bad upload can't crash-loop a worker.

## Consequences
- Proven by `processor_test.go` (redelivery, 8 concurrent duplicate workers, DB outage mid-commit),
  `postgres_test.go` (10 concurrent commits on real Postgres → exactly one applies) and
  `bench/chaos/worker_crash.py` (SIGKILL a replica mid-batch).
- Partition count caps parallelism (6 partitions → at most 6 busy extractors).
- A slow message blocks its partition while retrying (head-of-line). Acceptable at this scale;
  M4 adds a delayed retry topic so retries stop blocking healthy messages.
- Metrics are exported in Prometheus text format by ~100 lines of code instead of the official
  client library, keeping the dependency tree small. Swap in `client_golang` if more metric types are needed.
