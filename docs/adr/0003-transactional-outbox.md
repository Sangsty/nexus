# ADR-0003: Transactional outbox for publishing events

**Status:** Accepted · **Date:** 2026-12-03

## Context
Submitting a task must (a) persist the task and (b) publish `task.submitted`. Doing both directly is a
dual write: if the DB commit succeeds and the Kafka send fails (or the process dies between them), the
task exists but no worker ever sees it. Reversing the order risks workers processing a task that doesn't exist.

## Decision
Write the event to an `outbox_events` table in the **same transaction** as the task. A separate relay
process polls unpublished rows (`FOR UPDATE SKIP LOCKED`), publishes with an idempotent producer
(`acks=all`), then marks them published. On a publish failure the relay stops the batch to preserve order.

## Consequences
- At-least-once: a relay crash after send but before commit re-sends → consumers dedupe on `event_id`.
- Added latency ≈ poll interval (500 ms). Acceptable for long-running AI tasks; CDC (Debezium) is the
  upgrade path if it isn't.
- The API no longer depends on Kafka availability: verified by `test_kafka_outage_loses_nothing_and_preserves_order`.
