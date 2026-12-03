# ADR-0001: Kafka for task distribution

**Status:** Accepted · **Date:** 2026-12-03

## Context
Tasks pass through several stages (extract → embed → generate) with very different costs. We need
buffering, independent scaling per stage, replay after failures, and visibility into backlog.

## Options
- **Celery + Redis/RabbitMQ:** simple, but queues are opaque, no replay, harder to show consumer lag.
- **RabbitMQ:** good per-message acks and delays; no log retention/replay; less aligned with event-driven design.
- **Kafka:** durable log, consumer groups, partition-keyed ordering, replay, lag as a first-class metric.

## Decision
Kafka (KRaft mode, no ZooKeeper). Topics keyed by `task_id`; one topic per stage boundary; explicit
retry and DLQ topics.

## Consequences
- Need to build retry-with-delay ourselves (Kafka has no per-message delay): retry topic + re-dispatcher.
- Parallelism per stage is capped by partition count (6 to start).
- Consumer lag drives autoscaling (KEDA) in M6.
