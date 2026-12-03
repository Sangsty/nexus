# ADR-0002: PostgreSQL JSONB instead of MongoDB for document metadata

**Status:** Accepted · **Date:** 2026-12-03

## Context
The original plan used MongoDB for "flexible document metadata" alongside PostgreSQL.

## Decision
Use PostgreSQL only; flexible fields go in `JSONB` columns (e.g. `tasks.params`, extraction metadata).

## Rationale
- Task state, the outbox and the idempotency ledger must change **atomically** with metadata. Two databases
  would reintroduce the dual-write problem the outbox exists to solve.
- JSONB supports indexing (GIN) and querying semi-structured data well at this scale.
- One fewer stateful service to run, back up, secure and monitor.

## Consequences
If a genuinely document-shaped, high-write workload appears (e.g. per-page extraction artefacts at large
scale), revisit. Interview framing: *"I removed a database because it added a consistency problem without
adding a capability."*
