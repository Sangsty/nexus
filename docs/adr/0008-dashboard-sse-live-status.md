# ADR-0008: Dashboard live status via SSE over a polled `updated_at` cursor

Status: accepted (M5)

## Context

The dashboard must show a task moving through `queued → extracting → embedding → generating → completed`
(including `retrying`, `failed`, `dead_lettered`) without the user refreshing. Status is written by
workers (Go and Python) directly in Postgres, not by the gateway, so the gateway never "sees" a change happen.

## Decision

1. **Server-Sent Events, not WebSocket or client polling.** Updates flow one way (server → browser); SSE is plain
   HTTP, passes proxies, has built-in resume semantics and needs no extra infrastructure.
2. **The gateway polls Postgres on `tasks.updated_at >= cursor` every second.** Workers set `updated_at = now()` on every
   state change, so one indexed range query finds all changes. No LISTEN/NOTIFY and no second Kafka consumer in the
   gateway: the database is already the source of truth, and polling cannot lose an event across a reconnect.
3. **The event `id` is the row's `updated_at`.** On reconnect the client sends `Last-Event-ID` (or `?since=`) and the server
   resumes from there. A `seen` map of `(task_id, updated_at)` suppresses duplicates within a stream. Resuming at the
   exact last id replays the boundary row once; this is deliberate (`>=`, not `>`, so rows sharing a timestamp are never
   skipped) and harmless because the client's `upsertTask` is idempotent and ignores stale `updated_at`.
4. **A new DB session per poll**, closed before sleeping, and the route closes the auth session before streaming, so an
   idle stream holds no pool connection.
5. **Heartbeat `: ping` every 15 s and `retry: 3000`.** Keeps proxies from closing idle streams and tells the client how
   fast to reconnect.
6. **fetch()-based SSE client, not `EventSource`.** `EventSource` cannot send an `Authorization` header, which would put the
   JWT in the URL (logs, history, proxies). The client parses `text/event-stream` itself and implements the reconnect
   rules: resend `Last-Event-ID`, honour `retry:`, exponential backoff 1 s → 15 s, stop on 401.
7. **Idle watchdog (35 s, ≈2 missed heartbeats).** A dead connection (sleeping laptop, dropped NAT state, proxy that holds the
   socket open after the upstream died) raises no error. The client aborts a connection that has produced no bytes and
   reconnects. Found by testing: the Vite dev proxy kept a stream open for seconds after the gateway was killed.
8. **nginx in the dashboard container** proxies `/api` with `proxy_buffering off` and `proxy_read_timeout 3600s`; without
   them SSE is buffered and arrives in bursts.
9. **Gateway runs `uvicorn --timeout-graceful-shutdown 5`.** Reproduced: an open SSE stream kept uvicorn alive indefinitely
   after SIGTERM (still running after 10 s), so a rolling deploy would hang until SIGKILL.
10. **JWT in `sessionStorage`.** Survives a reload, dies with the tab, never sent cross-site. Still readable by XSS; an
    `httpOnly` cookie plus CSRF protection is the next step and is out of scope for M5.
11. **Idempotency-Key per logical submission in the UI**: reused when a request is retried after a failure, rotated after
    success, so a double-click or flaky network can never create two tasks.

## Consequences

- Latency to the UI is ≤ poll interval (1 s) plus worker time. Acceptable for tasks that take seconds to minutes.
- Cost is one cheap indexed query per open stream per second. Beyond a few thousand concurrent streams, move to
  LISTEN/NOTIFY or a shared fan-out poller (one query for all streams).
- Resume is exact up to the 50-row snapshot limit; a client offline for a long time refetches the first 50 changed tasks.
- Stream auth is checked at connect time only; a token that expires mid-stream is rejected on the next reconnect.
