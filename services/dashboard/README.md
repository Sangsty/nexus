# Nexus dashboard

React 18 + TypeScript (strict) + Vite. No UI framework, no state library: the whole app is ~15 small files.

## Run

```bash
docker compose --profile app up -d --build   # dashboard on http://localhost:3000 (nginx → gateway)
# or, for development:
make dashboard-dev                           # Vite on :5173, /api proxied to the gateway on :8000
make test-dashboard                          # type-check + 38 vitest tests + production build
```

## How live status works

`src/sse.ts` is a small `text/event-stream` parser plus a reconnecting `fetch` loop (`streamTasks`):
`Authorization` header (JWT never in the URL), `Last-Event-ID` resume, honours the server `retry:` hint, exponential
backoff 1 s → 15 s, stops on 401, and aborts a connection that has been silent for 35 s (set `VITE_SSE_IDLE_MS` to
change). `src/tasks.ts#upsertTask` is idempotent and never lets an older `updated_at` overwrite a newer one, which is what
makes replays after a reconnect harmless. Rationale: [ADR-0008](../../docs/adr/0008-dashboard-sse-live-status.md).

## Layout

| File | Role |
|---|---|
| `src/api.ts` | REST client; `Idempotency-Key` per logical submission; `ApiError` with `Retry-After` |
| `src/sse.ts` | SSE parser + reconnecting stream |
| `src/tasks.ts` | pipeline stages, idempotent upsert, status descriptions |
| `src/hooks.ts` | `useSession`, `useTaskStream`, `useDocuments` |
| `src/components.tsx` | auth, upload, submit, pipeline, task list, result view |
| `nginx.conf` | static files + `/api` proxy with buffering off and a 1 h read timeout |

## Recording the demo GIF

Start the stack, open http://localhost:3000, record the register → upload → submit → live pipeline → result flow
(ScreenToGif on Windows, ~15 s, under 5 MB) and save it as `docs/img/demo.gif`, then reference it in the root README.

## Known limits

JWT in `sessionStorage` (XSS-readable; an `httpOnly` cookie is the next step). The Docker image and `nginx.conf` are
built in CI but not exercised by the browser tests, which run against the Vite dev server.
