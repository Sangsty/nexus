# Extractor (Go)

Consumes `nexus.tasks.submitted`, downloads the document from S3, extracts and normalises text
(PDF, plain text, Markdown), splits it into overlapping chunks, stores `text.txt` and
`chunks.jsonl` in S3, and emits `document.extracted` through the transactional outbox.

Design and guarantees: [ADR-0005](../../docs/adr/0005-extractor-effectively-once.md).

## Layout

```
cmd/extractor/        wiring, config, HTTP (/healthz, /readyz, /metrics)
internal/processor/   business logic: dedupe, retries, error classification, DLQ  (no I/O deps)
internal/chunk/       deterministic overlapping word windows
internal/extract/     content-type dispatch + text normalisation
internal/event/       event envelope shared with the Python gateway
internal/metrics/     Prometheus text exposition
internal/kafka/       franz-go consumer group loop, manual commits
internal/repo/        Postgres: processed_events ledger + outbox, one transaction
internal/store/       S3 (SeaweedFS locally, AWS in the cloud)
internal/pdfx/        PDF text extraction, panic-safe
```

## Run tests (no local Go needed)

```bash
docker run --rm -v "${PWD}:/src" -w /src golang:1.26 sh -c "go mod tidy && go vet ./... && go test -race ./..."
```

Repository integration tests run when `NEXUS_TEST_DATABASE_URL` points at a migrated Postgres (CI does this).

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `NEXUS_DATABASE_URL` | – | Same URL as the gateway (`+asyncpg` is stripped) |
| `NEXUS_KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | |
| `NEXUS_S3_*` | – | Same as the gateway |
| `EXTRACTOR_GROUP` | `nexus-extractor` | Consumer group |
| `EXTRACTOR_CHUNK_WORDS` / `_OVERLAP` | `400` / `50` | Chunking |
| `EXTRACTOR_MAX_ATTEMPTS` | `5` | Transient retries before DLQ |
| `EXTRACTOR_SESSION_TIMEOUT_MS` | `10000` | How fast a dead worker's partitions move |
| `EXTRACTOR_SLOWDOWN_MS` | `0` | Chaos testing only |

## Metrics

`extractor_events_total{result="ok|duplicate|dead_lettered|skipped"}`,
`extractor_processing_seconds` (histogram), `extractor_in_flight`.
