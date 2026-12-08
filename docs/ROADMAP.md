# Roadmap

Each milestone ends with a **measurable exit criterion**, not just "feature works".

| # | Milestone | Scope | Exit criterion | Status |
|---|---|---|---|---|
| M1 | Gateway foundation | Auth (JWT, Argon2), uploads to S3, idempotent tasks, transactional outbox, Alembic, CI, compose stack | 20 tests green; concurrent duplicate test → 1 task; outage test → 0 lost | ✅ |
| M2 | Go extractor | Kafka consumer group, PDF text extraction, chunking, `processed_events` dedupe, manual offset commit | Kill a worker mid-batch → every task still completes exactly once | ✅ 60/60, 0 duplicates, 7 redeliveries absorbed |
| M3 | AI worker | Embeddings → Qdrant, RAG Q&A, summaries, reports, provider abstraction (Ollama / fake) | End-to-end document → cited answer; accuracy measured by `bench/e2e/rag_eval.py` | ✅ 12/12 answers, hit@4 100%, p50 13 s on CPU |
| M4 | Reliability | Retry topic with backoff, DLQ, LLM fallback, Redis cache, rate limiting | Chaos suite passes; recovery time measured | ✅ LLM outage: 0 lost, 0 dead-lettered (see README) |
| M5 | Dashboard | React + TS upload/submit, live status via SSE | Demo GIF in README | ✅ UI verified end to end in a headless browser incl. gateway outage + resume; screenshot in README (record the GIF locally, see dashboard README) |
| M6 | Production | k8s manifests (kind) + KEDA/HPA on consumer lag, OTel tracing, Prometheus/Grafana, Terraform (S3 + optional EKS), k6 load tests | Results table filled with real numbers + Grafana screenshots | ⏳ |

## Deliberate scope cuts

- **No MongoDB** (ADR-0002). **No real EKS by default** (ADR-0004): a running cluster costs money; Terraform
  is written and `plan`-validated, `apply` is optional.
- **Fake LLM provider for load tests** so throughput numbers measure the system, not a laptop CPU's token rate.
- **Local models only** (Ollama, ADR-0006): no API keys or per-token cost; a hosted provider is one new class.
