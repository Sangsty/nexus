# Roadmap

Each milestone ends with a **measurable exit criterion**, not just "feature works".

| # | Milestone | Scope | Exit criterion | Status |
|---|---|---|---|---|
| M1 | Gateway foundation | Auth (JWT, Argon2), uploads to S3, idempotent tasks, transactional outbox, Alembic, CI, compose stack | 20 tests green; concurrent duplicate test → 1 task; outage test → 0 lost | ✅ |
| M2 | Go extractor | Kafka consumer group, PDF text extraction, chunking, `processed_events` dedupe, manual offset commit | Kill a worker mid-batch → every task still completes exactly once | 🔧 built; verify with `bench/chaos/worker_crash.py` |
| M3 | AI worker | Embeddings → Qdrant, RAG Q&A, report generation, provider abstraction (OpenAI / Ollama / fake) | End-to-end PDF → report; answers cite chunk/page | ⏳ |
| M4 | Reliability | Retry topic with backoff, DLQ, LLM fallback, Redis cache, rate limiting | Chaos suite passes; recovery time measured | ⏳ |
| M5 | Dashboard | React + TS upload/submit, live status via SSE | Demo GIF in README | ⏳ |
| M6 | Production | k8s manifests (kind) + KEDA/HPA on consumer lag, OTel tracing, Prometheus/Grafana, Terraform (S3 + optional EKS), k6 load tests | Results table filled with real numbers + Grafana screenshots | ⏳ |

## Deliberate scope cuts

- **No MongoDB** (ADR-0002). **No real EKS by default** (ADR-0004): a running cluster costs money; Terraform
  is written and `plan`-validated, `apply` is optional.
- **Fake LLM provider for load tests** so throughput numbers measure the system, not OpenAI's rate limits.
