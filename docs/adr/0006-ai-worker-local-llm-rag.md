# ADR-0006: AI worker: local LLM, Qdrant RAG, CPU-first budget

**Status:** Accepted · **Date:** 2026-12-03

## Context
After extraction, each task needs embeddings, retrieval and generation (summary, Q&A, report).
The development machine is a laptop CPU (Ryzen 5 5600H, 16 GB, no discrete GPU) with no paid API key.
Measured: `llama3.2:3b` cold start + one short answer = 11.8 s.

## Decision
1. **Python worker.** The model and vector ecosystem lives in Python; the work is I/O-bound waiting on
   the model server, so asyncio is enough.
2. **Ollama on the host, not in Docker.** Docker Desktop caps memory and Kafka already uses a share of
   it; the native install gets the whole CPU. Containers reach it at `host.docker.internal:11434`.
   `keep_alive=30m` keeps the model resident so only the first task pays the ~10 s load.
3. **Models:** `llama3.2:3b` for generation, `nomic-embed-text` (768-d) for embeddings, with its
   `search_document:` / `search_query:` task prefixes. `qwen2.5:1.5b` is pulled as the M4 fallback.
4. **Provider interfaces** (`Embedder`, `LLM`) with Ollama and **fake** implementations. The fake
   embedder is a hashing-trick bag-of-words model, so retrieval tests are real tests; CI never needs a
   model server. Switching to a hosted API later means one new class.
5. **Qdrant, one collection per embedding model and dimension** (`chunks__nomic_embed_text__768`), so a
   model change can never mix vector spaces. Point IDs are `uuid5(document_id, chunk_index)`:
   re-indexing overwrites, which makes embedding idempotent under redelivery.
6. **Index once, reuse.** If a document's points already exist, later tasks skip embedding entirely.
7. **Tenant isolation in the query:** every search filters on `owner_id` and `document_id`.
8. **CPU budget:** ~200-word chunks (set on the extractor) keep a 4-passage RAG prompt small; documents
   under 1,500 words are summarised in one call; longer ones use map-reduce over at most 6 evenly
   spaced chunks, and the result records `strategy` and `chunks_used` so sampling is never hidden.
   Calls run sequentially: parallel requests only queue inside one CPU-bound Ollama.
9. **Same reliability contract as the extractor** (ADR-0005): ledger + task update + `task.completed`
   outbox row in one transaction, offsets committed after it, permanent vs transient errors, DLQ.
   Ollama 5xx/429/timeouts and a missing model (404) are transient; 400 is permanent.
10. **Results in S3** at `results/{task_id}.json` (deterministic key) with timings and token usage,
    served by `GET /v1/tasks/{id}/result`. Q&A answers cite passages `[n]` and include them.

## Consequences
- Answers are grounded and checkable (cited passages are returned), and the "The document does not say."
  refusal is measured by `bench/e2e/rag_eval.py`.
- Throughput on a laptop is LLM-bound (~seconds per task); it scales with replicas up to 6 partitions
  on a machine with more cores or a GPU. M6 measures this under load.
- LLM output is non-deterministic, so a redelivered event that is re-processed before the ledger check
  wastes compute but cannot produce a second completion or a second `task.completed` event.
- One slow task blocks its partition (head-of-line). M4 adds a retry topic and an LLM fallback chain.
