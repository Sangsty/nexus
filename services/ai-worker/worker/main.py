"""Entrypoint: `python -m worker.main`."""

import asyncio
import json
import logging
import signal
import sys
from collections.abc import Awaitable, Callable

import httpx
from qdrant_client import AsyncQdrantClient

from worker.config import Settings, get_settings
from worker.consumer import Consumer
from worker.metrics import Metrics
from worker.pipeline import Pipeline
from worker.processor import Config, Processor
from worker.providers import FakeEmbedder, FakeLLM, OllamaEmbedder, OllamaLLM
from worker.repo import PostgresRepository
from worker.storage import S3Store
from worker.vectors import VectorIndex, collection_name

log = logging.getLogger("nexus.ai")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {"time": self.formatTime(record), "level": record.levelname, "logger": record.name}
        out["msg"] = record.getMessage()
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out)


async def retry_startup[T](
    what: str, fn: Callable[[], Awaitable[T]], attempts: int = 30, delay: float = 2.0
) -> T:
    for i in range(1, attempts + 1):
        try:
            return await fn()
        except Exception as exc:
            if i == attempts:
                raise
            log.info("%s not ready (%s), retry %d/%d", what, exc.__class__.__name__, i, attempts)
            await asyncio.sleep(delay)
    raise RuntimeError("unreachable")


async def build(settings: Settings, http: httpx.AsyncClient):
    if settings.llm_provider == "fake":
        embedder, llm = FakeEmbedder(settings.fake_embed_dim), FakeLLM()
    else:
        embedder = OllamaEmbedder(http, settings.embed_model)
        llm = OllamaLLM(
            http,
            settings.llm_model,
            num_ctx=settings.llm_num_ctx,
            max_tokens=settings.llm_max_tokens,
            temperature=settings.llm_temperature,
            keep_alive=settings.llm_keep_alive,
        )
        await retry_startup(
            f"Ollama at {settings.ollama_url} (model {settings.embed_model})", embedder.probe_dim
        )

    qdrant = AsyncQdrantClient(url=settings.qdrant_url)
    index = VectorIndex(
        qdrant, collection_name(settings.qdrant_collection_prefix, embedder.name, embedder.dim), embedder.dim
    )
    await retry_startup("Qdrant", index.ensure_collection)
    log.info("vector collection %s (dim %d), llm %s", index.collection, index.dim, llm.name)

    pipeline = Pipeline(
        embedder,
        llm,
        index,
        embed_batch_size=settings.embed_batch_size,
        qa_top_k=settings.qa_top_k,
        single_pass_words=settings.summary_single_pass_words,
        max_map_chunks=settings.summary_max_map_chunks,
    )
    repo = await retry_startup("Postgres", lambda: PostgresRepository.connect(settings.asyncpg_dsn))
    store = S3Store(
        settings.s3_endpoint_url,
        settings.s3_region,
        settings.s3_access_key,
        settings.s3_secret_key,
        settings.s3_bucket,
    )
    return pipeline, repo, store, qdrant


async def main() -> None:
    settings = get_settings()
    metrics = Metrics()
    metrics.serve(settings.metrics_port)

    async with httpx.AsyncClient(base_url=settings.ollama_url, timeout=settings.llm_timeout_s) as http:
        pipeline, repo, store, qdrant = await build(settings, http)
        processor = Processor(
            Config(
                completed_topic=settings.topic_tasks_completed,
                dlq_topic=settings.topic_tasks_dlq,
                max_attempts=settings.ai_max_attempts,
                base_backoff_s=settings.ai_base_backoff_s,
                max_backoff_s=settings.ai_max_backoff_s,
            ),
            pipeline,
            store,
            repo,
            metrics,
        )
        consumer = Consumer(
            processor,
            settings.kafka_bootstrap_servers,
            settings.ai_consumer_group,
            settings.topic_documents_extracted,
        )

        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:  # Windows dev runs
                pass

        log.info("ai-worker started (provider=%s)", settings.llm_provider)
        try:
            await consumer.run(stop)
        finally:
            await repo.close()
            await qdrant.close()
            log.info("ai-worker stopped")


if __name__ == "__main__":
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(main())
