"""Per-event processing: dedupe, retries, error classification, DLQ, atomic completion.

Mirrors the Go extractor's processor (see ADR-0005):
- `processed_events` + the task update + the next event (outbox) commit in ONE transaction.
- `handle` raises only for infrastructure failures (the DB is down even for the DLQ write) or
  shutdown; the caller then must NOT commit the Kafka offset, so the event is redelivered.
"""

import asyncio
import json
import logging
import random
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from worker.errors import PermanentError
from worker.events import (
    DOCUMENT_EXTRACTED,
    TASK_COMPLETED,
    TASK_DEAD_LETTERED,
    DocumentExtracted,
    make_envelope,
    parse_envelope,
)
from worker.metrics import Metrics
from worker.pipeline import Pipeline, parse_chunks

log = logging.getLogger("nexus.ai.processor")


@dataclass(frozen=True)
class Message:
    topic: str
    partition: int
    offset: int
    value: bytes


@dataclass(frozen=True)
class OutboxEvent:
    topic: str
    key: str
    payload: dict


@dataclass(frozen=True)
class Completion:
    consumer: str
    event_id: str
    task_id: str
    result_s3_key: str
    outbox: OutboxEvent


@dataclass(frozen=True)
class DeadLetter:
    consumer: str
    event_id: str
    task_id: str | None
    reason: str
    outbox: OutboxEvent


class BlobStore(Protocol):
    async def get(self, key: str) -> bytes: ...
    async def put(self, key: str, data: bytes, content_type: str) -> None: ...


class Repository(Protocol):
    async def is_processed(self, consumer: str, event_id: str) -> bool: ...
    async def set_stage(self, task_id: str, status: str) -> None: ...
    async def complete(self, c: Completion) -> bool: ...
    async def dead_letter(self, d: DeadLetter) -> bool: ...


@dataclass(frozen=True)
class Config:
    consumer: str = "ai-worker"
    completed_topic: str = "nexus.tasks.completed"
    dlq_topic: str = "nexus.tasks.dlq"
    max_attempts: int = 3
    base_backoff_s: float = 1.0
    max_backoff_s: float = 30.0


def backoff(attempt: int, base: float, cap: float, rng: random.Random | None = None) -> float:
    """Exponential backoff with full jitter: uniform(0, min(cap, base * 2^(attempt-1)))."""
    ceiling = min(cap, base * (2 ** max(attempt - 1, 0)))
    return (rng or random).uniform(0, ceiling)


class Processor:
    def __init__(self, cfg: Config, pipeline: Pipeline, store: BlobStore, repo: Repository, metrics: Metrics):
        self.cfg = cfg
        self.pipeline = pipeline
        self.store = store
        self.repo = repo
        self.metrics = metrics

    async def handle(self, msg: Message) -> str:
        """Process one message. Returns the outcome label; raises only if the offset must not be committed."""
        synthetic_id = f"kafka:{msg.topic}/{msg.partition}/{msg.offset}"
        try:
            env = parse_envelope(msg.value)
        except PermanentError as exc:
            return await self._dead_letter(synthetic_id, None, msg.value, 1, exc)

        if env.event_type != DOCUMENT_EXTRACTED:
            self.metrics.events.labels("skipped").inc()
            return "skipped"

        try:
            ev = DocumentExtracted.from_data(env.data)
        except PermanentError as exc:
            task_id = env.data.get("task_id") if isinstance(env.data.get("task_id"), str) else None
            return await self._dead_letter(env.event_id, task_id, msg.value, 1, exc)

        if await self.repo.is_processed(self.cfg.consumer, env.event_id):
            log.info("duplicate event skipped event_id=%s task_id=%s", env.event_id, ev.task_id)
            self.metrics.events.labels("duplicate").inc()
            return "duplicate"

        self.metrics.in_flight.inc()
        started = time.perf_counter()
        try:
            attempt = 0
            while True:
                attempt += 1
                try:
                    result_key = await self._work(ev)
                    break
                except PermanentError as exc:
                    return await self._dead_letter(env.event_id, ev.task_id, msg.value, attempt, exc)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if attempt >= self.cfg.max_attempts:
                        reason = PermanentError(f"retries exhausted after {attempt} attempts: {exc}")
                        return await self._dead_letter(env.event_id, ev.task_id, msg.value, attempt, reason)
                    delay = backoff(attempt, self.cfg.base_backoff_s, self.cfg.max_backoff_s)
                    log.warning(
                        "transient failure task_id=%s attempt=%d retry_in=%.1fs: %s",
                        ev.task_id,
                        attempt,
                        delay,
                        exc,
                    )
                    await asyncio.sleep(delay)

            completed = make_envelope(
                TASK_COMPLETED,
                {
                    "task_id": ev.task_id,
                    "owner_id": ev.owner_id,
                    "document_id": ev.document_id,
                    "type": ev.type,
                    "result_s3_key": result_key,
                },
            )
            applied = await self.repo.complete(
                Completion(
                    consumer=self.cfg.consumer,
                    event_id=env.event_id,
                    task_id=ev.task_id,
                    result_s3_key=result_key,
                    outbox=OutboxEvent(self.cfg.completed_topic, ev.task_id, completed),
                )
            )
            if not applied:
                log.info("duplicate detected at commit event_id=%s task_id=%s", env.event_id, ev.task_id)
                self.metrics.events.labels("duplicate").inc()
                return "duplicate"
            self.metrics.events.labels("ok").inc()
            self.metrics.tasks.labels(ev.type).inc()
            self.metrics.stage_seconds.labels("total").observe(time.perf_counter() - started)
            return "ok"
        finally:
            self.metrics.in_flight.dec()

    async def _work(self, ev: DocumentExtracted) -> str:
        chunks = parse_chunks(await self.store.get(ev.chunks_key))

        async def load_text() -> str:
            return (await self.store.get(ev.text_key)).decode("utf-8", errors="replace")

        async def on_stage(status: str) -> None:
            try:
                await self.repo.set_stage(ev.task_id, status)
            except Exception as exc:  # progress reporting must never fail the task
                log.warning("could not record stage %s for %s: %s", status, ev.task_id, exc)

        out = await self.pipeline.run(
            ev.type, ev.owner_id, ev.document_id, chunks, load_text, ev.params, on_stage
        )

        m = self.metrics
        m.embedding_cache.labels("hit" if out.embedding_cached else "miss").inc()
        for stage, ms in out.timings_ms.items():
            m.stage_seconds.labels(stage).observe(ms / 1000)
        if out.usage.calls:
            m.llm_tokens.labels(out.usage.model, "prompt").inc(out.usage.prompt_tokens)
            m.llm_tokens.labels(out.usage.model, "output").inc(out.usage.output_tokens)

        doc = {
            "task_id": ev.task_id,
            "document_id": ev.document_id,
            "type": ev.type,
            **out.result,
            "model": out.usage.model or None,
            "embed_model": self.pipeline.embedder.name,
            "embedding_cached": out.embedding_cached,
            "timings_ms": out.timings_ms,
            "llm": {
                "calls": out.usage.calls,
                "prompt_tokens": out.usage.prompt_tokens,
                "output_tokens": out.usage.output_tokens,
                "tokens_per_second": out.usage.tokens_per_second,
            },
            "completed_at": datetime.now(UTC).isoformat(),
        }
        key = f"results/{ev.task_id}.json"  # deterministic: a redo overwrites, never duplicates
        await self.store.put(key, json.dumps(doc, indent=2).encode(), "application/json")
        return key

    async def _dead_letter(
        self, event_id: str, task_id: str | None, original: bytes, attempts: int, cause: Exception
    ) -> str:
        try:
            orig = json.loads(original)
        except (ValueError, UnicodeDecodeError):
            orig = original.decode("utf-8", errors="replace")
        payload = make_envelope(
            TASK_DEAD_LETTERED,
            {
                "task_id": task_id,
                "stage": self.cfg.consumer,
                "reason": str(cause)[:2000],
                "attempts": attempts,
                "original_event": orig,
            },
        )
        log.error("dead-lettering event_id=%s task_id=%s: %s", event_id, task_id, cause)
        applied = await self.repo.dead_letter(
            DeadLetter(
                consumer=self.cfg.consumer,
                event_id=event_id,
                task_id=task_id,
                reason=str(cause),
                outbox=OutboxEvent(self.cfg.dlq_topic, task_id or event_id, payload),
            )
        )
        label = "dead_lettered" if applied else "duplicate"
        self.metrics.events.labels(label).inc()
        return label
