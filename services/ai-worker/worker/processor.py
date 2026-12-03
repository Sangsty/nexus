"""Per-event processing: dedupe, error classification, non-blocking retries, DLQ, atomic completion.

Every hop follows one rule (ADR-0005): claim `(consumer, event_id)` in `processed_events` in the
SAME transaction as the task update and the next event (outbox row). That covers all outcomes:

  success         -> task.completed     on nexus.tasks.completed
  transient error -> task.retry         on nexus.tasks.retry   (attempt+1, not_before = now + backoff)
  permanent error -> task.dead_lettered on nexus.tasks.dlq
  attempts used up-> task.dead_lettered on nexus.tasks.dlq

Retries go through a separate topic instead of sleeping in place (ADR-0007), so one failing task
never blocks the healthy tasks queued behind it on the same partition.

`handle` raises only for infrastructure failures (the database is down) or shutdown; the caller must
then NOT commit the Kafka offset, so the event is redelivered.
"""

import asyncio
import json
import logging
import random
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from worker.cache import NullCache, ResultCache, cache_key
from worker.errors import PermanentError
from worker.events import (
    DOCUMENT_EXTRACTED,
    TASK_COMPLETED,
    TASK_DEAD_LETTERED,
    TASK_RETRY,
    DocumentExtracted,
    Envelope,
    make_envelope,
    parse_envelope,
)
from worker.metrics import Metrics
from worker.pipeline import PROMPT_VERSION, Pipeline, parse_chunks

log = logging.getLogger("nexus.ai.processor")


class ShutdownRequested(Exception):
    """Raised while waiting for a retry's not_before when the worker is stopping."""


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
class RetryScheduled:
    consumer: str
    event_id: str
    task_id: str
    reason: str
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
    async def schedule_retry(self, r: RetryScheduled) -> bool: ...
    async def dead_letter(self, d: DeadLetter) -> bool: ...


@dataclass(frozen=True)
class Config:
    consumer: str = "ai-worker"
    completed_topic: str = "nexus.tasks.completed"
    retry_topic: str = "nexus.tasks.retry"
    dlq_topic: str = "nexus.tasks.dlq"
    max_attempts: int = 6
    base_backoff_s: float = 5.0
    max_backoff_s: float = 60.0
    cache_ttl_s: int = 86_400


def backoff(attempt: int, base: float, cap: float, rng: random.Random | None = None) -> float:
    """Exponential backoff with *equal* jitter: half fixed, half random.

    Full jitter can draw ~0 several times in a row; equal jitter guarantees each wait is at least
    half the exponential step, so the retry budget reliably outlasts a short outage
    (5 s base, 60 s cap, 6 attempts -> at least 67.5 s of total backoff)."""
    step = min(cap, base * (2 ** max(attempt - 1, 0)))
    return step / 2 + (rng or random).uniform(0, step / 2)


async def _sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


@dataclass(frozen=True)
class _Work:
    """What to process, regardless of whether it arrived as a first attempt or a retry."""

    envelope: Envelope  # the message's own envelope (its event_id is the dedupe key)
    original: dict  # the document.extracted envelope (kept unchanged across retries)
    event: DocumentExtracted
    attempt: int


class Processor:
    def __init__(
        self,
        cfg: Config,
        pipeline: Pipeline,
        store: BlobStore,
        repo: Repository,
        metrics: Metrics,
        cache: ResultCache | None = None,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep: Callable[[float], Awaitable[None]] = _sleep,
    ):
        self.cfg = cfg
        self.pipeline = pipeline
        self.store = store
        self.repo = repo
        self.metrics = metrics
        self.cache = cache or NullCache()
        self.now = now
        self.sleep = sleep

    # ------------------------------------------------------------------ entry point

    async def handle(self, msg: Message) -> str:
        """Process one message; return the outcome. Raises only if the offset must not be committed."""
        synthetic_id = f"kafka:{msg.topic}/{msg.partition}/{msg.offset}"
        try:
            env = parse_envelope(msg.value)
        except PermanentError as exc:
            return await self._dead_letter(synthetic_id, None, _raw(msg.value), 1, exc)

        if env.event_type not in (DOCUMENT_EXTRACTED, TASK_RETRY):
            self.metrics.events.labels("skipped").inc()
            return "skipped"

        try:
            work = self._decode(env, msg.value)
        except PermanentError as exc:
            task_id = _task_id_hint(env.data)
            return await self._dead_letter(env.event_id, task_id, _raw(msg.value), 1, exc)

        if await self.repo.is_processed(self.cfg.consumer, env.event_id):
            log.info("duplicate event skipped event_id=%s task_id=%s", env.event_id, work.event.task_id)
            self.metrics.events.labels("duplicate").inc()
            return "duplicate"

        if env.event_type == TASK_RETRY:
            await self._wait_until(env.data.get("not_before"))

        self.metrics.in_flight.inc()
        started = time.perf_counter()
        try:
            return await self._attempt(work, started)
        finally:
            self.metrics.in_flight.dec()

    # ------------------------------------------------------------------ steps

    def _decode(self, env: Envelope, raw: bytes) -> _Work:
        if env.event_type == DOCUMENT_EXTRACTED:
            original = json.loads(raw)
            return _Work(env, original, DocumentExtracted.from_data(env.data), 1)

        original = env.data.get("original")
        attempt = env.data.get("attempt")
        if not isinstance(original, dict) or not isinstance(attempt, int) or attempt < 2:
            raise PermanentError("malformed task.retry event")
        inner = parse_envelope(json.dumps(original).encode())
        if inner.event_type != DOCUMENT_EXTRACTED:
            raise PermanentError(f"task.retry wraps unexpected {inner.event_type!r}")
        return _Work(env, original, DocumentExtracted.from_data(inner.data), attempt)

    async def _wait_until(self, not_before: object) -> None:
        if not isinstance(not_before, str):
            return
        try:
            due = datetime.fromisoformat(not_before)
        except ValueError:
            return
        delay = (due - self.now()).total_seconds()
        if delay > 0:
            await self.sleep(delay)  # may raise ShutdownRequested -> offset not committed

    async def _attempt(self, w: _Work, started: float) -> str:
        ev = w.event
        try:
            result_key = await self._work(ev)
        except PermanentError as exc:
            return await self._dead_letter(w.envelope.event_id, ev.task_id, w.original, w.attempt, exc)
        except (asyncio.CancelledError, ShutdownRequested):
            raise
        except Exception as exc:
            if w.attempt >= self.cfg.max_attempts:
                reason = PermanentError(f"retries exhausted after {w.attempt} attempts: {exc}")
                return await self._dead_letter(w.envelope.event_id, ev.task_id, w.original, w.attempt, reason)
            return await self._schedule_retry(w, exc)

        completed = make_envelope(
            TASK_COMPLETED,
            {
                "task_id": ev.task_id,
                "owner_id": ev.owner_id,
                "document_id": ev.document_id,
                "type": ev.type,
                "result_s3_key": result_key,
                "attempt": w.attempt,
            },
        )
        applied = await self.repo.complete(
            Completion(
                consumer=self.cfg.consumer,
                event_id=w.envelope.event_id,
                task_id=ev.task_id,
                result_s3_key=result_key,
                outbox=OutboxEvent(self.cfg.completed_topic, ev.task_id, completed),
            )
        )
        if not applied:
            log.info("duplicate detected at commit event_id=%s task_id=%s", w.envelope.event_id, ev.task_id)
            self.metrics.events.labels("duplicate").inc()
            return "duplicate"
        self.metrics.events.labels("ok").inc()
        self.metrics.tasks.labels(ev.type).inc()
        self.metrics.stage_seconds.labels("total").observe(time.perf_counter() - started)
        return "ok"

    async def _work(self, ev: DocumentExtracted) -> str:
        p = self.pipeline
        key = cache_key(ev.type, ev.document_id, p.llm.name, p.embedder.name, PROMPT_VERSION, ev.params)

        t0 = time.perf_counter()
        cached = await self.cache.get(key)
        if cached is not None:
            self.metrics.cache.labels("hit").inc()
            doc = {
                **cached,
                **({"question": ev.params["question"]} if "question" in cached else {}),
                "task_id": ev.task_id,
                "cache_hit": True,
                "timings_ms": {"cache": int((time.perf_counter() - t0) * 1000)},
                "llm": {"calls": 0, "prompt_tokens": 0, "output_tokens": 0, "tokens_per_second": None},
                "completed_at": datetime.now(UTC).isoformat(),
            }
            return await self._store_result(ev.task_id, doc)
        self.metrics.cache.labels("miss").inc()

        chunks = parse_chunks(await self.store.get(ev.chunks_key))

        async def load_text() -> str:
            return (await self.store.get(ev.text_key)).decode("utf-8", errors="replace")

        async def on_stage(status: str) -> None:
            try:
                await self.repo.set_stage(ev.task_id, status)
            except Exception as exc:  # progress reporting must never fail the task
                log.warning("could not record stage %s for %s: %s", status, ev.task_id, exc)

        out = await p.run(ev.type, ev.owner_id, ev.document_id, chunks, load_text, ev.params, on_stage)

        m = self.metrics
        m.embedding_cache.labels("hit" if out.embedding_cached else "miss").inc()
        for stage, ms in out.timings_ms.items():
            m.stage_seconds.labels(stage).observe(ms / 1000)
        if out.usage.calls:
            m.llm_tokens.labels(out.usage.model, "prompt").inc(out.usage.prompt_tokens)
            m.llm_tokens.labels(out.usage.model, "output").inc(out.usage.output_tokens)

        fallback_used = bool(out.usage.models - {p.llm.name}) if out.usage.calls else False
        doc = {
            "task_id": ev.task_id,
            "document_id": ev.document_id,
            "type": ev.type,
            **out.result,
            "model": out.usage.model or None,
            "embed_model": p.embedder.name,
            "llm_fallback_used": fallback_used,
            "embedding_cached": out.embedding_cached,
            "cache_hit": False,
            "timings_ms": out.timings_ms,
            "llm": {
                "calls": out.usage.calls,
                "prompt_tokens": out.usage.prompt_tokens,
                "output_tokens": out.usage.output_tokens,
                "tokens_per_second": out.usage.tokens_per_second,
            },
            "completed_at": datetime.now(UTC).isoformat(),
        }
        if not fallback_used:
            # Don't pin a degraded answer: once the primary model is back, it should answer fresh.
            await self.cache.set(key, {k: v for k, v in doc.items() if k != "task_id"}, self.cfg.cache_ttl_s)
        return await self._store_result(ev.task_id, doc)

    async def _store_result(self, task_id: str, doc: dict) -> str:
        key = f"results/{task_id}.json"  # deterministic: a redo overwrites, never duplicates
        await self.store.put(key, json.dumps(doc, indent=2).encode(), "application/json")
        return key

    async def _schedule_retry(self, w: _Work, cause: Exception) -> str:
        next_attempt = w.attempt + 1
        delay = backoff(w.attempt, self.cfg.base_backoff_s, self.cfg.max_backoff_s)
        not_before = self.now() + timedelta(seconds=delay)
        payload = make_envelope(
            TASK_RETRY,
            {
                "task_id": w.event.task_id,
                "attempt": next_attempt,
                "not_before": not_before.isoformat(),
                "last_error": str(cause)[:500],
                "original": w.original,
            },
        )
        applied = await self.repo.schedule_retry(
            RetryScheduled(
                consumer=self.cfg.consumer,
                event_id=w.envelope.event_id,
                task_id=w.event.task_id,
                reason=f"attempt {w.attempt} failed, retry {next_attempt} in {delay:.1f}s: {cause}",
                outbox=OutboxEvent(self.cfg.retry_topic, w.event.task_id, payload),
            )
        )
        log.warning(
            "transient failure task_id=%s attempt=%d; retry %d in %.1fs: %s",
            w.event.task_id,
            w.attempt,
            next_attempt,
            delay,
            cause,
        )
        label = "retry_scheduled" if applied else "duplicate"
        self.metrics.events.labels(label).inc()
        return label

    async def _dead_letter(
        self, event_id: str, task_id: str | None, original: object, attempts: int, cause: Exception
    ) -> str:
        payload = make_envelope(
            TASK_DEAD_LETTERED,
            {
                "task_id": task_id,
                "stage": self.cfg.consumer,
                "reason": str(cause)[:2000],
                "attempts": attempts,
                "original_event": original,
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


def _raw(value: bytes) -> object:
    try:
        return json.loads(value)
    except (ValueError, UnicodeDecodeError):
        return value.decode("utf-8", errors="replace")


def _task_id_hint(data: dict) -> str | None:
    """A task_id is only trusted for the DLQ status update if it is a real UUID."""
    tid = data.get("task_id")
    try:
        return str(uuid.UUID(tid)) if isinstance(tid, str) else None
    except ValueError:
        return None
