"""Event envelope, publishers, and the transactional-outbox relay."""

import asyncio
import json
import logging
import uuid
from datetime import UTC, datetime
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import OutboxEvent, Task, TaskStatus

log = logging.getLogger("nexus.outbox")

SCHEMA_VERSION = 1


def make_envelope(event_type: str, data: dict) -> dict:
    """Every event on Kafka shares this envelope; consumers dedupe on event_id."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": SCHEMA_VERSION,
        "occurred_at": datetime.now(UTC).isoformat(),
        "data": data,
    }


def enqueue(session: AsyncSession, topic: str, key: str, envelope: dict) -> OutboxEvent:
    """Stage an event in the caller's transaction. Nothing touches Kafka here."""
    event = OutboxEvent(topic=topic, key=key, payload=envelope)
    session.add(event)
    return event


class EventPublisher(Protocol):
    async def start(self) -> None: ...
    async def stop(self) -> None: ...
    async def publish(self, topic: str, key: str, value: dict) -> None: ...


class KafkaPublisher:
    def __init__(self, bootstrap_servers: str):
        from aiokafka import AIOKafkaProducer

        # acks=all + idempotence: no duplicates from producer retries, no loss on leader failover.
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            acks="all",
            enable_idempotence=True,
            key_serializer=lambda k: k.encode(),
            value_serializer=lambda v: json.dumps(v).encode(),
        )

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()

    async def publish(self, topic: str, key: str, value: dict) -> None:
        await self._producer.send_and_wait(topic, key=key, value=value)


class InMemoryPublisher:
    """Used in tests; can be told to fail to simulate a Kafka outage."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, str, dict]] = []
        self.fail = False

    async def start(self) -> None: ...
    async def stop(self) -> None: ...

    async def publish(self, topic: str, key: str, value: dict) -> None:
        if self.fail:
            raise ConnectionError("simulated Kafka outage")
        self.sent.append((topic, key, value))


async def relay_once(
    sessionmaker: async_sessionmaker[AsyncSession], publisher: EventPublisher, batch_size: int = 100
) -> int:
    """Publish one batch of pending outbox rows. Returns the number published.

    At-least-once: if we crash after publishing but before committing, the row is
    re-sent on restart. Consumers must therefore be idempotent (dedupe on event_id).
    SKIP LOCKED lets several relay replicas run without double-claiming rows.
    """
    published = 0
    async with sessionmaker() as session, session.begin():
        rows = (
            (
                await session.execute(
                    select(OutboxEvent)
                    .where(OutboxEvent.published_at.is_(None))
                    .order_by(OutboxEvent.created_at)
                    .limit(batch_size)
                    .with_for_update(skip_locked=True)
                )
            )
            .scalars()
            .all()
        )

        for row in rows:
            try:
                await publisher.publish(row.topic, row.key, row.payload)
            except Exception as exc:  # broker down: keep the row, retry next poll
                row.publish_attempts += 1
                row.last_error = str(exc)[:1000]
                log.warning("outbox publish failed id=%s err=%s", row.id, exc)
                break  # preserve ordering: don't skip ahead of a failed event
            row.published_at = datetime.now(UTC)
            published += 1

            if row.payload.get("event_type") == "task.submitted":
                task = await session.get(Task, uuid.UUID(row.key))
                if task is not None and task.status == TaskStatus.PENDING:
                    task.status = TaskStatus.QUEUED
    return published


async def run_relay_forever(
    sessionmaker: async_sessionmaker[AsyncSession],
    publisher: EventPublisher,
    batch_size: int,
    poll_interval_s: float,
) -> None:
    while True:
        try:
            n = await relay_once(sessionmaker, publisher, batch_size)
        except Exception:
            log.exception("outbox relay iteration failed")
            n = 0
        if n < batch_size:
            await asyncio.sleep(poll_interval_s)
