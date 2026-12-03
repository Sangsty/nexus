"""Postgres access (asyncpg). The schema is owned by the gateway's Alembic migrations."""

import json
import uuid
from collections.abc import Awaitable, Callable

import asyncpg

from worker.processor import Completion, DeadLetter, OutboxEvent, RetryScheduled

# Progress updates may only move a task forward through the AI stages, never resurrect a
# completed or dead-lettered task (e.g. on a late redelivery).
_STAGE_FROM = ("extracted", "embedding", "generating", "retrying")


class PostgresRepository:
    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool

    @classmethod
    async def connect(cls, dsn: str, min_size: int = 1, max_size: int = 5) -> "PostgresRepository":
        return cls(await asyncpg.create_pool(dsn, min_size=min_size, max_size=max_size))

    async def close(self) -> None:
        await self._pool.close()

    async def ping(self) -> None:
        await self._pool.fetchval("SELECT 1")

    async def is_processed(self, consumer: str, event_id: str) -> bool:
        return bool(
            await self._pool.fetchval(
                "SELECT EXISTS (SELECT 1 FROM processed_events WHERE consumer = $1 AND event_id = $2)",
                consumer,
                event_id,
            )
        )

    async def set_stage(self, task_id: str, status: str) -> None:
        await self._pool.execute(
            "UPDATE tasks SET status = $2, updated_at = now() "
            "WHERE id = $1::uuid AND status = ANY($3::text[])",
            task_id,
            status,
            list(_STAGE_FROM),
        )

    async def complete(self, c: Completion) -> bool:
        async def body(conn: asyncpg.Connection) -> None:
            await conn.execute(
                """UPDATE tasks SET status = 'completed', result_s3_key = $2, attempts = attempts + 1,
                       error = NULL, updated_at = now()
                   WHERE id = $1::uuid""",
                c.task_id,
                c.result_s3_key,
            )
            await _insert_outbox(conn, c.outbox)

        return await self._claim_and_run(c.consumer, c.event_id, body)

    async def schedule_retry(self, r: RetryScheduled) -> bool:
        async def body(conn: asyncpg.Connection) -> None:
            await conn.execute(
                """UPDATE tasks SET status = 'retrying', attempts = attempts + 1, error = $2,
                       updated_at = now()
                   WHERE id = $1::uuid""",
                r.task_id,
                r.reason[:2000],
            )
            await _insert_outbox(conn, r.outbox)

        return await self._claim_and_run(r.consumer, r.event_id, body)

    async def dead_letter(self, d: DeadLetter) -> bool:
        async def body(conn: asyncpg.Connection) -> None:
            if d.task_id:
                await conn.execute(
                    """UPDATE tasks SET status = 'dead_lettered', attempts = attempts + 1, error = $2,
                           updated_at = now()
                       WHERE id = $1::uuid""",
                    d.task_id,
                    d.reason[:2000],
                )
            await _insert_outbox(conn, d.outbox)

        return await self._claim_and_run(d.consumer, d.event_id, body)

    async def _claim_and_run(
        self, consumer: str, event_id: str, body: Callable[[asyncpg.Connection], Awaitable[None]]
    ) -> bool:
        """Claim (consumer, event_id) and apply `body` in the same transaction.
        If another worker already claimed it, nothing is written and False is returned."""
        async with self._pool.acquire() as conn, conn.transaction():
            status = await conn.execute(
                """INSERT INTO processed_events (consumer, event_id, processed_at) VALUES ($1, $2, now())
                   ON CONFLICT (consumer, event_id) DO NOTHING""",
                consumer,
                event_id,
            )
            if status.endswith(" 0"):
                return False
            await body(conn)
            return True


async def _insert_outbox(conn: asyncpg.Connection, ev: OutboxEvent) -> None:
    await conn.execute(
        """INSERT INTO outbox_events (id, topic, key, payload, created_at, publish_attempts)
           VALUES ($1::uuid, $2, $3, $4::jsonb, now(), 0)""",
        str(uuid.uuid4()),
        ev.topic,
        ev.key,
        json.dumps(ev.payload),
    )
