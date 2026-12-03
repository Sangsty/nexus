"""Integration tests on real Postgres with the gateway's migrations applied.
Skipped unless NEXUS_TEST_DATABASE_URL is set (CI sets it)."""

import asyncio
import os
import uuid

import asyncpg
import pytest

from worker.events import make_envelope
from worker.processor import Completion, DeadLetter, OutboxEvent, RetryScheduled
from worker.repo import PostgresRepository

DSN = os.environ.get("NEXUS_TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DSN, reason="NEXUS_TEST_DATABASE_URL not set")


@pytest.fixture
async def repo():
    r = await PostgresRepository.connect(DSN, max_size=12)
    yield r
    await r.close()


async def seed_task(status: str = "extracted") -> str:
    conn = await asyncpg.connect(DSN)
    try:
        user_id, doc_id, task_id = (str(uuid.uuid4()) for _ in range(3))
        await conn.execute(
            "INSERT INTO users (id, email, password_hash, created_at) VALUES ($1::uuid, $2, 'x', now())",
            user_id,
            f"{user_id}@test.dev",
        )
        await conn.execute(
            """INSERT INTO documents
                   (id, owner_id, filename, content_type, size_bytes, sha256, s3_key, created_at)
               VALUES ($1::uuid, $2::uuid, 'a.txt', 'text/plain', 1, $3, 'k', now())""",
            doc_id,
            user_id,
            uuid.uuid4().hex,
        )
        await conn.execute(
            """INSERT INTO tasks (id, owner_id, document_id, type, params, status, request_hash, attempts,
                                  created_at, updated_at)
               VALUES ($1::uuid, $2::uuid, $3::uuid, 'summarize', '{}', $4, 'h', 0, now(), now())""",
            task_id,
            user_id,
            doc_id,
            status,
        )
        return task_id
    finally:
        await conn.close()


async def task_row(task_id: str) -> asyncpg.Record:
    conn = await asyncpg.connect(DSN)
    try:
        return await conn.fetchrow(
            "SELECT status, result_s3_key, attempts, error FROM tasks WHERE id = $1::uuid", task_id
        )
    finally:
        await conn.close()


async def outbox_count(key: str) -> int:
    conn = await asyncpg.connect(DSN)
    try:
        return await conn.fetchval("SELECT count(*) FROM outbox_events WHERE key = $1", key)
    finally:
        await conn.close()


def completion(task_id: str, event_id: str) -> Completion:
    return Completion(
        consumer="ai-worker-test",
        event_id=event_id,
        task_id=task_id,
        result_s3_key=f"results/{task_id}.json",
        outbox=OutboxEvent(
            "nexus.tasks.completed", task_id, make_envelope("task.completed", {"task_id": task_id})
        ),
    )


async def test_complete_is_atomic_and_idempotent(repo: PostgresRepository):
    task_id, event_id = await seed_task(), str(uuid.uuid4())

    assert await repo.complete(completion(task_id, event_id)) is True
    assert await repo.complete(completion(task_id, event_id)) is False

    row = await task_row(task_id)
    assert (row["status"], row["result_s3_key"], row["attempts"]) == (
        "completed",
        f"results/{task_id}.json",
        1,
    )
    assert await outbox_count(task_id) == 1
    assert await repo.is_processed("ai-worker-test", event_id)


async def test_concurrent_completes_apply_once(repo: PostgresRepository):
    task_id, event_id = await seed_task(), str(uuid.uuid4())
    results = await asyncio.gather(*(repo.complete(completion(task_id, event_id)) for _ in range(10)))
    assert results.count(True) == 1
    assert await outbox_count(task_id) == 1
    assert (await task_row(task_id))["attempts"] == 1


async def test_dead_letter_records_reason(repo: PostgresRepository):
    task_id = await seed_task()
    applied = await repo.dead_letter(
        DeadLetter(
            consumer="ai-worker-test",
            event_id=str(uuid.uuid4()),
            task_id=task_id,
            reason="x" * 5000,
            outbox=OutboxEvent("nexus.tasks.dlq", task_id, make_envelope("task.dead_lettered", {})),
        )
    )
    assert applied
    row = await task_row(task_id)
    assert row["status"] == "dead_lettered"
    assert len(row["error"]) == 2000


async def test_stage_updates_never_resurrect_finished_tasks(repo: PostgresRepository):
    task_id = await seed_task("extracted")
    await repo.set_stage(task_id, "embedding")
    assert (await task_row(task_id))["status"] == "embedding"

    done = await seed_task("completed")
    await repo.set_stage(done, "generating")
    assert (await task_row(done))["status"] == "completed"


async def test_schedule_retry_is_atomic_and_idempotent(repo: PostgresRepository):
    task_id, event_id = await seed_task(), str(uuid.uuid4())
    r = RetryScheduled(
        consumer="ai-worker-test",
        event_id=event_id,
        task_id=task_id,
        reason="attempt 1 failed: timeout",
        outbox=OutboxEvent("nexus.tasks.retry", task_id, make_envelope("task.retry", {"attempt": 2})),
    )
    results = await asyncio.gather(*(repo.schedule_retry(r) for _ in range(5)))
    assert results.count(True) == 1
    row = await task_row(task_id)
    assert (row["status"], row["attempts"], row["error"]) == ("retrying", 1, "attempt 1 failed: timeout")
    assert await outbox_count(task_id) == 1

    await repo.set_stage(task_id, "embedding")  # the retry attempt picks the task up again
    assert (await task_row(task_id))["status"] == "embedding"
