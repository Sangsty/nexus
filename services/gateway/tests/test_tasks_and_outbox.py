"""Task submission, idempotency and the transactional outbox, including failure scenarios."""

import asyncio

from sqlalchemy import func, select

from app.events import InMemoryPublisher, relay_once
from app.models import OutboxEvent, Task
from tests.conftest import register_and_login, upload_pdf


async def _setup(ctx):
    c = ctx["client"]
    headers = await register_and_login(c)
    doc = await upload_pdf(c, headers)
    return c, headers, doc


async def _count(sessionmaker, model) -> int:
    async with sessionmaker() as s:
        return (await s.execute(select(func.count()).select_from(model))).scalar_one()


async def test_submit_writes_task_and_outbox_event_atomically(ctx):
    c, headers, doc = await _setup(ctx)
    r = await c.post("/v1/tasks", headers=headers, json={"document_id": doc["id"], "type": "summarize"})
    assert r.status_code == 202
    assert r.json()["status"] == "pending"
    assert r.headers["Location"] == f"/v1/tasks/{r.json()['id']}"
    assert await _count(ctx["sessionmaker"], Task) == 1
    assert await _count(ctx["sessionmaker"], OutboxEvent) == 1


async def test_idempotent_replay_returns_same_task(ctx):
    c, headers, doc = await _setup(ctx)
    body = {"document_id": doc["id"], "type": "summarize"}
    h = {**headers, "Idempotency-Key": "abc-123"}
    first = await c.post("/v1/tasks", headers=h, json=body)
    second = await c.post("/v1/tasks", headers=h, json=body)
    assert first.status_code == 202
    assert second.status_code == 200
    assert second.headers["Idempotent-Replayed"] == "true"
    assert first.json()["id"] == second.json()["id"]
    assert await _count(ctx["sessionmaker"], OutboxEvent) == 1  # no duplicate work enqueued


async def test_idempotency_key_reuse_with_different_body_conflicts(ctx):
    c, headers, doc = await _setup(ctx)
    h = {**headers, "Idempotency-Key": "abc-123"}
    await c.post("/v1/tasks", headers=h, json={"document_id": doc["id"], "type": "summarize"})
    r = await c.post("/v1/tasks", headers=h, json={"document_id": doc["id"], "type": "report"})
    assert r.status_code == 409


async def test_concurrent_duplicate_submissions_create_one_task(ctx):
    """Simulates a client retry storm: 10 identical requests fired at once."""
    c, headers, doc = await _setup(ctx)
    h = {**headers, "Idempotency-Key": "storm-1"}
    body = {"document_id": doc["id"], "type": "summarize"}
    responses = await asyncio.gather(*[c.post("/v1/tasks", headers=h, json=body) for _ in range(10)])
    assert all(r.status_code in (200, 202) for r in responses), [r.text for r in responses]
    assert len({r.json()["id"] for r in responses}) == 1
    assert await _count(ctx["sessionmaker"], Task) == 1


async def test_qa_requires_question(ctx):
    c, headers, doc = await _setup(ctx)
    r = await c.post("/v1/tasks", headers=headers, json={"document_id": doc["id"], "type": "qa"})
    assert r.status_code == 422


async def test_cannot_submit_task_on_someone_elses_document(ctx):
    c, _, doc = await _setup(ctx)
    mallory = await register_and_login(c, "mallory@example.com")
    r = await c.post("/v1/tasks", headers=mallory, json={"document_id": doc["id"], "type": "summarize"})
    assert r.status_code == 404


async def test_relay_publishes_and_marks_task_queued(ctx):
    c, headers, doc = await _setup(ctx)
    task = (
        await c.post("/v1/tasks", headers=headers, json={"document_id": doc["id"], "type": "summarize"})
    ).json()

    pub = InMemoryPublisher()
    assert await relay_once(ctx["sessionmaker"], pub) == 1
    topic, key, value = pub.sent[0]
    assert topic == "nexus.tasks.submitted"
    assert key == task["id"]
    assert value["event_type"] == "task.submitted"
    assert value["data"]["s3_key"].endswith("/original")

    r = await c.get(f"/v1/tasks/{task['id']}", headers=headers)
    assert r.json()["status"] == "queued"
    assert await relay_once(ctx["sessionmaker"], pub) == 0  # nothing re-sent


async def test_kafka_outage_loses_nothing_and_preserves_order(ctx):
    """Broker down: API still accepts tasks; relay retries; after recovery all events go out in order."""
    c, headers, doc = await _setup(ctx)
    pub = InMemoryPublisher()
    pub.fail = True

    ids = []
    for _ in range(5):
        r = await c.post("/v1/tasks", headers=headers, json={"document_id": doc["id"], "type": "summarize"})
        assert r.status_code == 202  # API unaffected by the outage
        ids.append(r.json()["id"])

    for _ in range(3):
        assert await relay_once(ctx["sessionmaker"], pub) == 0
    async with ctx["sessionmaker"]() as s:
        first = (await s.execute(select(OutboxEvent).order_by(OutboxEvent.created_at))).scalars().first()
        assert first.publish_attempts == 3 and "outage" in first.last_error

    pub.fail = False
    assert await relay_once(ctx["sessionmaker"], pub) == 5
    assert [key for _, key, _ in pub.sent] == ids
