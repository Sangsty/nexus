"""Server-Sent Events: the generator is tested directly (an HTTP test client buffers an endless stream)."""

import json
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import select

from app.models import Task, TaskStatus, User
from app.stream import parse_cursor, task_events
from tests.conftest import register_and_login, upload_pdf


async def _task_for(ctx, email="jai@example.com"):
    c = ctx["client"]
    headers = await register_and_login(c, email)
    doc = await upload_pdf(c, headers)
    r = await c.post("/v1/tasks", headers=headers, json={"document_id": doc["id"], "type": "summarize"})
    return headers, r.json()["id"]


async def _owner_id(ctx, email="jai@example.com") -> uuid.UUID:
    async with ctx["sessionmaker"]() as s:
        return (await s.execute(select(User.id).where(User.email == email))).scalar_one()


async def _set_status(ctx, task_id: str, status: TaskStatus, when: datetime) -> None:
    async with ctx["sessionmaker"]() as s:
        task = await s.get(Task, uuid.UUID(task_id))
        task.status = status
        task.updated_at = when
        await s.commit()


def _data(frame: str) -> dict:
    line = next(ln for ln in frame.splitlines() if ln.startswith("data: "))
    return json.loads(line[len("data: ") :])


class Ticker:
    """A fake clock + disconnect switch: stops the stream after `polls` polls with no real waiting."""

    def __init__(self, polls: int):
        self.left, self.slept = polls, 0.0

    async def disconnected(self) -> bool:
        self.left -= 1
        return self.left < 0

    async def sleep(self, seconds: float) -> None:
        self.slept += seconds


async def _collect(ctx, owner_id, since, polls=2, **kw) -> list[str]:
    t = Ticker(polls)
    return [
        f
        async for f in task_events(
            ctx["sessionmaker"], owner_id, since, is_disconnected=t.disconnected, sleep=t.sleep, **kw
        )
    ]


async def test_stream_starts_with_retry_hint_and_a_snapshot(ctx):
    _, task_id = await _task_for(ctx)
    frames = await _collect(ctx, await _owner_id(ctx), None)
    assert frames[0] == "retry: 3000\n\n"
    task_frames = [f for f in frames if "event: task" in f]
    assert len(task_frames) == 1  # the second poll finds nothing new: no duplicate
    assert _data(task_frames[0])["id"] == task_id
    assert _data(task_frames[0])["status"] == "pending"
    assert task_frames[0].startswith("id: ")


async def test_status_change_is_pushed_once(ctx):
    _, task_id = await _task_for(ctx)
    owner = await _owner_id(ctx)
    t = Ticker(polls=4)
    seen: list[dict] = []
    gen = task_events(ctx["sessionmaker"], owner, None, is_disconnected=t.disconnected, sleep=t.sleep)
    async for frame in gen:
        if "event: task" not in frame:
            continue
        seen.append(_data(frame))
        if len(seen) == 1:  # the worker moves the task along between polls
            await _set_status(ctx, task_id, TaskStatus.EMBEDDING, datetime.now(UTC) + timedelta(seconds=5))
    assert [d["status"] for d in seen] == ["pending", "embedding"]


async def test_resume_with_last_event_id_sends_only_newer_changes(ctx):
    headers, old_id = await _task_for(ctx)
    owner = await _owner_id(ctx)
    cutoff = datetime.now(UTC) + timedelta(seconds=10)
    await _set_status(ctx, old_id, TaskStatus.EXTRACTED, cutoff - timedelta(seconds=30))  # before the cutoff

    c = ctx["client"]
    doc = await upload_pdf(c, headers, data=b"%PDF-1.4 second\n%%EOF")
    body = {"document_id": doc["id"], "type": "summarize"}
    new_id = (await c.post("/v1/tasks", headers=headers, json=body)).json()["id"]
    await _set_status(ctx, new_id, TaskStatus.QUEUED, cutoff + timedelta(seconds=1))  # after the cutoff

    frames = await _collect(ctx, owner, cutoff)
    assert [_data(f)["id"] for f in frames if "event: task" in f] == [new_id]


async def test_streams_are_owner_scoped(ctx):
    _, mine = await _task_for(ctx, "jai@example.com")
    _, theirs = await _task_for(ctx, "mallory@example.com")
    frames = await _collect(ctx, await _owner_id(ctx, "jai@example.com"), None)
    ids = {_data(f)["id"] for f in frames if "event: task" in f}
    assert ids == {mine} and theirs not in ids


async def test_heartbeat_when_idle(ctx):
    await register_and_login(ctx["client"])
    frames = await _collect(ctx, await _owner_id(ctx), None, polls=6, poll_interval_s=5, heartbeat_s=10)
    assert ": ping\n\n" in frames
    assert not any("event: task" in f for f in frames)


async def test_stops_when_client_disconnects(ctx):
    await register_and_login(ctx["client"])
    frames = await _collect(ctx, await _owner_id(ctx), None, polls=0)
    assert frames == ["retry: 3000\n\n"]


def test_parse_cursor():
    assert parse_cursor(None) is None
    assert parse_cursor("not-a-date") is None
    assert parse_cursor("2026-12-08T10:00:00+00:00") == datetime(2026, 12, 8, 10, tzinfo=UTC)
    assert parse_cursor("2026-12-08T10:00:00").tzinfo is UTC  # naive input is treated as UTC


async def test_stream_endpoint_requires_auth_and_is_not_shadowed_by_task_id(ctx):
    c = ctx["client"]
    assert (await c.get("/v1/tasks/stream")).status_code == 401  # reached the stream route, not /{task_id}
    r = await c.get("/v1/tasks/stream", headers={"Origin": "http://localhost:3000"})
    assert r.headers["access-control-allow-origin"] == "http://localhost:3000"
