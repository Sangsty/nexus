"""Server-Sent Events: push a user's task status changes to the dashboard.

Design
  - One long-lived HTTP response per browser tab (`text/event-stream`), one-directional.
  - The server polls Postgres for rows with `updated_at` at or past a cursor. Workers write status
    with plain SQL and `updated_at = now()`, so the database is the only place every state change is
    visible; no extra broker is needed between the workers and the gateway.
  - A DB session is opened per poll and closed before sleeping, so an idle stream holds no connection.
  - Each event's `id` is the row's `updated_at`. A reconnecting client sends it back as
    `Last-Event-ID` and receives only newer changes, so a dropped connection loses nothing.
  - Comment lines (`: ping`) every few seconds keep proxies from closing an idle connection.
"""

import asyncio
import logging
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Task
from app.schemas import TaskOut

log = logging.getLogger("nexus.stream")

SNAPSHOT_LIMIT = 50


def parse_cursor(value: str | None) -> datetime | None:
    """Parse a Last-Event-ID / ?since= value. Garbage means 'no cursor': the client gets a fresh snapshot."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def format_event(task: Task) -> str:
    payload = TaskOut.model_validate(task).model_dump_json()
    return f"id: {_aware(task.updated_at).isoformat()}\nevent: task\ndata: {payload}\n\n"


def _aware(ts: datetime) -> datetime:
    return ts if ts.tzinfo else ts.replace(tzinfo=UTC)  # SQLite returns naive datetimes


async def _fetch(
    sessionmaker: async_sessionmaker[AsyncSession], owner_id: uuid.UUID, cursor: datetime | None
) -> list[Task]:
    async with sessionmaker() as session:
        query = select(Task).where(Task.owner_id == owner_id)
        if cursor is None:
            query = query.order_by(Task.updated_at.desc()).limit(SNAPSHOT_LIMIT)
        else:
            query = query.where(Task.updated_at >= cursor).order_by(Task.updated_at)
        rows = list((await session.execute(query)).scalars())
    return sorted(rows, key=lambda t: _aware(t.updated_at))  # oldest first, so ids only move forward


async def task_events(
    sessionmaker: async_sessionmaker[AsyncSession],
    owner_id: uuid.UUID,
    since: datetime | None,
    *,
    poll_interval_s: float = 1.0,
    heartbeat_s: float = 15.0,
    is_disconnected: Callable[[], Awaitable[bool]] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> AsyncIterator[str]:
    """Yield SSE frames for this user's tasks until the client disconnects.

    `since=None` starts with a snapshot of the most recent tasks. Otherwise only changes at or after
    `since` are sent. The cursor uses >= and a per-timestamp `seen` map, so two rows sharing one
    timestamp are neither skipped nor sent twice.
    """
    yield "retry: 3000\n\n"  # EventSource-style reconnect hint (ms)
    cursor = since
    seen: dict[uuid.UUID, datetime] = {}  # rows already sent that carry timestamp == cursor
    idle = 0.0
    while True:
        if is_disconnected is not None and await is_disconnected():
            return
        try:
            rows = await _fetch(sessionmaker, owner_id, cursor)
        except Exception:  # a DB blip must not kill the stream; the client keeps its connection
            log.exception("stream poll failed")
            rows = []
        sent = False
        for task in rows:
            ts = _aware(task.updated_at)
            if seen.get(task.id) == ts:
                continue
            yield format_event(task)
            sent = True
            if cursor is None or ts > cursor:
                cursor, seen = ts, {}
            seen[task.id] = ts
        if sent:
            idle = 0.0
        elif idle >= heartbeat_s:
            yield ": ping\n\n"
            idle = 0.0
        await sleep(poll_interval_s)
        idle += poll_interval_s
