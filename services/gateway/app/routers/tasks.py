import hashlib
import json
import uuid
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Query, Request, Response, status
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.db import get_sessionmaker
from app.deps import CurrentUser, SessionDep, SettingsDep
from app.events import enqueue, make_envelope
from app.models import Document, Task, TaskStatus, TaskType
from app.ratelimit import rate_limit
from app.schemas import Page, TaskCreate, TaskOut
from app.stream import parse_cursor, task_events

router = APIRouter(prefix="/v1/tasks", tags=["tasks"])


def _request_hash(body: TaskCreate) -> str:
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def _find_by_key(session: SessionDep, owner_id: uuid.UUID, key: str) -> Task | None:
    return (
        await session.execute(select(Task).where(Task.owner_id == owner_id, Task.idempotency_key == key))
    ).scalar_one_or_none()


def _replay_or_conflict(existing: Task, req_hash: str, response: Response) -> Task:
    if existing.request_hash != req_hash:
        raise HTTPException(status.HTTP_409_CONFLICT, "Idempotency-Key reused with a different request body")
    response.status_code = status.HTTP_200_OK
    response.headers["Idempotent-Replayed"] = "true"
    return existing


@router.post(
    "",
    response_model=TaskOut,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[rate_limit("tasks", "rate_limit_tasks_per_minute")],
)
async def submit_task(
    body: TaskCreate,
    user: CurrentUser,
    session: SessionDep,
    settings: SettingsDep,
    response: Response,
    idempotency_key: Annotated[str | None, Header(max_length=255)] = None,
) -> Task:
    """Accept a task asynchronously.

    The task row and its `task.submitted` event are written in ONE transaction
    (transactional outbox). Kafka is never called on the request path, so a broker
    outage degrades to "queued later", not "500 error" or "task lost".
    """
    if body.type == TaskType.QA and not str(body.params.get("question", "")).strip():
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "qa tasks require params.question")

    owner_id = user.id  # capture now: ORM objects expire on rollback
    req_hash = _request_hash(body)
    if idempotency_key:
        existing = await _find_by_key(session, owner_id, idempotency_key)
        if existing:
            return _replay_or_conflict(existing, req_hash, response)

    doc = await session.get(Document, body.document_id)
    if doc is None or doc.owner_id != user.id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Document not found")

    task = Task(
        id=uuid.uuid4(),
        owner_id=user.id,
        document_id=doc.id,
        type=body.type,
        params=body.params,
        idempotency_key=idempotency_key,
        request_hash=req_hash,
    )
    session.add(task)
    enqueue(
        session,
        topic=settings.topic_tasks_submitted,
        key=str(task.id),  # partition key: all events for a task stay ordered
        envelope=make_envelope(
            "task.submitted",
            {
                "task_id": str(task.id),
                "owner_id": str(user.id),
                "document_id": str(doc.id),
                "s3_key": doc.s3_key,
                "content_type": doc.content_type,
                "type": body.type.value,
                "params": body.params,
            },
        ),
    )
    try:
        await session.commit()
    except IntegrityError:
        # Two concurrent requests with the same key: the unique constraint picked a winner.
        await session.rollback()
        existing = await _find_by_key(session, owner_id, idempotency_key or "")
        if existing is None:
            raise
        return _replay_or_conflict(existing, req_hash, response)

    response.headers["Location"] = f"/v1/tasks/{task.id}"
    return task


@router.get("", response_model=Page[TaskOut])
async def list_tasks(
    user: CurrentUser,
    session: SessionDep,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> dict:
    rows = (
        (
            await session.execute(
                select(Task)
                .where(Task.owner_id == user.id)
                .order_by(Task.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
        )
        .scalars()
        .all()
    )
    return {"items": rows, "limit": limit, "offset": offset}


@router.get("/stream", response_class=StreamingResponse)
async def stream_tasks(
    request: Request,
    user: CurrentUser,
    session: SessionDep,
    settings: SettingsDep,
    since: Annotated[str | None, Query(description="ISO timestamp; send only changes at or after it")] = None,
    last_event_id: Annotated[str | None, Header()] = None,
) -> StreamingResponse:
    """Live task updates as Server-Sent Events (`event: task`, data = TaskOut JSON).

    Authenticated with the normal Bearer header (the dashboard uses fetch streaming, so the token never
    goes into a URL). With no cursor the stream starts with a snapshot of the 50 most recent tasks.
    A reconnecting client sends `Last-Event-ID` and receives only what changed since.
    """
    owner_id = user.id
    await session.close()  # release the auth lookup's connection: a stream can stay open for hours
    events = task_events(
        get_sessionmaker(),
        owner_id,
        parse_cursor(last_event_id or since),
        poll_interval_s=settings.sse_poll_interval_s,
        heartbeat_s=settings.sse_heartbeat_s,
        is_disconnected=request.is_disconnected,
    )
    return StreamingResponse(
        events,
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},  # nginx: do not buffer
    )


@router.get("/{task_id}", response_model=TaskOut)
async def get_task(task_id: uuid.UUID, user: CurrentUser, session: SessionDep) -> Task:
    task = await session.get(Task, task_id)
    if task is None or task.owner_id != user.id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Task not found")
    return task


@router.get("/{task_id}/result")
async def get_task_result(
    task_id: uuid.UUID, user: CurrentUser, session: SessionDep, request: Request
) -> dict:
    """The AI worker's output (summary, answer with cited sources, or report) plus timings and token usage."""
    task = await session.get(Task, task_id)
    if task is None or task.owner_id != user.id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Task not found")
    if task.status != TaskStatus.COMPLETED or not task.result_s3_key:
        raise HTTPException(status.HTTP_409_CONFLICT, f"Task is {task.status.value}; no result yet")
    raw = await request.app.state.store.get(task.result_s3_key)
    return json.loads(raw)
